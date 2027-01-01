//! Data-plane routing (SPEC.md §11.1, §12.1). Every data-plane message starts with its
//! 16-byte job id, so a frame reaches its job without a full decode.
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};

use tokio::sync::{mpsc, Notify};

use crate::conn::{Frame, FrameBody};
use crate::frame::FLAG_IGNORABLE;
use crate::link::Outbox;
use crate::wire::FrameMessage;
use crate::Ava1Error;

/// A job's 16-byte identifier (SPEC.md §11.1).
pub type JobId = [u8; 16];
/// A boxed `Send` future, so [`LaneOpener`] stays object-safe.
pub type BoxFut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Whether frame type `ty` is a data-plane message (0x20–0x3F), whose body starts with its
/// job id (SPEC.md §11.1).
pub fn is_data_type(ty: u8) -> bool {
    (0x20..=0x3F).contains(&ty)
}

/// The job id in the first 16 bytes of the frame's body; `None` when the body is shorter.
/// Meaningful only for a data-plane frame ([`is_data_type`]); the type is not checked here.
pub fn job_of(f: &Frame) -> Option<JobId> {
    f.body.get(..16).and_then(|b| b.try_into().ok())
}

/// What a job's [`Inbox`] yields: frames routed to the job, and the session's lane and
/// lifecycle events.
#[derive(Debug)]
pub enum Inbound {
    /// A data-plane frame for this job that arrived on the control connection.
    Control(Frame),
    /// A data-plane frame for this job that arrived on a data lane.
    Lane {
        /// The lane it arrived on.
        lane: u16,
        /// The frame.
        frame: Frame,
    },
    /// The lane with this id is up (it came up, or was already up when the job registered).
    LaneUp(u16),
    /// The lane with this id went down.
    LaneDown(u16),
    /// The job is cut off: the session ended, or another registration took its id
    /// (`"superseded"`). The string says why. No lane event follows it.
    Closed(String),
}

/// Sends on one connection. Every send goes through the connection's writer queue,
/// whole or not at all, so a caller that drops the future (a timeout, a `select!`)
/// never leaves half a sealed frame on the wire, and a full queue (the peer not
/// taking bytes) is the backpressure.
///
/// It is backpressure, not delivery: `Ok` means the frame is queued, and the queue
/// drains when the writer gets to it. A job learns what really arrived from the peer
/// (the acks `Received` and `Durable`), never from `Ok`.
#[derive(Clone)]
pub struct ConnTx {
    outbox: Outbox,
    /// The run of a job whose frames go out here. Once another run has taken its place on the session it says nothing
    /// more: the other side would take its map, its `JobDone` or its `JobCancel` for the new one's.
    run: Option<(std::sync::Weak<Router>, JobId, Arc<()>)>,
}

impl ConnTx {
    pub(crate) fn new(outbox: Outbox) -> Self {
        Self { outbox, run: None }
    }

    /// Queues one frame of type `ty` with `flags`, `channel` and an encoded body. Waits for
    /// room in the writer queue; fails with [`Ava1Error::Lost`] once the connection has ended.
    pub async fn send_raw(
        &self,
        ty: u8,
        flags: u8,
        channel: u32,
        body: impl Into<FrameBody>,
    ) -> Result<(), Ava1Error> {
        let Some((router, job, id)) = &self.run else {
            return self.outbox.send_frame(ty, flags, channel, body).await;
        };
        // Asked and queued under the lock the next run registers with: nothing of this one comes behind its first frame.
        let ours = |send: &mut dyn FnMut()| {
            let Some(r) = router.upgrade() else {
                return send();
            };
            let jobs = r.jobs.lock().unwrap();
            if jobs.get(job).is_none_or(|i| Arc::ptr_eq(&i.id, id)) {
                send();
            }
        };
        let out = &self.outbox;
        if !out
            .send_frame_under(ty, flags, channel, body.into(), ours)
            .await?
        {
            return Err(Ava1Error::Lost("superseded".into()));
        }
        Ok(())
    }

    /// `send_raw` with a take-marker: the writer flips it the moment it takes the
    /// frame out of its queue — un-taken at the writer's death, the frame provably
    /// never left this process (the sender releases its window charge, I3).
    pub async fn send_raw_marked(
        &self,
        ty: u8,
        flags: u8,
        channel: u32,
        body: impl Into<FrameBody>,
        taken: Arc<AtomicBool>,
    ) -> Result<(), Ava1Error> {
        self.outbox
            .send_frame_marked(ty, flags, channel, body, Some(taken))
            .await
    }

    /// True once the connection's writer has ended: a frame still un-taken then
    /// provably never left this process.
    pub fn writer_dead(&self) -> bool {
        self.outbox.writer_dead()
    }

    /// Waits (at most `limit`) until everything queued before this call is on the wire;
    /// false when the limit passed first or the connection has ended.
    pub async fn flush(&self, limit: std::time::Duration) -> bool {
        self.outbox.flush(limit).await
    }

    /// Encodes `m` and queues it as a frame of its own type, flags 0, channel 0. Fails if `m`
    /// does not encode, or as [`send_raw`](Self::send_raw) does.
    pub async fn send<M: FrameMessage>(&self, m: &M) -> Result<(), Ava1Error> {
        self.send_raw(M::TYPE, 0, 0, m.to_bytes()?).await
    }

    /// A receiver that does not know the type skips it (Status).
    pub async fn send_ignorable<M: FrameMessage>(&self, m: &M) -> Result<(), Ava1Error> {
        self.send_raw(M::TYPE, FLAG_IGNORABLE, 0, m.to_bytes()?)
            .await
    }
}

/// One data lane that is up on the session: its id and a sender on its connection.
#[derive(Clone)]
pub struct LaneTx {
    /// The lane id.
    pub id: u16,
    gen: u64,
    /// Sends on the lane's connection.
    pub tx: ConnTx,
    /// Asks the lane's owner to close it (see [`LaneTx::close`]).
    closer: Arc<Notify>,
}

impl LaneTx {
    /// Asks whoever runs this lane's connection to close it, as a receiver does after a credit
    /// violation (SPEC.md §12.4): the lane goes down, the session and its other lanes go on.
    /// A server's lane loop ends on it; on the dialling side the job's [`LaneOpener`] closes
    /// the lane instead. Queue anything that must reach the peer first
    /// and flush it: the close drops what is still queued.
    pub fn close(&self) {
        self.closer.notify_one();
    }
}

/// Opens and closes lanes for jobs. Only the dialling side has one.
pub trait LaneOpener: Send + Sync {
    /// Opens a new data lane on the session and returns its lane id. The lane reports itself up
    /// to every job through the router ([`Inbound::LaneUp`]).
    fn open(&self) -> BoxFut<'_, Result<u16, Ava1Error>>;
    /// Lets go of the lane this opener opened with `id`; the lane then goes down
    /// ([`Inbound::LaneDown`]).
    fn close(&self, id: u16);
    /// Whether the two devices trust each other by now: before that no job goes out.
    fn paired(&self) -> bool {
        true
    }
    /// Whether the other side tells a run that was left from a job that was cancelled (`CAP_JOB_LEFT`).
    fn knows_left_runs(&self) -> bool {
        true
    }
}

/// Hands a job's frames to it; runs inside a server when a job arrives for nobody.
pub trait JobHost: Send + Sync {
    /// `first` is the JobOpen or Resume that created the job; `peer` is the static key
    /// of the device that sent it (a job is bound to it, SPEC.md §11.1).
    ///
    /// This runs on the session's control loop: spawn the job's own task and return, or
    /// every RPC reply and every other job of that session waits behind it. Whatever the
    /// job needs to do — walking a source tree, opening files — happens in that task.
    fn accept(&self, link: JobLink, first: Frame, peer: [u8; 32]);
}

/// Control frames that wait for a job. When they are more, the session's dispatcher waits for the job.
const CONTROL_DEPTH: usize = 256;

/// One job's queues. Control frames, lane frames and lifecycle events each have their own, so that none waits behind
/// another: a lane change or a session end is heard whatever else is queued, and a job that writes to a slow drive does
/// not hold up the session's one dispatcher, with every RPC reply behind it, because lane frames fill its inbox.
struct JobInbox {
    control: mpsc::Sender<Frame>,
    /// Lane frames, with the lane they came on and its generation. Their bytes are what is bounded ([`Room`]).
    lanes: mpsc::UnboundedSender<(u16, Frame, u64)>,
    events: mpsc::UnboundedSender<Inbound>,
    room: Arc<Room>,
    /// This registration's identity, shared with its `Inbox` so a link can prove, when it
    /// lets go, that it is still the current one. Deliberately not a sender clone: an
    /// inbox holding its own sender would keep its channel open, so letting go of the
    /// registration could never end `recv` — the channel must close with the router's copy.
    id: Arc<()>,
}

/// The bytes of lane frames that wait for a job, and how many may. A sender never has more on the way than the credit it was
/// granted, so a peer that does is refused before this side keeps gigabytes for it (SPEC.md §12.4).
struct Room {
    most: AtomicU64,
    waiting: AtomicU64,
}

impl Room {
    fn of_credit(credit: u64) -> u64 {
        // Twice: an earlier run's frames may still come in front of this one's. And one frame, whatever the credit is.
        credit
            .saturating_mul(2)
            .saturating_add(crate::frame::MAX_BODY as u64)
    }
}

/// What a job task reads: lifecycle events first, then control frames, then lane frames.
pub struct Inbox {
    control: mpsc::Receiver<Frame>,
    lanes: mpsc::UnboundedReceiver<(u16, Frame, u64)>,
    /// The generation of the lane the last `Inbound::Lane` came on (see `lane_gen`).
    lane_gen: u64,
    events: mpsc::UnboundedReceiver<Inbound>,
    room: Arc<Room>,
    id: Arc<()>,
    /// Events, control, lanes: nothing more comes.
    over: [bool; 3],
    /// The session's end, held back for the job's own end that arrived before it.
    ended: Option<Inbound>,
}

impl Inbox {
    /// `None` once the router has let go of this job and everything queued is read.
    pub async fn recv(&mut self) -> Option<Inbound> {
        if let Some(end) = self.ended.take() {
            return Some(end);
        }
        loop {
            tokio::select! {
                biased;
                ev = self.events.recv(), if !self.over[0] => match ev {
                    Some(ev) => return Some(self.or_the_jobs_end(ev)),
                    None => self.over[0] = true,
                },
                f = self.control.recv(), if !self.over[1] => match f {
                    Some(f) => return Some(Inbound::Control(f)),
                    None => self.over[1] = true,
                },
                l = self.lanes.recv(), if !self.over[2] => match l {
                    Some((lane, frame, gen)) => {
                        let len = frame.body.len() as u64;
                        self.room.waiting.fetch_sub(len, Ordering::Relaxed);
                        self.lane_gen = gen;
                        return Some(Inbound::Lane { lane, frame });
                    }
                    None => self.over[2] = true,
                },
                else => return None,
            }
        }
    }

    /// How the job ended on the other side counts more than that the session ended after it: a `JobDone` or
    /// `JobCancel` that is here already goes first. What else is queued is of no use without the session.
    fn or_the_jobs_end(&mut self, ev: Inbound) -> Inbound {
        if !matches!(ev, Inbound::Closed(_)) {
            return ev;
        }
        match self.jobs_end() {
            Some(f) => {
                self.ended = Some(ev);
                Inbound::Control(f)
            }
            None => ev,
        }
    }

    /// The `JobDone` or `JobCancel` that waits here, if one does. Only for a job whose session is gone: the frames in front
    /// of it are dropped.
    pub(crate) fn jobs_end(&mut self) -> Option<Frame> {
        while let Ok(f) = self.control.try_recv() {
            if f.ty == crate::gen::JobDone::TYPE || f.ty == crate::gen::JobCancel::TYPE {
                return Some(f);
            }
        }
        None
    }

    /// The generation of the lane the frame of the last `Inbound::Lane` that `recv` returned
    /// came on: a lane id can be re-joined, and [`Router::lane_of`] tells whether that lane is
    /// still the one up on its id.
    pub(crate) fn lane_gen(&self) -> u64 {
        self.lane_gen
    }
}

/// Routes one session's data-plane frames to its jobs by job id, and tells every job when a
/// lane comes up or goes down and when the session closes.
#[derive(Default)]
pub struct Router {
    jobs: Mutex<HashMap<JobId, JobInbox>>,
    lanes: Mutex<BTreeMap<u16, LaneTx>>,
    next_gen: AtomicU64,
    /// Data frames that came whole, of all jobs.
    data_frames: AtomicU64,
    closed: Mutex<Option<String>>,
}

impl Router {
    /// A job's inbox. It first hears about lanes that are already up, and — if it is
    /// registering over its own id (a retry, a resume) — the job it replaces hears why.
    pub fn register(&self, job: JobId) -> Inbox {
        let (control, crx) = mpsc::channel(CONTROL_DEPTH);
        let (lane_frames, lrx) = mpsc::unbounded_channel();
        let (events, erx) = mpsc::unbounded_channel();
        let room = Arc::new(Room {
            most: AtomicU64::new(Room::of_credit(64 << 20)),
            waiting: AtomicU64::new(0),
        });
        // Lanes, then jobs — the same order every other method takes them — and the closed
        // check happens inside `lanes`, because `close` sets its flag *before* it takes
        // `lanes`: whatever it does with lanes happens after the flag, so an inbox that
        // checks the flag while holding lanes either sees it, or its snapshot precedes the
        // clear and the broadcast that follows finds this inbox. A check outside the lock
        // could miss both and leave the job waiting on a session that is gone.
        let lanes = self.lanes.lock().unwrap();
        let closed = self.closed.lock().unwrap().clone();
        if let Some(why) = closed {
            let _ = events.send(Inbound::Closed(why));
        } else {
            for id in lanes.keys() {
                let _ = events.send(Inbound::LaneUp(*id));
            }
        }
        let id = Arc::new(());
        let inbox = JobInbox {
            control,
            lanes: lane_frames,
            events,
            room: room.clone(),
            id: id.clone(),
        };
        let replaced = self.jobs.lock().unwrap().insert(job, inbox);
        drop(lanes);
        if let Some(old) = replaced {
            // Dropping the old data sender ends its reader too; the event tells it why
            // rather than leaving it to hang on a job that no longer exists.
            let _ = old.events.send(Inbound::Closed("superseded".into()));
        }
        Inbox {
            control: crx,
            lanes: lrx,
            lane_gen: 0,
            events: erx,
            room,
            id,
            over: [false; 3],
            ended: None,
        }
    }

    /// Only the registration that is still current may unregister: a link that was
    /// replaced (or a second one for the same id) leaves the newer one alone.
    pub fn unregister(&self, job: &JobId, id: &Arc<()>) {
        let mut jobs = self.jobs.lock().unwrap();
        if jobs.get(job).is_some_and(|i| Arc::ptr_eq(&i.id, id)) {
            jobs.remove(job);
        }
    }

    /// Jobs registered on this session right now.
    pub fn job_count(&self) -> usize {
        self.jobs.lock().unwrap().len()
    }

    /// Whether a job is registered under `job` right now.
    pub fn has_job(&self, job: &JobId) -> bool {
        self.jobs.lock().unwrap().contains_key(job)
    }

    /// Gives the frame back when no job is registered for it (the caller decides). Waits
    /// for room in the job's bounded inbox, so a job that stops reading holds this reader
    /// — and the connection's own queue behind it — rather than this side growing.
    pub async fn route_control(&self, f: Frame) -> Option<Frame> {
        let job = job_of(&f)?;
        let Some(tx) = self
            .jobs
            .lock()
            .unwrap()
            .get(&job)
            .map(|i| i.control.clone())
        else {
            return Some(f);
        };
        // Status tells how far the job is, several times a second, whether anybody reads it or not. A job that does not
        // read for a while (it checks a resumed file, asks for free space) must not have its inbox filled with them:
        // the session's one dispatcher would wait here, with every RPC reply and every other job behind it.
        if (f.ignorable() || f.ty == crate::gen::Status::TYPE) && tx.capacity() <= CONTROL_DEPTH / 2
        {
            return None;
        }
        // The job let go between the lookup and the send: the caller decides again.
        tx.send(f).await.err().map(|e| e.0)
    }

    /// Lane frames for unknown jobs are dropped: credit only exists inside a job. So is one beyond what its job granted.
    /// The frame is taken to come from the lane up on `lane` now.
    pub async fn route_lane(&self, lane: u16, f: Frame) {
        let gen = self.lanes.lock().unwrap().get(&lane).map_or(0, |t| t.gen);
        self.route_lane_gen(lane, gen, f);
    }

    /// `route_lane` for the task that runs the lane of generation `gen` (from `lane_up`). `false`: the peer has sent more
    /// than it was granted, and the frame was dropped; the lane is to be closed (SPEC.md §12.4).
    pub(crate) fn route_lane_gen(&self, lane: u16, gen: u64, f: Frame) -> bool {
        let Some(job) = job_of(&f) else {
            return true;
        };
        self.data_frames.fetch_add(1, Ordering::Relaxed);
        let jobs = self.jobs.lock().unwrap();
        let Some(inbox) = jobs.get(&job) else {
            return true;
        };
        let (room, len) = (&inbox.room, f.body.len() as u64);
        let waiting = room.waiting.fetch_add(len, Ordering::Relaxed) + len;
        if waiting > room.most.load(Ordering::Relaxed) {
            room.waiting.fetch_sub(len, Ordering::Relaxed);
            return false;
        }
        let _ = inbox.lanes.send((lane, f, gen)); // fails when the job has just let go
        true
    }

    pub(crate) fn lane_up(&self, id: u16, outbox: Outbox) -> u64 {
        let gen = self.next_gen.fetch_add(1, Ordering::Relaxed) + 1;
        // Lanes, then jobs (see `register`), and the closed check under `lanes` for the same
        // reason: a lane that comes up as the session ends is nobody's — the job has already
        // been told the session closed, and that message is terminal.
        let mut lanes = self.lanes.lock().unwrap();
        let closed = self.closed.lock().unwrap().is_some();
        if closed {
            return gen;
        }
        let old = lanes.insert(
            id,
            LaneTx {
                id,
                gen,
                tx: ConnTx::new(outbox),
                closer: Arc::default(),
            },
        );
        // Joined again before the old connection was seen to be dead: its own end will not be
        // reported any more (`lane_down` knows the newer generation), and a sender must requeue
        // what it had in flight there.
        if old.is_some() {
            self.broadcast(|| Inbound::LaneDown(id));
        }
        self.broadcast(|| Inbound::LaneUp(id));
        drop(lanes);
        gen
    }

    /// What [`LaneTx::close`] signals for the lane `id` of generation `gen`, for the task that
    /// runs its connection to wait on; `None` when that lane is not (or no longer) up.
    pub(crate) fn lane_closer(&self, id: u16, gen: u64) -> Option<Arc<Notify>> {
        self.lanes
            .lock()
            .unwrap()
            .get(&id)
            .filter(|t| t.gen == gen)
            .map(|t| t.closer.clone())
    }

    /// Only the generation that came up is taken down (a lane id can be re-joined).
    pub(crate) fn lane_down(&self, id: u16, gen: u64) {
        let mut l = self.lanes.lock().unwrap();
        if l.get(&id).is_some_and(|t| t.gen == gen) {
            l.remove(&id);
            self.broadcast(|| Inbound::LaneDown(id));
        }
    }

    /// The lanes that are up right now.
    pub fn lanes(&self) -> Vec<LaneTx> {
        self.lanes.lock().unwrap().values().cloned().collect()
    }

    /// The lane `id`, if it is up.
    pub fn lane(&self, id: u16) -> Option<LaneTx> {
        self.lanes.lock().unwrap().get(&id).cloned()
    }

    /// The lane `id` if it is still the one of generation `gen`.
    pub(crate) fn lane_of(&self, id: u16, gen: u64) -> Option<LaneTx> {
        self.lanes
            .lock()
            .unwrap()
            .get(&id)
            .filter(|t| t.gen == gen)
            .cloned()
    }

    /// Whether `l` is still the lane up on its id (not gone, and not a later lane on the id).
    pub(crate) fn is_current(&self, l: &LaneTx) -> bool {
        self.lanes
            .lock()
            .unwrap()
            .get(&l.id)
            .is_some_and(|t| t.gen == l.gen)
    }

    pub(crate) fn close(&self, why: &str) {
        {
            let mut c = self.closed.lock().unwrap();
            if c.is_some() {
                return;
            }
            *c = Some(why.to_string());
        }
        let mut lanes = self.lanes.lock().unwrap();
        lanes.clear();
        self.broadcast(|| Inbound::Closed(why.to_string()));
        drop(lanes);
    }

    /// Lifecycle events only: they go on the channel that is never full behind data.
    fn broadcast(&self, ev: impl Fn() -> Inbound) {
        for inbox in self.jobs.lock().unwrap().values() {
            let _ = inbox.events.send(ev());
        }
    }
}

/// What a job task holds: its inbox, the control connection, and the session's lanes.
/// `rx.recv()` yields the session's frames and its lifecycle events, events first; `None`
/// means this job is over (the session closed, or another registration took the id) and
/// nothing queued remains.
pub struct JobLink {
    /// The job this link serves.
    pub job_id: JobId,
    /// The job's frames and lifecycle events.
    pub rx: Inbox,
    /// Sends on the session's control connection.
    pub control: ConnTx,
    /// The sequence number of this run's first lane frame, once its sender has said it (`ManifestEnd.first_seq`).
    pub(crate) first_seq: Option<u32>,
    /// The number of this attempt (`JobOpen.run`), which its answer repeats.
    pub(crate) run: Option<u32>,
    router: Arc<Router>,
    opener: Option<Arc<dyn LaneOpener>>,
}

impl JobLink {
    pub(crate) fn new(
        job_id: JobId,
        router: Arc<Router>,
        control: ConnTx,
        opener: Option<Arc<dyn LaneOpener>>,
    ) -> Self {
        let rx = router.register(job_id);
        let control = ConnTx {
            outbox: control.outbox,
            run: Some((Arc::downgrade(&router), job_id, rx.id.clone())),
        };
        Self {
            job_id,
            rx,
            control,
            first_seq: None,
            run: None,
            router,
            opener,
        }
    }

    /// A device that is not paired yet only claims to be the one it says: it is not told a path or a file's name.
    pub(crate) fn only_when_paired(&self) -> Result<(), crate::send::SendError> {
        if self.opener.as_ref().is_none_or(|o| o.paired()) {
            return Ok(());
        }
        Err(crate::send::SendError::Refused {
            status: crate::gen::ERR_NOT_PAIRED,
            message: "this device is not paired yet".into(),
        })
    }

    /// This attempt's number, for the `JobOpen` that begins it. Its upper half is this start of the program's own: by it the
    /// other side tells an attempt after a broken connection from one of a program that was started again (SPEC.md §12.10).
    pub(crate) fn begin(&mut self) -> Option<u32> {
        static RUNS: LazyLock<AtomicU32> = LazyLock::new(|| {
            let [a, b] = crate::keys::random_bytes().unwrap_or_default();
            AtomicU32::new(u32::from_be_bytes([a, b, 0, 0]))
        });
        self.run = Some(RUNS.fetch_add(1, Ordering::Relaxed));
        self.run
    }

    /// Whether `ack` answers this attempt: not an earlier one that was stopped while the other side still opened it. An
    /// older node does not say.
    pub(crate) fn answers(&self, ack: &crate::gen::JobOpenAck) -> bool {
        ack.run.is_none() || ack.run == self.run
    }

    /// The lane frame `seq` is of an earlier run of this job on the same session, and was still on its way when this
    /// one began: it names its files by that run's list (SPEC.md §12.3).
    pub(crate) fn of_an_earlier_run(&self, seq: u32) -> bool {
        // The counter wraps: "earlier" is the half of the numbers before it.
        self.first_seq
            .is_some_and(|first| seq.wrapping_sub(first) > u32::MAX / 2)
    }

    /// This side grants its sender `credit` bytes: that much lane data may wait here for the job. Before it is granted.
    pub(crate) fn expect_credit(&self, credit: u64) {
        let most = Room::of_credit(credit);
        self.rx.room.most.store(most, Ordering::Relaxed);
    }

    /// The session's lanes that are up right now.
    pub fn lanes(&self) -> Vec<LaneTx> {
        self.router.lanes()
    }

    /// The session's lane `id`, if it is up.
    pub fn lane(&self, id: u16) -> Option<LaneTx> {
        self.router.lane(id)
    }

    /// Bytes of data frames that came on the lanes that are up, those of frames still arriving included; and how many frames
    /// have come whole. Of all jobs of the session: whose a frame is shows only when it is here.
    pub(crate) fn data_rx(&self) -> (u64, u64) {
        let lanes = self.router.lanes.lock().unwrap();
        let bytes = lanes.values().map(|l| l.tx.outbox.data_rx()).sum();
        (bytes, self.router.data_frames.load(Ordering::Relaxed))
    }

    /// The session's router, for work that outlives a borrow of this link.
    pub(crate) fn router(&self) -> Arc<Router> {
        self.router.clone()
    }

    /// The session's lane opener; `None` on the side that did not dial (only the dialling side
    /// opens lanes).
    pub fn opener(&self) -> Option<&Arc<dyn LaneOpener>> {
        self.opener.as_ref()
    }
}

/// Tells the other side that nobody runs the job here any more, when the future that ran it is dropped (a timeout, a
/// `select!`) or fails. It cannot know otherwise: the session lives on, and it would wait for the rest of the job, which keeps
/// its files open, its destination busy and its share of the memory taken. What it has stays, and the job can be opened again.
/// The reason is not `ERR_CANCELLED`, which is a user's word: an application that gives a job a time limit begins the next
/// attempt at once, and what the other side still prepares for this one (a long listing) serves that (SPEC.md §11.7).
pub(crate) struct Farewell {
    control: ConnTx,
    job_id: JobId,
    router: Arc<Router>,
    id: Arc<()>,
    /// The job has ended on both sides: nothing is to be said.
    pub over: bool,
    /// The other side would not understand: an older console that still lists a folder for the job takes it for its user's
    /// word, forgets the listing, and begins it anew for every attempt.
    mute: bool,
}

impl Drop for Farewell {
    fn drop(&mut self) {
        if !self.over && !self.mute {
            // Not when another run has taken the job over on this session: its JobOpen has ended this one there, and this
            // would end the new one. Under the lock its registration takes: a JobOpen behind it comes behind this.
            let jobs = self.router.jobs.lock().unwrap();
            if !jobs
                .get(&self.job_id)
                .is_some_and(|i| Arc::ptr_eq(&i.id, &self.id))
            {
                return;
            }
            let gone = crate::gen::JobCancel {
                job_id: self.job_id,
                reason: crate::gen::ERR_UNKNOWN_JOB,
            };
            let _ = self.control.outbox.try_send(0, &gone);
        }
    }
}

impl JobLink {
    pub(crate) fn farewell(&self) -> Farewell {
        Farewell {
            control: self.control.clone(),
            job_id: self.job_id,
            router: self.router.clone(),
            id: self.rx.id.clone(),
            over: false,
            mute: self.opener.as_ref().is_some_and(|o| !o.knows_left_runs()),
        }
    }
}

impl Drop for JobLink {
    fn drop(&mut self) {
        self.router.unregister(&self.job_id, &self.rx.id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::conn::{FrameReader, FrameWriter};
    use crate::session::Timing;
    use tokio::io::{duplex, split};
    use tokio::time::{timeout, Duration};

    /// A lane frame for `job`: only the first 16 bytes matter to the router.
    fn frame_for(job: JobId) -> Frame {
        let mut body = vec![0u8; 32];
        body[..16].copy_from_slice(&job);
        Frame {
            ty: crate::gen::Chunk::TYPE,
            flags: 0,
            channel: 0,
            body,
        }
    }

    /// A real `Outbox` (a duplex pipe with `drive` behind it), for the tests that need a
    /// lane to come up.
    fn outbox() -> Outbox {
        let (a, _b) = duplex(4096);
        let (r, w) = split(a);
        let (tx, _rx) = mpsc::channel(1);
        let (_link, outbox) = crate::link::drive(
            FrameReader::new(r),
            FrameWriter::new(w),
            Timing::default(),
            tx,
        );
        outbox
    }

    #[tokio::test]
    async fn closing_a_lane_wakes_the_task_that_runs_it_and_only_that_generation() {
        let router = Arc::new(Router::default());
        let gen = router.lane_up(3, outbox());
        let closer = router.lane_closer(3, gen).expect("the lane is up");
        assert!(
            router.lane_closer(3, gen + 1).is_none(),
            "another generation"
        );
        router.lane(3).expect("the lane is up").close();
        // The permit is stored: a task that starts waiting after the close still sees it.
        timeout(Duration::from_secs(1), closer.notified())
            .await
            .expect("the lane's task was not told to close");
        router.lane_down(3, gen);
        assert!(router.lane_closer(3, gen).is_none(), "a lane that is down");
    }

    #[tokio::test]
    async fn a_frame_queued_from_a_lane_that_was_rejoined_names_the_old_lane() {
        // A frame read on lane 3 waits in the inbox while lane 3 dies and is joined again:
        // whatever the job does about that frame (ERR_CREDIT, the close) is for the old lane.
        let router = Router::default();
        let mut inbox = router.register([7; 16]);
        let old = router.lane_up(3, outbox());
        assert!(router.route_lane_gen(3, old, frame_for([7; 16])));
        router.lane_down(3, old);
        let new = router.lane_up(3, outbox());
        loop {
            match inbox.recv().await {
                Some(Inbound::Lane { lane: 3, .. }) => break,
                Some(_) => continue,
                None => panic!("the frame never arrived"),
            }
        }
        assert_eq!(inbox.lane_gen(), old);
        assert!(
            router.lane_of(3, inbox.lane_gen()).is_none(),
            "not the new lane"
        );
        assert!(router.lane_of(3, new).is_some());
        // A caller that does not know the generation gets the lane up now.
        router.route_lane(3, frame_for([7; 16])).await;
        assert!(matches!(inbox.recv().await, Some(Inbound::Lane { .. })));
        assert_eq!(inbox.lane_gen(), new);
    }

    /// SPEC.md §12.4: what a sender sends beyond its credit is not kept, whether the job reads or not.
    #[tokio::test]
    async fn lane_frames_beyond_the_credit_are_refused() {
        let router = Arc::new(Router::default());
        let (a, _b) = duplex(4096);
        drop(a);
        let link = JobLink::new([7; 16], router.clone(), ConnTx::new(outbox()), None);
        link.expect_credit(1 << 20);
        let big = || {
            let mut f = frame_for([7; 16]);
            f.body.resize(1 << 20, 0);
            f
        };
        let most = Room::of_credit(1 << 20) >> 20;
        let taken = (0..most + 5)
            .filter(|_| router.route_lane_gen(1, 1, big()))
            .count() as u64;
        assert_eq!(taken, most, "MiB kept for a job that granted 1 MiB");
        let mut link = link;
        assert!(matches!(link.rx.recv().await, Some(Inbound::Lane { .. })));
        assert!(router.route_lane_gen(1, 1, big()), "the job has read one");
    }

    /// A job that does not read (it checks a file on a slow drive, or waits for an answer itself) does not hold up the
    /// session: its lane frames wait apart, and the other side's Status, which comes all the time, is not kept at all.
    #[tokio::test]
    async fn a_job_that_does_not_read_holds_nobody_up() {
        let router = Router::default();
        let mut inbox = router.register([7; 16]);
        for _ in 0..1000 {
            router.route_lane(1, frame_for([7; 16])).await;
        }
        let status = || Frame {
            ty: crate::gen::Status::TYPE,
            ..frame_for([7; 16])
        };
        let done = || Frame {
            ty: crate::gen::JobDone::TYPE,
            ..frame_for([7; 16])
        };
        for _ in 0..1000 {
            timeout(Duration::from_secs(1), router.route_control(status()))
                .await
                .expect("the dispatcher waits behind a Status");
        }
        timeout(Duration::from_secs(1), router.route_control(done()))
            .await
            .expect("no room for a frame that counts");
        router.close("gone");
        // The session's end behind the job's own end: that comes first.
        assert!(
            matches!(inbox.recv().await, Some(Inbound::Control(f)) if f.ty == crate::gen::JobDone::TYPE)
        );
        assert!(matches!(inbox.recv().await, Some(Inbound::Closed(_))));
    }

    #[tokio::test]
    async fn a_full_inbox_still_hears_the_session_end() {
        // Lifecycle events ride their own channel: a `Closed` behind unread frames
        // would leave a job waiting on a session that is gone.
        let router = Router::default();
        let mut inbox = router.register([8; 16]);
        for _ in 0..64 {
            router.route_lane(1, frame_for([8; 16])).await;
        }
        router.close("done");
        let ev = timeout(Duration::from_secs(1), inbox.recv())
            .await
            .expect("no event within 1 s");
        assert!(matches!(ev, Some(Inbound::Closed(why)) if why == "done"));
    }

    #[tokio::test]
    async fn a_second_registration_ends_the_first_and_a_stale_link_cannot_take_the_id() {
        let router = Router::default();
        let mut first = router.register([9; 16]);
        let mut second = router.register([9; 16]);
        let ev = timeout(Duration::from_secs(1), first.recv())
            .await
            .expect("no event within 1 s");
        assert!(
            matches!(ev, Some(Inbound::Closed(_))),
            "the replaced job is told why"
        );
        assert!(first.recv().await.is_none(), "and then its channel ends");
        // The old link letting go must not unregister the one that replaced it.
        let stale = first.id.clone();
        router.unregister(&[9; 16], &stale);
        assert!(router.has_job(&[9; 16]), "a stale link took the id away");
        router.route_lane(1, frame_for([9; 16])).await;
        assert!(matches!(second.recv().await, Some(Inbound::Lane { .. })));
    }

    #[tokio::test]
    async fn a_lane_that_comes_up_as_the_session_ends_is_not_reported() {
        let router = Router::default();
        let mut inbox = router.register([10; 16]);
        router.close("done");
        let ev = timeout(Duration::from_secs(1), inbox.recv())
            .await
            .expect("no event within 1 s");
        assert!(matches!(ev, Some(Inbound::Closed(_))));
        router.lane_up(3, outbox());
        assert!(router.lanes().is_empty(), "a closed router has no lanes");
        assert!(
            timeout(Duration::from_millis(100), inbox.recv())
                .await
                .is_err(),
            "a lane came up after the session ended"
        );
    }

    #[tokio::test]
    async fn a_registration_that_races_close_still_hears_it() {
        // `close` sets its flag before it takes `lanes`, and `register` checks the flag
        // *under* `lanes`: an inbox that reaches the insert while the router closes in
        // between must still be told, or its job waits on a session that is gone forever.
        // The test holds `lanes` so the register thread reads the flag (still open), then
        // sets it and lets go — the exact interleaving a check outside the lock misses.
        let router = Arc::new(Router::default());
        let held = router.lanes.lock().unwrap();
        let r = router.clone();
        let t = std::thread::spawn(move || r.register([11; 16]));
        std::thread::sleep(Duration::from_millis(50));
        *router.closed.lock().unwrap() = Some("done".into());
        drop(held);
        let mut inbox = t.join().unwrap();
        let ev = timeout(Duration::from_secs(1), inbox.recv())
            .await
            .expect("a closed router told the new job");
        assert!(matches!(ev, Some(Inbound::Closed(why)) if why == "done"));
    }

    #[tokio::test]
    async fn a_lane_that_lands_while_the_session_is_closing_is_not_kept() {
        let router = Arc::new(Router::default());
        let ob = outbox();
        let held = router.lanes.lock().unwrap();
        let r = router.clone();
        let t = std::thread::spawn(move || r.lane_up(3, ob));
        std::thread::sleep(Duration::from_millis(50));
        *router.closed.lock().unwrap() = Some("done".into());
        drop(held);
        t.join().unwrap();
        assert!(router.lanes().is_empty(), "a closed router kept a lane");
    }
}
