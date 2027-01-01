//! Faults of the receiver that were fixed in 1.0.36, each with a test that notices if it comes back: what a resume
//! may trust, two jobs in one place, small files and their log, drives that fail, get full or go away, and how a job
//! ends.
mod histories;

use super::*;

/// The ids of the jobs: each test has folders of its own, so they can be the same everywhere.
const A: [u8; 16] = [0xa1; 16];
const B: [u8; 16] = [0xb2; 16];

/// For what must come. Nothing here waits for it to pass.
const LIMIT: Duration = Duration::from_secs(30);

// ---- helpers ----

/// A folder of the test's own, gone when it ends.
struct Dir(PathBuf);

fn dir(tag: &str) -> Dir {
    Dir(fresh_dir(tag))
}

impl std::ops::Deref for Dir {
    type Target = Path;
    fn deref(&self) -> &Path {
        &self.0
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// So many MiB. No two blocks of it are alike, nor one with the same block of another seed, and no byte is 0.
fn content(mib: u64, seed: u8) -> Vec<u8> {
    let mut v = Vec::with_capacity((mib * GROUP) as usize);
    for i in 0..mib * GROUP / 4096 {
        let x = 2 * i + 6 * (i >> 8) + 10 * u64::from(seed);
        v.extend_from_slice(&[x as u8 | 1; 4096]);
    }
    v
}

/// The hash of a file's bytes.
fn hash(data: &[u8]) -> [u8; 32] {
    *blake3::hash(data).as_bytes()
}

/// A sink whose small files are durable in their places at once.
fn plain(root: &Path) -> LocalSink {
    LocalSink::new(root.into(), false).with_log(false, PackOpts::default())
}

/// A sink with a log for its small files, whatever this system's default is. They stay in it until the job ends.
fn logging(root: &Path) -> LocalSink {
    let log = PackOpts {
        age: Duration::from_secs(3600),
        ..PackOpts::default()
    };
    LocalSink::new(root.into(), false).with_log(true, log)
}

/// What a [`Watched`] sink is about to do.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Step {
    /// To read a block of an unfinished file, which a resume checks.
    Read,
    /// To make the files of the log again where a stop has damaged them.
    Recover,
    /// To make the files of the log durable in their places, all of them or as many as the log is too long by.
    Sweep,
    /// To put the finished folder in its place.
    Finish,
}

/// A `LocalSink` with something in front of its steps: a test holds it there, lets it fail, or does something
/// meanwhile.
struct Watched {
    inner: LocalSink,
    before: Box<dyn Fn(Step) -> io::Result<()> + Send + Sync>,
}

impl Watched {
    fn new(
        inner: LocalSink,
        before: impl Fn(Step) -> io::Result<()> + Send + Sync + 'static,
    ) -> Self {
        Self {
            inner,
            before: Box::new(before),
        }
    }
}

#[rustfmt::skip]
impl Sink for Watched {
    fn read_at(&self, id: u32, off: u64, b: &mut [u8]) -> io::Result<usize> {
        (self.before)(Step::Read)?;
        self.inner.read_at(id, off, b)
    }
    fn recover_log(&self, st: &State) -> io::Result<Vec<u32>> {
        if !st.unswept.is_empty() { (self.before)(Step::Recover)?; }
        self.inner.recover_log(st)
    }
    fn sweep(&self, force: bool) -> io::Result<Vec<u32>> {
        if force && self.inner.unswept() > 0 { (self.before)(Step::Sweep)?; }
        self.inner.sweep(force)
    }
    fn finish(&self) -> io::Result<()> {
        (self.before)(Step::Finish)?;
        self.inner.finish()
    }
    fn prepare(&self, m: &Manifest) -> io::Result<()> { self.inner.prepare(m) }
    fn check(&self, m: &Manifest) -> io::Result<()> { self.inner.check(m) }
    fn write_at(&self, id: u32, off: u64, d: &[u8]) -> io::Result<()> { self.inner.write_at(id, off, d) }
    fn write_whole(&self, id: u32, d: &[u8]) -> io::Result<()> { self.inner.write_whole(id, d) }
    fn write_whole_root(&self, id: u32, r: &[u8; 32], d: &[u8]) -> io::Result<()> { self.inner.write_whole_root(id, r, d) }
    fn sync(&self, ids: &[u32]) -> io::Result<()> { self.inner.sync(ids) }
    fn enable_log(&self, d: &Path) { self.inner.enable_log(d) }
    fn sync_batch(&self, s: &[u32], l: &[u32]) -> io::Result<Vec<LoggedGroup>> { self.inner.sync_batch(s, l) }
    fn batch_journaled(&self, g: &[LoggedGroup]) { self.inner.batch_journaled(g) }
    fn unswept(&self) -> usize { self.inner.unswept() }
    fn log_pressure(&self) -> bool { self.inner.log_pressure() }
    fn sweep_journaled(&self, ids: &[u32]) { self.inner.sweep_journaled(ids) }
    fn log_cleanup(&self) { self.inner.log_cleanup() }
    fn missing(&self, d: &BTreeSet<u32>) -> Vec<u32> { self.inner.missing(d) }
    fn untouched(&self, id: u32) -> bool { self.inner.untouched(id) }
    fn commit(&self, id: u32) -> io::Result<()> { self.inner.commit(id) }
    fn sync_committed(&self, ids: &[u32]) -> io::Result<()> { self.inner.sync_committed(ids) }
    fn resume_key(&self) -> Option<(String, bool)> { self.inner.resume_key() }
    fn resume_staged(&self, j: bool, a: bool) { self.inner.resume_staged(j, a) }
    fn discard_staged(&self) -> io::Result<()> { self.inner.discard_staged() }
    fn position(&self, d: &BTreeSet<u32>, p: &BTreeMap<u32, RangeSet>) -> io::Result<()> { self.inner.position(d, p) }
}

/// A [`Gate`] that opens when the test ends, however it ends: a thread left waiting at it would hold up the runtime's
/// end.
#[derive(Default)]
struct Door(Arc<Gate>);

impl Drop for Door {
    fn drop(&mut self) {
        self.0.open();
    }
}

impl Door {
    /// `sink`, held at this door before each step of this kind.
    fn before(&self, step: Step, sink: LocalSink) -> Watched {
        let gate = self.0.clone();
        Watched::new(sink, move |s| {
            if s == step {
                gate.pass();
            }
            Ok(())
        })
    }
}

/// What the drive does to one file, once.
#[derive(Clone, Copy, PartialEq)]
enum Fault {
    /// It gets full in the middle of the file.
    Full,
    /// An fsync of the file fails, and what it had is lost. Linux takes it for written from then on: the next fsync
    /// goes well.
    #[cfg(unix)]
    LostWrite,
}
static FAULTS: Mutex<Vec<(PathBuf, Fault)>> = Mutex::new(Vec::new());

fn strikes(fault: Fault, is: impl Fn(&Path) -> bool) -> bool {
    let mut all = FAULTS.lock().unwrap();
    let i = all.iter().position(|(p, f)| *f == fault && is(p));
    i.map(|i| all.swap_remove(i)).is_some()
}

/// `LocalSink` is about to write `data` to `f`, for the small file at `p`.
pub(in crate::recv) fn drive_gets_full(p: &Path, f: &std::fs::File, data: &[u8]) -> io::Result<()> {
    if !strikes(Fault::Full, |q| q == p) {
        return Ok(());
    }
    verify::write_all_at(f, &data[..data.len() / 4], 0)?;
    Err(io::ErrorKind::StorageFull.into())
}

/// `f` is about to be synced.
#[cfg(unix)]
pub(in crate::recv) fn failed_fsync(f: &std::fs::File) -> Option<io::Error> {
    let is = f.metadata().ok()?;
    let same = |p: &Path| std::fs::metadata(p).is_ok_and(|m| which_file(&m) == which_file(&is));
    if !strikes(Fault::LostWrite, same) {
        return None;
    }
    verify::write_all_at(f, &vec![0; is.len() as usize], 0).unwrap();
    Some(io::Error::from_raw_os_error(libc::EIO))
}

/// Small files, in one frame.
fn bundle(job: [u8; 16], files: &[(u32, &[u8])]) -> crate::conn::Frame {
    let record = |(id, data): &(u32, &[u8])| gen::BundleRecord {
        file_id: *id,
        root: hash(data),
        data: data.to_vec(),
    };
    let b = Bundle {
        job_id: job,
        records: files.iter().map(record).collect(),
    };
    frame_of(&b, 0)
}

/// One attempt of a job. The receiver runs on a session of its own, and the test is the sender.
struct Attempt {
    job: [u8; 16],
    /// The job's folder.
    dir: PathBuf,
    task: tokio::task::JoinHandle<Result<RecvReport, SendError>>,
    router: Arc<Router>,
    /// What the receiver has sent. A task of its own reads it: `FrameReader::recv` must not be dropped half way.
    heard: mpsc::UnboundedReceiver<crate::conn::Frame>,
    /// Frames that `send` has sent, and those the receiver has said it got.
    sent: usize,
    received: usize,
    session: (tokio::task::JoinHandle<()>, Box<dyn std::any::Any + Send>),
}

impl Attempt {
    fn new(job: [u8; 16], m: &Manifest, sink: impl Sink + 'static, jobs: &Path) -> Self {
        Self::with(job, m, Arc::new(sink), staged_opts(jobs))
    }

    fn with(job: [u8; 16], m: &Manifest, sink: Arc<dyn Sink>, o: RecvOptions) -> Self {
        let m = Arc::new(m.clone());
        Self::on(job, &o.jobs_dir.clone(), move |mut link| {
            tokio::spawn(async move { run(&mut link, m, None, sink, o).await })
        })
    }

    /// `receive` runs the job on the link it is given.
    fn on(
        job: [u8; 16],
        jobs: &Path,
        receive: impl FnOnce(JobLink) -> tokio::task::JoinHandle<Result<RecvReport, SendError>>,
    ) -> Self {
        let Wired {
            link,
            router,
            mut peer,
            _keep,
        } = wired(job, None);
        let (tx, heard) = mpsc::unbounded_channel();
        let ear = tokio::spawn(async move {
            while let Ok(f) = peer.recv().await {
                let _ = tx.send(f);
            }
        });
        Self {
            job,
            dir: journal::job_dir(jobs, &job),
            task: receive(link),
            router,
            heard,
            sent: 0,
            received: 0,
            session: (ear, Box::new(_keep)),
        }
    }

    // What a sender sends.

    /// Small files, in one frame.
    async fn small(&self, files: &[(u32, &[u8])]) {
        self.router.route_lane(1, bundle(self.job, files)).await;
    }

    /// Block `g` of a large file.
    async fn block(&self, id: u32, data: &[u8], g: u64) {
        send_group(&self.router, self.job, id, data, g).await;
    }

    /// The hash of a large file, which goes out behind its last block.
    async fn root(&self, id: u32, root: [u8; 32]) {
        let r = FileRoot {
            job_id: self.job,
            file_id: id,
            root,
        };
        self.router.route_control(frame_of(&r, 0)).await;
    }

    /// All of a large file.
    async fn large(&self, id: u32, data: &[u8]) {
        for g in 0..(data.len() as u64).div_ceil(GROUP) {
            self.block(id, data, g).await;
        }
        self.root(id, hash(data)).await;
    }

    /// The list of files. `first`: the number of the first frame that belongs to it.
    async fn list(&self, m: &Manifest, first: Option<u32>) {
        for p in m.pages(self.job) {
            self.router.route_control(frame_of(&p, 0)).await;
        }
        let end = ManifestEnd {
            job_id: self.job,
            files: m.files(),
            bytes: m.bytes(),
            manifest_hash: m.hash(),
            first_seq: first,
        };
        self.router.route_control(frame_of(&end, 0)).await;
    }

    /// Everything that the receiver does not have yet, `files` being the contents of all. Returns what it said it
    /// had.
    async fn serve(&mut self, files: &[&[u8]]) -> Had {
        let map: gen::JobMap = self.until().await;
        let had = Had::of(&map);
        for (id, data) in (0u32..).zip(files) {
            if had.files.contains(&id) {
                continue;
            }
            if data.len() < gen::LARGE_CUTOFF as usize {
                self.small(&[(id, data)]).await;
                continue;
            }
            for g in 0..(data.len() as u64).div_ceil(GROUP) {
                let there = |r: &FileRange| {
                    r.file_id == id && (r.offset..r.offset + r.len).contains(&(g * GROUP))
                };
                if !map.partial.iter().any(there) {
                    self.block(id, data, g).await;
                }
            }
            self.root(id, hash(data)).await;
        }
        had
    }

    /// Data, as far as the window lets it out, of which `room` is left. `false`: no more room came for so long.
    async fn send(
        &mut self,
        frames: &mut VecDeque<crate::conn::Frame>,
        room: &mut u64,
        patience: Duration,
    ) -> bool {
        while let Some(f) = frames.pop_front() {
            let len = f.body.len() as u64;
            while *room < len {
                match tokio::time::timeout(patience, self.until::<Credit>()).await {
                    Ok(c) => *room += c.bytes,
                    Err(_) => {
                        frames.push_front(f);
                        return false;
                    }
                }
            }
            *room -= len;
            self.sent += 1;
            self.router.route_lane(1, f).await;
        }
        true
    }

    /// The receiver has read all that `send` has sent.
    async fn all_received(&mut self) {
        while self.received < self.sent {
            self.until::<Received>().await;
        }
    }

    // What it hears.

    /// The next message of this type.
    async fn until<M: FrameMessage>(&mut self) -> M {
        let (tick, mut quiet) = (Duration::from_millis(100), Duration::ZERO);
        loop {
            match tokio::time::timeout(tick, self.heard.recv()).await {
                Ok(Some(f)) => {
                    self.received += usize::from(f.ty == Received::TYPE);
                    if f.ty == M::TYPE {
                        return f.decode().unwrap();
                    }
                }
                Ok(None) => panic!("no {} came: the connection has ended", M::NAME),
                Err(_) => quiet += tick,
            }
            let ended = self.task.is_finished();
            let patience = if ended { LIMIT / 10 } else { LIMIT };
            assert!(
                quiet < patience,
                "no {} came (the attempt has ended: {ended})",
                M::NAME
            );
        }
    }

    /// Reads on until the receiver has called these files durable, and so many bytes of large ones.
    async fn durable(&mut self, files: &[u32], bytes: u64) {
        let (mut left, mut came) = (files.to_vec(), 0);
        while !left.is_empty() || came < bytes {
            let d: Durable = self.until().await;
            came += d.ranges.iter().map(|r| r.len).sum::<u64>();
            let named = |id: &u32| {
                d.files
                    .iter()
                    .any(|r| (r.first..r.first + r.count).contains(id))
            };
            left.retain(|id| !named(id));
        }
    }

    // How it ends.

    /// By itself.
    async fn end(self) -> Result<RecvReport, SendError> {
        let wait = tokio::time::timeout(LIMIT, self.task);
        wait.await.expect("the attempt never ended").unwrap()
    }

    /// Its session ends, as the run hears it (if it still listens); what the run does then is the caller's to see.
    fn hang_up(self) -> tokio::task::JoinHandle<Result<RecvReport, SendError>> {
        self.router.close("the connection is gone");
        self.session.0.abort();
        self.task
    }

    /// The application drops it. Returns once the file work that it leaves behind has ended.
    async fn dropped(self) {
        self.task.abort();
        let _ = self.task.await;
        idle(&self.dir).await;
    }
}

/// What the receiver told its sender it had: whole files, and so many MiB of others.
#[derive(Debug, PartialEq)]
struct Had {
    files: Vec<u32>,
    mib: u64,
}

const NOTHING: Had = Had {
    files: Vec::new(),
    mib: 0,
};

impl Had {
    fn of(map: &gen::JobMap) -> Self {
        let run = |r: &gen::FileRun| r.first..r.first + r.count;
        Self {
            files: map.done.iter().flat_map(run).collect(),
            mib: map.partial.iter().map(|r| r.len).sum::<u64>() >> 20,
        }
    }
}

/// Returns once nobody works in the job's folder any more: no run, and nothing that one left behind.
async fn idle(job_dir: &Path) {
    let lock = job_dir_lock(job_dir);
    let wait = tokio::time::timeout(LIMIT, lock.lock());
    drop(wait.await.expect("the work of the last run never ended"));
}

/// An unfinished job that has the first `mib` MiB of its one file.
async fn partly(job: [u8; 16], m: &Manifest, sink: LocalSink, jobs: &Path, data: &[u8], mib: u64) {
    let mut a = Attempt::new(job, m, sink, jobs);
    for g in 0..mib {
        a.block(0, data, g).await;
    }
    a.durable(&[], mib * GROUP).await;
    a.dropped().await;
}

/// Turns the clock of the runtime on, for what it waits for.
async fn later(by: Duration) {
    tokio::time::pause();
    tokio::time::advance(by + Duration::from_millis(1)).await;
    tokio::time::resume();
}

/// What the journal of a job says.
fn journaled(job_dir: &Path) -> State {
    let mut st = State::default();
    let recs = Journal::read(job_dir).unwrap();
    recs.iter().for_each(|r| st.apply(r));
    st
}

/// The names in a folder.
fn names_in(d: &Path) -> Vec<String> {
    let all = std::fs::read_dir(d).unwrap();
    let mut names: Vec<_> = all
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

fn read(p: impl AsRef<Path>) -> Vec<u8> {
    std::fs::read(&p).unwrap_or_else(|e| panic!("{}: {e}", p.as_ref().display()))
}

/// What a small file says.
fn text(p: impl AsRef<Path>) -> String {
    String::from_utf8_lossy(&read(p)).into_owned()
}

/// Makes something at `p` that is there and cannot be read: a link to itself. (Unlike a file without permissions it
/// stops root, too.)
#[cfg(unix)]
fn unreadable(p: &Path) {
    std::os::unix::fs::symlink(p, p).unwrap();
}

// ---- what a resume may trust ----

/// Two jobs that keep their records in different folders write one file, one after the other. The program's last
/// write was to this very file, and it has checked what the first job had of it; what the second one wrote since must
/// come again.
#[tokio::test]
async fn what_another_job_wrote_into_an_unfinished_file_is_sent_again() {
    let d = dir("others-bytes");
    let (root, jobs) = (d.join("got"), d.join("jobs"));
    std::fs::create_dir(&root).unwrap();
    let (one, two) = (content(10, 1), content(10, 2));
    let m = named(&[("game.bin", &one)]);
    partly(A, &m, plain(&root), &jobs, &one, 9).await;
    partly(B, &m, plain(&root), &d.join("jobs2"), &two, 2).await;
    let mut a = Attempt::new(A, &m, plain(&root), &jobs);
    let had = a.serve(&[&one]).await;
    a.end().await.unwrap();
    assert!(
        read(root.join("game.bin")) == one,
        "the file is a mix of both"
    );
    assert_eq!((had.files, had.mib), (vec![], 7));
}

/// After a restart of the program a resume reads all that it has: ten minutes for 100 GB on a hard disk. Meanwhile
/// the sender hears that the receiver is there (it would give it up), and a stop is heard at once.
#[tokio::test]
async fn a_long_check_is_told_to_the_sender_and_can_be_stopped() {
    let d = dir("long-check");
    let (root, jobs) = (d.join("got"), d.join("jobs"));
    let data = content(4, 1);
    let m = named(&[("big", &data)]);
    partly(A, &m, plain(&root), &jobs, &data, 3).await;
    let (door, o) = (Door::default(), staged_opts(&jobs));
    let cancel = o.cancel.clone();
    let sink = Arc::new(door.before(Step::Read, plain(&root)));
    let mut a = Attempt::with(A, &m, sink, o);
    door.0.entered(1).await;
    later(STATUS_EVERY).await;
    a.until::<gen::Status>().await;
    cancel.store(true, Ordering::Relaxed);
    assert_eq!(a.until::<JobCancel>().await.reason, gen::ERR_CANCELLED);
    let r = a.end().await; // while the drive still reads
    assert!(matches!(r, Err(SendError::Cancelled)), "{r:?}");
}

/// The user stops a job in the middle of that check. What was not looked at yet is not damaged: it must not be sent
/// again.
#[tokio::test]
async fn a_stop_during_the_check_costs_nothing() {
    let d = dir("stop-in-check");
    let (root, jobs) = (d.join("got"), d.join("jobs"));
    let data = content(6, 1);
    let m = named(&[("big", &data)]);
    partly(A, &m, plain(&root), &jobs, &data, 5).await;
    let o = staged_opts(&jobs);
    let (cancel, reads) = (o.cancel.clone(), std::sync::atomic::AtomicU32::new(0));
    let sink = Watched::new(plain(&root), move |s| {
        if s == Step::Read && reads.fetch_add(1, Ordering::SeqCst) == 1 {
            cancel.store(true, Ordering::Relaxed);
        }
        Ok(())
    });
    let a = Attempt::with(A, &m, Arc::new(sink), o);
    let job = a.dir.clone();
    let r = a.end().await;
    assert!(matches!(r, Err(SendError::Cancelled)), "{r:?}");
    idle(&job).await;
    let mut a = Attempt::new(A, &m, plain(&root), &jobs);
    assert_eq!(Had::of(&a.until().await).mib, 5);
}

/// Another program, or an earlier attempt that still writes, has the job's folder. A stop is heard all the same.
#[tokio::test]
async fn a_stop_is_heard_while_the_jobs_folder_is_taken() {
    let d = dir("stop-waiting");
    let jobs = d.join("jobs");
    let other = crate::fslock::lock(&journal::job_dir(&jobs, &A).join("run")).unwrap();
    let o = staged_opts(&jobs);
    let cancel = o.cancel.clone();
    let m = named(&[("a", b"x")]);
    let a = Attempt::with(A, &m, Arc::new(plain(&d.join("got"))), o);
    cancel.store(true, Ordering::Relaxed);
    let r = tokio::time::timeout(LIMIT, a.task).await;
    drop(other); // or the thread that waits for it would never end
    let r = r.expect("the stop was not heard").unwrap();
    assert!(matches!(r, Err(SendError::Cancelled)), "{r:?}");
}

/// A power cut may take the last hashes, and a drive a block. Only blocks that do not match their hash are sent
/// again; the whole file was, 100 GB for one of them.
#[tokio::test]
async fn only_the_blocks_that_do_not_match_are_sent_again() {
    let d = dir("bad-blocks");
    let (root, jobs) = (d.join("got"), d.join("jobs"));
    let data = content(6, 1);
    let m = named(&[("big", &data)]);
    partly(A, &m, plain(&root), &jobs, &data, 5).await;
    let damage = |p: PathBuf, off: u64, with: &[u8]| {
        let f = std::fs::OpenOptions::new().write(true).open(p).unwrap();
        verify::write_all_at(&f, with, off).unwrap();
    };
    damage(d.join("got.ava-part/big"), GROUP + 100, b"damaged");
    let hashes = journal::job_dir(&jobs, &A).join("0.ob");
    damage(hashes, 4 * 32, &[0; 32]); // the one of the fifth block
    let mut a = Attempt::new(A, &m, plain(&root), &jobs);
    let had = a.serve(&[&data]).await;
    a.end().await.unwrap();
    assert!(read(root.join("big")) == data);
    assert_eq!(had.mib, 3);
}

/// A sink that writes one stream, as an archive is one: each file begins at the sum of the sizes before it. At a
/// resume it cuts the stream behind what counts (SPEC.md §10.1). It is in memory, and as long as all files from the
/// start.
struct Stream {
    name: PathBuf,
    sizes: Vec<u64>,
    bytes: Mutex<Vec<u8>>,
}

impl Stream {
    fn at(&self, id: u32, off: u64) -> usize {
        (self.sizes[..id as usize].iter().sum::<u64>() + off) as usize
    }
}

impl Sink for Stream {
    fn prepare(&self, _: &Manifest) -> io::Result<()> {
        Ok(())
    }
    fn write_at(&self, id: u32, off: u64, d: &[u8]) -> io::Result<()> {
        let at = self.at(id, off);
        self.bytes.lock().unwrap()[at..at + d.len()].copy_from_slice(d);
        Ok(())
    }
    fn write_whole(&self, id: u32, d: &[u8]) -> io::Result<()> {
        self.write_at(id, 0, d)
    }
    fn sync(&self, _: &[u32]) -> io::Result<()> {
        Ok(())
    }
    fn read_at(&self, id: u32, off: u64, b: &mut [u8]) -> io::Result<usize> {
        let at = self.at(id, off);
        b.copy_from_slice(&self.bytes.lock().unwrap()[at..at + b.len()]);
        Ok(b.len())
    }
    fn commit(&self, _: u32) -> io::Result<()> {
        Ok(())
    }
    fn finish(&self) -> io::Result<()> {
        Ok(())
    }
    fn resume_key(&self) -> Option<(String, bool)> {
        Some((self.name.to_string_lossy().into_owned(), false))
    }
    fn position(&self, done: &BTreeSet<u32>, partial: &BTreeMap<u32, RangeSet>) -> io::Result<()> {
        let next = done.len() as u32;
        let have = partial.get(&next).map_or(0, RangeSet::covered);
        let end = self.at(next, have);
        self.bytes.lock().unwrap()[end..].fill(0);
        Ok(())
    }
}

/// A damaged block in the middle of an ordered job's file (an archive). What lies behind it is good, and does not
/// count: the sink is told how many bytes it has, and cuts its stream there. It got a hole, and the archive was
/// called complete.
#[tokio::test]
async fn an_ordered_job_goes_on_from_the_first_damaged_block() {
    let d = dir("stream");
    let jobs = d.join("jobs");
    let (a, b) = (content(1, 1), content(6, 2));
    let m = named(&[("a", &a), ("b", &b)]);
    let sink = Arc::new(Stream {
        name: d.join("got.zip"),
        sizes: m.entries.iter().map(|e| e.size).collect(),
        bytes: Mutex::new(vec![0; m.bytes() as usize]),
    });
    let ordered = || RecvOptions {
        flags: gen::JF_ORDERED,
        ordered: true,
        ..staged_opts(&jobs)
    };
    let mut first = Attempt::with(A, &m, sink.clone(), ordered());
    first.block(0, &a, 0).await;
    first.root(0, hash(&a)).await;
    for g in 0..5 {
        first.block(1, &b, g).await;
    }
    first.durable(&[0], 6 * GROUP).await;
    first.dropped().await;
    sink.bytes.lock().unwrap()[3 * GROUP as usize + 5] ^= 1; // in the third block of b
    let mut again = Attempt::with(A, &m, sink.clone(), ordered());
    let had = again.serve(&[&a, &b]).await;
    again.end().await.unwrap();
    assert!(
        *sink.bytes.lock().unwrap() == [a, b].concat(),
        "the stream has a hole"
    );
    assert_eq!((had.files, had.mib), (vec![0], 2));
}

/// The record of a job, or its unfinished file, cannot be read for a moment: no descriptor is left, or another
/// program has it open. That attempt ends, and the next one goes on. Both were taken for gone, and everything came
/// again.
#[cfg(unix)]
#[tokio::test]
async fn a_moment_in_which_a_file_cannot_be_read_costs_nothing() {
    let d = dir("unreadable");
    let (root, jobs) = (d.join("got"), d.join("jobs"));
    let data = content(4, 1);
    let m = named(&[("big", &data)]);
    partly(A, &m, plain(&root), &jobs, &data, 3).await;
    let (journal, aside) = (journal::job_dir(&jobs, &A).join("journal"), d.join("aside"));
    std::fs::rename(&journal, &aside).unwrap();
    unreadable(&journal);
    let r = Attempt::new(A, &m, plain(&root), &jobs).end().await;
    assert!(
        matches!(&r, Err(SendError::Refused { status, .. }) if *status == gen::ERR_BUSY),
        "{r:?}"
    );
    assert!(journal.is_symlink(), "a new record was put in its place");
    std::fs::rename(&aside, &journal).unwrap();
    let busy = Watched::new(plain(&root), |s| match s {
        Step::Read => Err(io::ErrorKind::ResourceBusy.into()),
        _ => Ok(()),
    });
    let r = Attempt::new(A, &m, busy, &jobs).end().await;
    assert!(r.is_err());
    let mut a = Attempt::new(A, &m, plain(&root), &jobs);
    assert_eq!(Had::of(&a.until().await).mib, 3);
}

/// Somebody deletes the unfinished file while the job runs. It was made anew, and what it had before came out as
/// zeros in a file that was called complete. Now the attempt ends with an error, and the next one asks for all of it.
#[tokio::test]
async fn an_unfinished_file_deleted_during_the_job_is_not_made_anew() {
    let d = dir("deleted-under-way");
    let (root, jobs) = (d.join("got"), d.join("jobs"));
    let data = content(3, 1);
    let m = named(&[("big", &data)]);
    partly(A, &m, plain(&root), &jobs, &data, 2).await;
    let mut a = Attempt::new(A, &m, plain(&root), &jobs);
    assert_eq!(Had::of(&a.until().await).mib, 2);
    std::fs::remove_file(d.join("got.ava-part/big")).unwrap();
    a.block(0, &data, 2).await;
    a.root(0, hash(&data)).await;
    assert!(a.end().await.is_err(), "it ended well, with zeros in it");
    let mut a = Attempt::new(A, &m, plain(&root), &jobs);
    let had = a.serve(&[&data]).await;
    a.end().await.unwrap();
    assert!(read(root.join("big")) == data);
    assert_eq!(had, NOTHING);
}

/// The destination with a slash at its end: `got/.ava-part` is in it, so it was there at the end and the job was
/// refused for good. And as 1.0.35 wrote it into the record, just as the application had given it (on Windows with
/// either slash): that is the same place, and the job goes on.
#[tokio::test]
async fn it_does_not_matter_how_the_destination_is_written() {
    let d = dir("same-place");
    let jobs = d.join("jobs");
    let data = content(3, 1);
    let m = named(&[("big", &data)]);
    let mut a = Attempt::new(
        A,
        &m,
        plain(Path::new(&format!("{}/", d.join("one").display()))),
        &jobs,
    );
    a.serve(&[&data]).await;
    a.end().await.unwrap();
    assert_eq!(names_in(&d.join("one")), ["big"]);

    partly(B, &m, plain(&d.join("two")), &jobs, &data, 2).await;
    let job = journal::job_dir(&jobs, &B);
    let st = journaled(&job);
    let open = JnlOpen {
        root: format!("{}//two", d.display()),
        ..st.open.clone().unwrap()
    };
    Journal::open(&job).unwrap().0.compact(&open, &st).unwrap();
    let mut b = Attempt::new(B, &m, plain(&d.join("two")), &jobs);
    assert_eq!(Had::of(&b.until().await).mib, 2);
}

/// The list names another hash for a file than before, with the same size and time: the source has changed. What is
/// here of it, finished or not, is the old one. (Before, only its size and time counted.)
#[tokio::test]
async fn a_file_with_another_hash_in_the_list_is_sent_again() {
    let d = dir("other-hash");
    let (root, jobs) = (d.join("got"), d.join("jobs"));
    let (old, new) = (content(3, 1), content(3, 2));
    let list = |big: &[u8], small: &[u8]| {
        let mut m = named(&[("big", big), ("small", small)]);
        m.entries[0].root = Some(hash(big));
        m.entries[1].root = Some(hash(small));
        m
    };
    let mut a = Attempt::new(A, &list(&old, b"old"), plain(&root), &jobs);
    a.small(&[(1, b"old")]).await;
    a.block(0, &old, 0).await;
    a.durable(&[1], GROUP).await;
    a.dropped().await;
    let mut a = Attempt::new(A, &list(&old, b"old"), plain(&root), &jobs);
    let same = Had::of(&a.until().await);
    a.dropped().await;
    let mut a = Attempt::new(A, &list(&new, b"new"), plain(&root), &jobs);
    let had = a.serve(&[&new, b"new"]).await;
    a.end().await.unwrap();
    assert_eq!((same.files, same.mib), (vec![1], 1));
    assert_eq!(had, NOTHING);
    assert!(read(root.join("big")) == new && text(root.join("small")) == "new");
}

// ---- two jobs in one place ----

/// A run that was stopped has returned, but not all of its work on the files: it makes files of its log again, or
/// durable. The next job for the same place waits for that. Otherwise the two write over each other's files, and
/// either one calls what it finds there its own.
async fn a_job_begun_while_a_stopped_one_still_works(step: Step) {
    let d = dir(&format!("still-works-{step:?}"));
    let (root, jobs) = (d.join("got"), d.join("jobs"));
    std::fs::create_dir(&root).unwrap();
    let big = content(1, 3);
    let list = |x: &[u8]| named(&[("a.txt", x), ("big", &big)]);
    let mut a = Attempt::new(A, &list(b"from A"), logging(&root), &jobs);
    a.small(&[(0, b"from A")]).await;
    a.durable(&[0], 0).await;
    a.dropped().await;
    // It goes on with its logged file, and the user stops it there.
    let (door, o) = (Door::default(), staged_opts(&jobs));
    let cancel = o.cancel.clone();
    let sink = Arc::new(door.before(step, logging(&root)));
    let a = Attempt::with(A, &list(b"from A"), sink, o);
    door.0.entered(1).await;
    cancel.store(true, Ordering::Relaxed);
    let r = a.end().await;
    assert!(matches!(r, Err(SendError::Cancelled)), "{r:?}");
    // Another device's job begins at once. It has the time to write, if it does not wait.
    let b = Attempt::new(B, &list(b"from B"), logging(&root), &jobs);
    b.small(&[(0, b"from B")]).await;
    b.large(1, &big).await;
    let t = Instant::now();
    while text(root.join("a.txt")) != "from B" && t.elapsed() < Duration::from_millis(300) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    door.0.open();
    b.end().await.unwrap();
    idle(&journal::job_dir(&jobs, &A)).await;
    assert_eq!(text(root.join("a.txt")), "from B");
    // The first one goes on later: the file is not its own any more.
    let mut a = Attempt::new(A, &list(b"from A"), logging(&root), &jobs);
    let had = a.serve(&[b"from A", &big]).await;
    a.end().await.unwrap();
    assert_eq!(had, NOTHING);
    assert_eq!(text(root.join("a.txt")), "from A");
}

#[tokio::test]
async fn a_job_waits_until_a_stopped_one_has_made_its_files_again() {
    a_job_begun_while_a_stopped_one_still_works(Step::Recover).await;
}

#[tokio::test]
async fn a_job_waits_until_a_stopped_one_has_made_its_files_durable() {
    a_job_begun_while_a_stopped_one_still_works(Step::Sweep).await;
}

/// Two unfinished jobs for one new folder, which somebody makes for a while. The first one goes on meanwhile: its
/// files are still in the unfinished folder, as its record says, and there it writes over those of the second. So the
/// second must let go of them, though the first one's sink had decided for the folder that is there.
#[tokio::test]
async fn a_job_takes_over_names_where_its_record_says_its_files_are() {
    let d = dir("right-folder");
    let (root, jobs) = (d.join("got"), d.join("jobs"));
    let big = content(1, 3);
    let list = |x: &[u8]| named(&[("a.txt", x), ("big", &big)]);
    for (n, (job, text)) in [(A, b"from A"), (B, b"from B"), (A, b"from A")]
        .into_iter()
        .enumerate()
    {
        if n == 2 {
            std::fs::create_dir(&root).unwrap();
        }
        let mut a = Attempt::new(job, &list(text), plain(&root), &jobs);
        a.small(&[(0, text)]).await;
        a.durable(&[0], 0).await;
        a.dropped().await;
    }
    std::fs::remove_dir(&root).unwrap();
    let mut b = Attempt::new(B, &list(b"from B"), plain(&root), &jobs);
    let had = b.serve(&[b"from B", &big]).await;
    b.end().await.unwrap();
    assert_eq!(text(root.join("a.txt")), "from B");
    assert_eq!(had, NOTHING);
}

/// A finished download whose folder was deleted since is run again. Meanwhile `got.ava-part` holds what an unfinished
/// download of another version has: the same names and sizes, and none of it its own.
#[tokio::test]
async fn a_finished_job_whose_folder_is_gone_takes_none_of_another_ones_files() {
    let d = dir("folder-gone");
    let (root, jobs) = (d.join("got"), d.join("jobs"));
    let big = content(2, 1);
    let m = named(&[("a.txt", b"one"), ("big", &big)]);
    for again in [false, true] {
        let mut a = Attempt::new(A, &m, plain(&root), &jobs);
        let had = a.serve(&[b"one", &big]).await;
        a.end().await.unwrap();
        assert_eq!(text(root.join("a.txt")), "one", "again: {again}");
        assert_eq!(had, NOTHING, "again: {again}");
        std::fs::remove_dir_all(&root).unwrap();
        let mut b = Attempt::new(B, &m, plain(&root), &jobs);
        b.small(&[(0, b"two")]).await;
        b.durable(&[0], 0).await;
        b.dropped().await;
    }
}

/// A download has all its files, and its last step fails. The user deletes `got.ava-part`, and another version is
/// downloaded to `got`. When the first one is taken up again, that folder is not its own.
#[tokio::test]
async fn a_job_whose_unfinished_folder_is_gone_does_not_take_another_ones_for_it() {
    let d = dir("part-gone");
    let (root, jobs) = (d.join("got"), d.join("jobs"));
    let m = named(&[("a.txt", b"one")]);
    let full = Watched::new(plain(&root), |s| match s {
        Step::Finish => Err(io::ErrorKind::StorageFull.into()),
        _ => Ok(()),
    });
    let mut a = Attempt::new(A, &m, full, &jobs);
    a.serve(&[b"one"]).await;
    assert!(a.end().await.is_err());
    std::fs::remove_dir_all(d.join("got.ava-part")).unwrap();
    let mut b = Attempt::new(B, &m, plain(&root), &jobs);
    b.serve(&[b"two"]).await;
    b.end().await.unwrap();
    let mut a = Attempt::new(A, &m, plain(&root), &jobs);
    a.serve(&[b"one"]).await;
    let r = a.end().await;
    assert!(r.is_err(), "it ended as done, with the other one's file");
    assert_eq!(text(root.join("a.txt")), "two");
}

/// A node in Rust (`FolderHost`): an upload stops on its way, and the application sends the folder again under a new
/// id. What the first one had goes, or the two would be delivered as one folder; the device was refused for good.
/// What another device has there stays, and the upload is refused.
#[tokio::test]
async fn a_folder_sent_again_under_a_new_id_replaces_only_its_own_unfinished_upload() {
    use crate::host::FolderHost;
    use crate::router::JobHost;
    let d = dir("new-id");
    let (share, jobs) = (d.join("share"), d.join("jobs"));
    std::fs::create_dir(&share).unwrap();
    let host = FolderHost {
        root: share.clone(),
        jobs_dir: jobs.clone(),
    };
    let m = named(&[("a", b"x"), ("b", b"y")]);
    /// Opens the upload `job` of `device`. (Again while the run before it, whose session has ended, lets go of the
    /// place.)
    async fn open(host: &FolderHost, job: [u8; 16], device: u8) -> Result<Attempt, (u16, String)> {
        let t = Instant::now();
        loop {
            let mut a = Attempt::on(job, &host.jobs_dir, |link| {
                let mut open = upload_open(job);
                open.root = "in".into();
                host.accept(link, frame_of(&open, 0), [device; 32]);
                tokio::spawn(std::future::pending())
            });
            let ack: JobOpenAck = a.until().await;
            let why = ack.message.unwrap_or_default();
            match ack.status {
                gen::STATUS_OK => return Ok(a),
                _ if why.contains("is writing") && t.elapsed() < LIMIT => {
                    tokio::time::sleep(Duration::from_millis(5)).await
                }
                status => return Err((status, why)),
            }
        }
    }
    let taken = |r: Result<Attempt, (u16, String)>| r.unwrap_or_else(|why| panic!("{why:?}"));
    let mut a = taken(open(&host, A, 1).await);
    a.list(&m, None).await;
    a.small(&[(0, b"x")]).await;
    a.durable(&[0], 0).await;
    a.hang_up().abort();
    let Err((status, why)) = open(&host, B, 2).await else {
        panic!("it was taken beside another device's files");
    };
    assert_eq!(status, gen::ERR_BUSY, "{why}");
    assert_eq!(names_in(&share.join("in.ava-part")), ["a"]);
    let mut again = taken(open(&host, [3; 16], 1).await);
    again.list(&m, None).await;
    let had = again.serve(&[b"x", b"y"]).await;
    let done: JobDone = again.until().await;
    assert_eq!(done.status, gen::STATUS_OK, "{:?}", done.message);
    assert_eq!(had, NOTHING);
    assert_eq!(names_in(&share), ["in"]);
    assert_eq!(names_in(&share.join("in")), ["a", "b"]);
    assert!(!journal::job_dir(&jobs, &A).exists());
}

/// The record of some old job cannot be read, for whatever reason. It was asked about before every new transfer, and
/// refused them all.
#[cfg(unix)]
#[tokio::test]
async fn an_old_job_that_cannot_be_read_holds_up_no_other() {
    let d = dir("old-job");
    let (root, jobs) = (d.join("got"), d.join("jobs"));
    let old = journal::job_dir(&jobs, &B);
    std::fs::create_dir_all(&old).unwrap();
    unreadable(&old.join("journal"));
    let mut a = Attempt::new(A, &named(&[("a", b"x")]), plain(&root), &jobs);
    a.serve(&[b"x"]).await;
    a.end().await.unwrap();
    assert_eq!(text(root.join("a")), "x");
}

// ---- small files and their log ----

/// A job of one small file `a`, killed when that was in the log and in its place, but not durable there yet. Ten
/// seconds ago.
struct Killed {
    m: Manifest,
    root: PathBuf,
    single: bool,
    job: PathBuf,
    st: State,
}

/// The time of that file at the sender.
fn sent_time() -> std::time::SystemTime {
    std::time::UNIX_EPOCH + Duration::from_secs(1_700_000_000)
}

impl Killed {
    fn new(d: &Path, root: &Path, single: bool, body: &[u8]) -> Self {
        let mut m = named(&[("a", body)]);
        m.entries[0].mtime = 1_700_000_000;
        let job = d.join("job");
        std::fs::create_dir(&job).unwrap();
        let (root, st) = (root.to_path_buf(), State::default());
        let mut k = Self {
            m,
            root,
            single,
            job,
            st,
        };
        let sink = k.sink();
        sink.write_whole(0, body).unwrap();
        let groups = sink.sync_batch(&[0], &[]).unwrap();
        drop(sink);
        for g in &groups {
            k.st.apply(&Record::Batch(JnlBatch {
                files: runs(&g.ids()),
                pack_segment: Some(g.segment),
                pack_offset: Some(g.offset),
                pack_len: Some(g.len),
                ..Default::default()
            }));
            let log = k.job.join(format!("pack.{}", g.segment));
            let log = std::fs::OpenOptions::new().write(true).open(log).unwrap();
            let then = std::time::SystemTime::now() - Duration::from_secs(10);
            log.set_modified(then).unwrap();
        }
        k
    }

    fn sink(&self) -> LocalSink {
        let s = LocalSink::new(self.root.clone(), self.single).with_log(true, quick());
        s.enable_log(&self.job);
        s.prepare(&self.m).unwrap();
        s
    }

    /// What the next run begins with.
    fn recover(&self) -> io::Result<()> {
        let s = self.sink();
        assert_eq!(s.recover_log(&self.st)?, [0; 0]);
        s.sweep_journaled(&s.sweep(true)?);
        s.log_cleanup();
        Ok(())
    }
}

/// What a power cut has damaged is made again from the log, also when the drive's clock is ahead of this one (a
/// network folder has its own). Otherwise it passes for a file that the user has changed since. Such a one stays as
/// it is: in a folder that was there, and also when it is the job's one file.
#[test]
fn a_recovery_repairs_damaged_files_and_leaves_changed_ones() {
    let places = ["a new folder", "a folder that was there", "a single file"];
    for (n, place) in places.into_iter().enumerate() {
        for changed in [false, true] {
            let d = dir(&format!("recovery-{n}-{changed}"));
            let (root, file) = match place {
                "a new folder" if changed => continue, // only the job has files there
                "a new folder" => (d.join("got"), d.join("got.ava-part/a")),
                "a single file" => (d.join("a"), d.join("a")),
                _ => (d.join("got"), d.join("got/a")),
            };
            if place == "a folder that was there" {
                std::fs::create_dir(&root).unwrap();
            }
            let k = Killed::new(&d, &root, place == "a single file", b"sent");
            if changed {
                std::fs::write(&file, b"what the user wrote since").unwrap();
            } else {
                // Its size came through, and its bytes did not.
                std::fs::write(&file, [0; 4]).unwrap();
                if place != "a new folder" {
                    let f = std::fs::OpenOptions::new().write(true).open(&file).unwrap();
                    f.set_modified(sent_time()).unwrap();
                }
            }
            k.recover().unwrap();
            let want = match changed {
                true => "what the user wrote since",
                false => "sent",
            };
            assert_eq!(text(&file), want, "{place}, changed: {changed}");
        }
    }
}

/// The drive gets full in the middle of such a repair. The half of it has today's date: it passed for the user's own
/// at the next start, and the log was given up.
#[test]
fn a_repair_cut_off_by_a_full_drive_is_done_again() {
    let d = dir("half-repaired");
    let (root, file) = (d.join("got"), d.join("got/a"));
    std::fs::create_dir(&root).unwrap();
    let body = [7; 4000];
    let k = Killed::new(&d, &root, false, &body);
    let f = std::fs::File::create(&file).unwrap(); // the power cut: nothing of it came through
    f.set_modified(sent_time()).unwrap();
    FAULTS.lock().unwrap().push((file.clone(), Fault::Full));
    let e = k.recover().unwrap_err();
    assert_eq!(e.kind(), io::ErrorKind::StorageFull, "{e}");
    k.recover().unwrap();
    assert!(read(&file) == body);
}

/// The drive gets full while a newer version of a small file comes. The old one was cut before the new one was
/// written. Now it stays, and the error names the file and the reason (it was called an error of the source).
#[tokio::test]
async fn a_full_drive_leaves_the_old_file_and_says_so() {
    let d = dir("full");
    let (root, file) = (d.join("got"), d.join("got/save.dat"));
    std::fs::create_dir(&root).unwrap();
    std::fs::write(&file, b"what the user has").unwrap();
    FAULTS.lock().unwrap().push((file.clone(), Fault::Full));
    let m = named(&[("save.dat", &[9; 4000])]);
    let mut a = Attempt::new(A, &m, logging(&root), &d.join("jobs"));
    a.small(&[(0, &[9; 4000])]).await;
    assert_eq!(a.until::<JobDone>().await.status, gen::ERR_NO_SPACE);
    let e = a.end().await.unwrap_err();
    let said = e.to_string();
    assert!(
        said.contains("save.dat") && !said.contains("source"),
        "{said}"
    );
    assert!(matches!(e, SendError::Source(e) if e.kind() == io::ErrorKind::StorageFull));
    assert_eq!(text(&file), "what the user has");
    assert_eq!(names_in(&root), ["save.dat"]);
}

/// A drive fails to write a file, and says so at the fsync. Tried again, the fsync goes well, and the file's only
/// good copy, the log's, went. Now the file is made again from it first (SPEC.md §15.7).
#[cfg(unix)]
#[tokio::test]
async fn a_file_that_the_drive_failed_to_write_is_made_again() {
    let d = dir("lost-write");
    let root = d.join("got");
    let file = (d.join("got.ava-part/a"), Fault::LostWrite);
    FAULTS.lock().unwrap().push(file.clone());
    let body = [7; 4000];
    let m = named(&[("a", &body)]);
    let mut a = Attempt::new(A, &m, logging(&root), &d.join("jobs"));
    a.serve(&[&body]).await;
    a.end().await.unwrap();
    assert!(!FAULTS.lock().unwrap().contains(&file), "nothing failed");
    assert!(read(root.join("a")) == body);
}

/// Another program has a file open for a moment when it is to be made durable (on Windows a virus scanner is enough).
/// That ended the job; it is tried again a little later (SPEC.md §15.7).
#[tokio::test]
async fn one_moment_in_which_a_file_cannot_be_synced_does_not_end_the_job() {
    let d = dir("busy-once");
    let failed = AtomicBool::new(false);
    let sink = Watched::new(logging(&d.join("got")), move |s| match s {
        Step::Sweep if !failed.swap(true, Ordering::SeqCst) => {
            Err(io::ErrorKind::ResourceBusy.into())
        }
        _ => Ok(()),
    });
    let mut a = Attempt::new(A, &named(&[("a", b"x")]), sink, &d.join("jobs"));
    a.serve(&[b"x"]).await;
    a.end().await.unwrap();
}

/// Small files come faster than the drive takes them in their places. The log, which has them until then, grew
/// without end (on the application's drive, which that can fill). Now the sender gets no more room until the log is
/// below its limit.
#[tokio::test]
async fn small_files_wait_at_the_sender_while_the_log_is_full() {
    const KIB: u64 = 1 << 10;
    let d = dir("full-log");
    let n = 256u32;
    let files = (0..n).map(|i| entry(gen::ENTRY_FILE, KIB, &format!("f{i:03}")));
    let m = Manifest {
        entries: files.collect(),
    };
    let log = PackOpts {
        segment: 16 * KIB,
        max_unswept: 64 * KIB,
        age: Duration::from_secs(3600),
    };
    let sink = LocalSink::new(d.join("got"), false).with_log(true, log);
    let (door, mut o) = (Door::default(), staged_opts(&d.join("jobs")));
    o.credit = 64 * KIB;
    let mut room = o.credit;
    let mut a = Attempt::with(A, &m, Arc::new(door.before(Step::Sweep, sink)), o);
    let body = [7; KIB as usize];
    let eight = |i: u32| bundle(A, &[0, 1, 2, 3, 4, 5, 6, 7].map(|k| (i + k, &body[..])));
    let mut frames: VecDeque<_> = (0..n).step_by(8).map(eight).collect();
    // The drive is stuck. Sooner or later there is no more room.
    let patience = Duration::from_millis(500);
    loop {
        let all = a.send(&mut frames, &mut room, patience).await;
        if all || door.0.entered.load(Ordering::SeqCst) > 0 {
            break;
        }
    }
    let logs = names_in(&a.dir)
        .into_iter()
        .filter(|n| n.starts_with("pack."));
    let size: u64 = logs.map(|n| a.dir.join(n).metadata().unwrap().len()).sum();
    // (What was on its way then comes on top.)
    assert!(
        size <= (64 + 64 + 16) * KIB,
        "the log has {} KiB",
        size / KIB
    );
    door.0.open();
    assert!(a.send(&mut frames, &mut room, LIMIT).await, "no more room");
    a.end().await.unwrap();
    assert_eq!(names_in(&d.join("got")).len(), n as usize);
}

/// The last files are made durable: 256 MiB of small ones may be left, minutes of work for a hard disk. A stop is
/// heard meanwhile.
#[tokio::test]
async fn a_stop_is_heard_while_the_last_files_are_made_durable() {
    let d = dir("stop-at-the-end");
    let (door, o) = (Door::default(), staged_opts(&d.join("jobs")));
    let cancel = o.cancel.clone();
    let sink = Arc::new(door.before(Step::Sweep, logging(&d.join("got"))));
    let mut a = Attempt::with(A, &named(&[("a", b"x")]), sink, o);
    a.serve(&[b"x"]).await;
    door.0.entered(1).await;
    cancel.store(true, Ordering::Relaxed);
    let r = a.end().await;
    assert!(matches!(r, Err(SendError::Cancelled)), "{r:?}");
}

/// Without the log a small file is synced where it is. Beside it may be a part file of its name, from a time when the
/// file was a large one: that was synced instead, and the small one called durable.
#[test]
fn a_small_file_is_synced_itself_and_not_an_old_part_file_of_its_name() {
    let d = dir("old-part");
    let root = d.join("got");
    std::fs::create_dir(&root).unwrap();
    std::fs::write(root.join("a.ava-part"), [1; 5000]).unwrap();
    let sink = plain(&root);
    sink.prepare(&named(&[("a", b"small now")])).unwrap();
    sink.write_whole(0, b"small now").unwrap();
    assert_eq!(sink.reopen(0).unwrap().1, root.join("a"));
}

// ---- lists that change, folders that appear, drives that go away ----

/// The source's list changes while a job is unfinished, and the file it was at is not in the new one. What there is
/// of it goes, whether the job goes into a folder that was there, or had a folder of its own beside one that somebody
/// has made since. It stayed for good: nothing named it any more.
#[tokio::test]
async fn what_an_old_list_left_unfinished_goes() {
    for was_there in [true, false] {
        let d = dir(&format!("old-list-{was_there}"));
        let (root, jobs) = (d.join("got"), d.join("jobs"));
        if was_there {
            std::fs::create_dir(&root).unwrap();
        }
        let old = content(3, 1);
        let m = named(&[("old.pkg", &old)]);
        partly(A, &m, plain(&root), &jobs, &old, 2).await;
        if !was_there {
            std::fs::create_dir(&root).unwrap();
        }
        let m = named(&[("new.pkg", b"new")]);
        let mut a = Attempt::new(A, &m, plain(&root), &jobs);
        a.serve(&[b"new"]).await;
        a.end().await.unwrap();
        assert_eq!(names_in(&root), ["new.pkg"], "was there: {was_there}");
        assert_eq!(names_in(&d), ["got", "jobs"], "was there: {was_there}");
    }
}

/// A new folder is complete, but somebody has made one of its name meanwhile, and the job is refused. Then the
/// source's list changes. The new one goes into the folder that is there; it was received whole and refused again.
#[tokio::test]
async fn a_new_list_after_a_refused_end_goes_into_the_folder_that_is_there() {
    let d = dir("refused-end");
    let (root, jobs) = (d.join("got"), d.join("jobs"));
    let m = named(&[("b", b"b"), ("c", b"c")]);
    let mut a = Attempt::new(A, &m, plain(&root), &jobs);
    a.small(&[(0, b"b")]).await;
    a.durable(&[0], 0).await;
    std::fs::create_dir(&root).unwrap();
    std::fs::write(root.join("mine"), b"mine").unwrap();
    a.small(&[(1, b"c")]).await;
    let r = a.end().await;
    assert!(
        matches!(&r, Err(SendError::Refused { status, .. }) if *status == gen::ERR_EXISTS),
        "{r:?}"
    );
    let m = named(&[("a", b"a"), ("b", b"b")]);
    let mut a = Attempt::new(A, &m, plain(&root), &jobs);
    a.serve(&[b"a", b"b"]).await;
    a.end().await.unwrap();
    assert_eq!(names_in(&root), ["a", "b", "mine"]);
    assert_eq!(names_in(&d), ["got", "jobs"]);
}

/// An attempt is dropped while the finished folder is renamed: it is in its place, and the record does not say so.
/// Then the source's list changes. With the sink of before (it had decided for a new folder) everything came again
/// and was refused, every time.
#[tokio::test]
async fn a_new_list_after_an_end_that_was_not_recorded_is_taken_up_in_place() {
    let d = dir("unrecorded-end");
    let (root, jobs, door) = (d.join("got"), d.join("jobs"), Door::default());
    let sink: Arc<dyn Sink> = Arc::new(door.before(Step::Finish, plain(&root)));
    let m = named(&[("b", b"b")]);
    let mut a = Attempt::with(A, &m, sink.clone(), staged_opts(&jobs));
    a.serve(&[b"b"]).await;
    door.0.entered(1).await;
    let dir = a.dir.clone();
    a.task.abort();
    door.0.open();
    idle(&dir).await;
    assert_eq!(
        (names_in(&root), journaled(&dir).finished),
        (vec!["b".into()], None)
    );
    let m = named(&[("a", b"a"), ("b", b"b")]);
    let mut a = Attempt::with(A, &m, sink, staged_opts(&jobs));
    a.serve(&[b"a", b"b"]).await;
    a.end().await.unwrap();
    assert_eq!(names_in(&root), ["a", "b"]);
}

/// The folder that files go into is moved away, or its drive is unmounted, while the job runs. The next file made a
/// new folder in its place, and the job was done, without all that came before.
#[cfg(unix)] // Windows keeps a folder in its place while files in it are open
#[tokio::test]
async fn a_folder_that_goes_away_during_the_job_is_not_made_anew() {
    let d = dir("folder-moved");
    let root = d.join("got");
    std::fs::create_dir(&root).unwrap();
    let m = named(&[("a", b"a"), ("b", b"b")]);
    let mut a = Attempt::new(A, &m, plain(&root), &d.join("jobs"));
    a.small(&[(0, b"a")]).await;
    a.durable(&[0], 0).await;
    std::fs::rename(&root, d.join("elsewhere")).unwrap();
    a.small(&[(1, b"b")]).await;
    assert!(a.end().await.is_err());
    assert!(!root.exists());
}

/// A drive is not connected when the application takes its jobs up again, and the folder it was mounted on is there,
/// empty: everything was "deleted", the job began anew in that folder, and had forgotten all when the drive was back.
#[cfg(unix)]
#[tokio::test]
async fn a_job_waits_for_the_drive_that_its_files_are_on() {
    let d = dir("drive-away");
    let usb = std::fs::canonicalize(&*d).unwrap().join("usb");
    let (root, jobs) = (usb.join("got"), d.join("jobs"));
    std::fs::create_dir_all(&root).unwrap();
    crate::drive::TEST_MOUNTS.lock().unwrap().push(usb.clone());
    let m = named(&[("a", b"a"), ("b", b"b")]);
    let mut a = Attempt::new(A, &m, plain(&root), &jobs);
    a.small(&[(0, b"a")]).await;
    a.durable(&[0], 0).await;
    a.dropped().await;
    std::fs::rename(&usb, d.join("unplugged")).unwrap();
    std::fs::create_dir(&usb).unwrap();
    let mut a = Attempt::new(A, &m, plain(&root), &jobs);
    let told: JobDone = a.until().await;
    assert!(a.end().await.is_err());
    assert_eq!(told.status, gen::ERR_IO, "{:?}", told.message);
    assert_eq!(names_in(&usb), [""; 0]);
    std::fs::remove_dir(&usb).unwrap();
    std::fs::rename(d.join("unplugged"), &usb).unwrap();
    let mut a = Attempt::new(A, &m, plain(&root), &jobs);
    assert_eq!(Had::of(&a.until().await).files, [0]);
}

/// The same for a single file, and nothing can be made where the drive was. Nobody looked for its folder before the
/// unfinished file was checked: that was "gone", and the job forgot what it had.
#[tokio::test]
async fn a_single_file_waits_for_its_drive_too() {
    let d = dir("single-away");
    let (usb, jobs) = (d.join("usb"), d.join("jobs"));
    std::fs::create_dir(&usb).unwrap();
    let data = content(3, 1);
    let m = named(&[("game.pkg", &data)]);
    let attempt = || {
        let sink = LocalSink::new(usb.join("game.pkg"), true);
        let o = RecvOptions {
            flags: gen::JF_SINGLE_FILE,
            ..staged_opts(&jobs)
        };
        Attempt::with(A, &m, Arc::new(sink), o)
    };
    let mut a = attempt();
    a.block(0, &data, 0).await;
    a.block(0, &data, 1).await;
    a.durable(&[], 2 * GROUP).await;
    a.dropped().await;
    std::fs::rename(&usb, d.join("unplugged")).unwrap();
    std::fs::write(&usb, b"no folder").unwrap();
    let mut a = attempt();
    assert_ne!(a.until::<JobDone>().await.status, gen::STATUS_OK);
    assert!(a.end().await.is_err());
    std::fs::remove_file(&usb).unwrap();
    std::fs::rename(d.join("unplugged"), &usb).unwrap();
    assert_eq!(Had::of(&attempt().until().await).mib, 2);
}

/// A named pipe has the name of a small file. Opened for writing it waits for a reader: the job hung for good, and
/// every later attempt behind it, a stop or not.
#[cfg(unix)]
#[tokio::test]
async fn a_pipe_in_the_place_of_a_file_ends_the_job() {
    use std::os::unix::{ffi::OsStrExt, fs::OpenOptionsExt};
    /// Lets a thread go that waits for a reader of this pipe.
    struct Reader(PathBuf);
    impl Drop for Reader {
        fn drop(&mut self) {
            let mut o = std::fs::OpenOptions::new();
            let _ = o.read(true).custom_flags(libc::O_NONBLOCK).open(&self.0);
        }
    }
    let d = dir("pipe");
    let root = d.join("got");
    std::fs::create_dir(&root).unwrap();
    let pipe = Reader(root.join("a"));
    let name = std::ffi::CString::new(pipe.0.as_os_str().as_bytes()).unwrap();
    // SAFETY: a path that ends with a 0.
    assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o644) }, 0);
    let mut a = Attempt::new(A, &named(&[("a", b"x")]), plain(&root), &d.join("jobs"));
    a.serve(&[b"x"]).await;
    let r = a.end().await;
    assert!(
        matches!(&r, Err(SendError::Refused { status, .. }) if *status == gen::ERR_PATH),
        "{r:?}"
    );
}

/// The job's folder cannot be made on this side: the sender is told, and does not wait ten minutes for a word.
#[tokio::test]
async fn the_sender_hears_that_the_jobs_folder_cannot_be_made() {
    let d = dir("no-jobs-folder");
    std::fs::write(d.join("jobs"), b"a file").unwrap();
    let m = named(&[("a", b"x")]);
    let mut a = Attempt::new(A, &m, plain(&d.join("got")), &d.join("jobs"));
    assert_eq!(a.until::<JobDone>().await.status, gen::ERR_IO);
    assert!(a.end().await.is_err());
}

/// A folder is away for a moment while its files are looked at, one by one: on a USB drive with a loose cable, or on the
/// network. They are "not found" then, as if somebody had deleted them, and were left out of the list without a word.
#[cfg(unix)] // Windows keeps a folder in its place while it is read
#[test]
fn a_folder_that_is_away_for_a_moment_is_not_listed_short() {
    use crate::source::{LocalSource, Source, MEANWHILE};
    let d = dir("loose-cable");
    let usb = d.join("usb");
    std::fs::create_dir(&usb).unwrap();
    for i in 0..20 {
        std::fs::write(usb.join(format!("f{i}")), b"x").unwrap();
    }
    let listed = |meanwhile: Box<dyn FnMut(usize) + Send>| {
        MEANWHILE.lock().unwrap().push((usb.clone(), meanwhile));
        let r = LocalSource::new(usb.clone()).list("");
        MEANWHILE.lock().unwrap().retain(|(at, _)| *at != usb);
        r
    };
    let (here, away) = (usb.clone(), d.join("away"));
    let back = listed(Box::new(move |n| match n {
        5 => drop(std::fs::rename(&here, &away)),
        10 => drop(std::fs::rename(&away, &here)),
        _ => {}
    }));
    assert!(back.is_err(), "{} of 20", back.unwrap().len());
    // A file that somebody does delete meanwhile is no reason for an error.
    let one = usb.join("f5");
    let deleted = listed(Box::new(move |_| drop(std::fs::remove_file(&one))));
    assert_eq!(deleted.unwrap().len(), 19);
    // The drive does not come back, and leaves the folder it was mounted on.
    let (here, away) = (usb.clone(), d.join("away"));
    let gone = listed(Box::new(move |n| {
        if n == 5 {
            let _ = std::fs::rename(&here, &away);
            let _ = std::fs::create_dir(&here);
        }
    }));
    assert!(gone.is_err(), "{} of 19", gone.unwrap().len());
}

// ---- names and dates ----

/// Names that some drive takes for one, though they differ in more than upper and lower case: APFS, HFS+, Android's
/// shared storage, Windows. Of two such files one was written over the other, and both were reported. The drive is
/// asked about them, in a folder of its own that goes away again, and that is never in a new folder (it would be
/// delivered with it).
#[test]
fn names_that_a_drive_can_take_for_one_are_found() {
    for (a, b) in [
        ("Pok\u{e9}mon", "Poke\u{301}mon"),
        ("\u{3b1}\u{3c2}", "\u{3b1}\u{3c3}"),
        ("\u{ac00}.png", "\u{1100}\u{1161}.png"),
        ("a\u{308}\u{301}x", "\u{1df}x"),
        ("\u{d55c}", "\u{1112}\u{1161}\u{11ab}"),
        ("\u{304c}\u{3071}", "\u{304b}\u{3099}\u{306f}\u{309a}"),
        ("\u{30f4}\u{30f7}", "\u{30a6}\u{3099}\u{30ef}\u{3099}"),
    ] {
        assert_eq!(skeleton(a, true), skeleton(b, true), "{a} {b}");
    }
    assert_eq!(skeleton("\u{fa1b}", true), skeleton("\u{798f}", false));
    // Nothing to ask about these.
    for (a, b) in [
        ("caf\u{e9}", "care\u{301}"),
        ("\u{65e5}\u{672c}.png", "\u{6771}\u{4eac}.png"),
        ("\u{ac00}", "\u{ac01}"),
        ("\u{304b}", "\u{3055}"),
        ("\u{304b}", "\u{30ab}"),
    ] {
        assert_ne!(skeleton(a, true), skeleton(b, true), "{a} {b}");
    }
    let d = dir("alike");
    let m = named(&[
        ("x/Pok\u{e9}mon", b"1"),
        ("x/Poke\u{301}mon", b"2"),
        ("plain", b"3"),
    ]);
    let probe = plain(&d.join("got")).probe();
    assert_eq!(probe.parent(), Some(&*d.0));
    let alike = alike_on_drive(&probe, &m).unwrap();
    assert!(
        cfg!(target_vendor = "apple") == alike.is_some(),
        "{alike:?}"
    );
    assert_eq!(names_in(&d), [""; 0]);
}

/// A folder of many names in another script. Each was compared with all others, 19 s for 40,000 of them, at every attempt.
/// These take a fiftieth of a second.
#[test]
fn many_names_in_another_script_cost_no_time() {
    let name = |i: u32| entry(gen::ENTRY_FILE, 1, &format!("Фото {i:06}.jpg"));
    let m = Manifest {
        entries: (0..8000).map(name).collect(),
    };
    let (d, t) = (dir("many-names"), Instant::now());
    assert!(alike_on_drive(&d.join("probe"), &m).unwrap().is_none());
    assert!(t.elapsed() < LIMIT / 6, "{:?}", t.elapsed());
}

/// On Windows these are devices in every folder, whatever follows the dot.
#[test]
fn names_of_windows_devices() {
    for n in [
        "NUL",
        "nul.txt",
        "Com1",
        "lpt9.tar.gz",
        "aux",
        "CONIN$",
        "com\u{b9}",
        "PRN .",
    ] {
        assert!(names_a_device(n), "{n}");
    }
    for n in [
        "null",
        "com",
        "com10",
        "comet.bin",
        "a.nul",
        "lpt",
        "console",
    ] {
        assert!(!names_a_device(n), "{n}");
    }
}

/// A received file has the time it has at the sender (SPEC.md §15.2). One from before 1970, as a tool or a console
/// without a clock makes them, ended the receiver's thread, and a folder with such a file could never be downloaded.
#[tokio::test]
async fn a_received_file_has_its_time_whatever_it_is() {
    let d = dir("times");
    let big = content(2, 1);
    let small: [(&str, i64); 5] = [
        ("new", 1_000_000_000),
        ("old", -3600),
        ("no time", 0),
        ("absurd", i64::MIN),
        ("far", i64::MAX),
    ];
    let mut m = named(&[("big", &big)]);
    m.entries[0].mtime = 1_000_000_000;
    for (name, time) in small {
        let mut e = entry(gen::ENTRY_FILE, 1, name);
        e.mtime = time as u64; // as the C node sends it
        m.entries.push(e);
    }
    let mut a = Attempt::new(A, &m, plain(&d.join("got")), &d.join("jobs"));
    a.serve(&[&big, b"1", b"2", b"3", b"4", b"5"]).await;
    a.end().await.unwrap();
    let time = |name: &str| {
        let md = std::fs::metadata(d.join("got").join(name)).unwrap();
        let epoch = std::time::UNIX_EPOCH;
        let t = md.modified().unwrap();
        t.duration_since(epoch)
            .map_or_else(|e| -(e.duration().as_secs() as i64), |d| d.as_secs() as i64)
    };
    assert_eq!(
        ["big", "new", "old"].map(time),
        [1_000_000_000, 1_000_000_000, -3600]
    );
}

// ---- what comes over the connections ----

/// A download is stopped and begun again at once, on the same session. By then the folder has a new file, and every
/// file behind it another number. What was still on its way for the first run was taken for the second one's: files
/// with the contents of others.
#[tokio::test]
async fn frames_of_an_earlier_run_are_not_taken_for_this_ones() {
    let d = dir("earlier-run");
    let (sink, o) = (
        Arc::new(plain(&d.join("got"))),
        staged_opts(&d.join("jobs")),
    );
    let mut a = Attempt::on(A, &d.join("jobs"), |mut link| {
        tokio::spawn(async move { download_job(&mut link, "/shots", 0, sink, o).await })
    });
    let open: JobOpen = a.until().await;
    let ack = JobOpenAck {
        job_id: A,
        status: gen::STATUS_OK,
        credit: 0,
        staged: 0,
        workers: 0,
        message: None,
        run: open.run,
    };
    a.router.route_control(frame_of(&ack, 0)).await;
    // The frames are numbered over all runs, and the numbers begin anew after the last: this run's first is number 2.
    a.list(&named(&[("a", b"new"), ("b", b"old")]), Some(2))
        .await;
    for (number, files) in [
        (u32::MAX, &[(0, &b"old"[..])][..]),
        (1, &[(0, b"odd")]),
        (2, &[(0, b"new"), (1, b"old")]),
    ] {
        let mut f = bundle(A, files);
        f.channel = number;
        a.router.route_lane(1, f).await;
    }
    assert_eq!(a.until::<Received>().await.seq, 2);
    a.end().await.unwrap();
    assert_eq!(text(d.join("got/a")), "new");
    assert_eq!(text(d.join("got/b")), "old");
}

/// One connection of an ordered job (into an archive) dies without a word. What comes over the others waits in memory
/// for the frame that was lost: past a limit the job was ended. Now the sender gets no room for so much. And once the
/// connection is known to be dead, there is room for what has to be sent again. (That came 20 s later, when the
/// sender wrote off what was lost.)
#[tokio::test]
async fn an_ordered_job_survives_a_connection_that_goes_silent() {
    let d = dir("silent-lane");
    let data = content(24, 1);
    let o = RecvOptions {
        credit: 5 * GROUP,
        flags: gen::JF_ORDERED,
        ordered: true,
        ..staged_opts(&d.join("jobs"))
    };
    let mut room = o.credit;
    let sink = Arc::new(plain(&d.join("got")));
    let mut a = Attempt::with(A, &named(&[("big", &data)]), sink, o);
    let (lane, _far, _keep) = piped();
    let lane = a.router.lane_up(2, lane);
    let blocks = data.chunks(GROUP as usize).enumerate();
    let mut frames: VecDeque<_> = blocks
        .map(|(g, block)| {
            let c = Chunk {
                job_id: A,
                file_id: 0,
                offset: g as u64 * GROUP,
                data: block.to_vec(),
                cvs: None,
            };
            frame_of(&c, 0)
        })
        .collect();
    // The first one goes out on lane 2 and is lost. The others go on as long as there is room.
    let lost = frames.pop_front().unwrap();
    room -= lost.body.len() as u64;
    let patience = Duration::from_millis(500);
    assert!(!a.send(&mut frames, &mut room, patience).await);
    a.all_received().await;
    a.router.lane_down(2, lane);
    frames.push_front(lost);
    assert!(a.send(&mut frames, &mut room, LIMIT).await, "no more room");
    a.root(0, hash(&data)).await;
    a.end().await.unwrap();
    assert!(read(d.join("got/big")) == data);
}

/// Two jobs on one session, and the sender of one is stuck (the drive it reads from hangs). That one is ended after
/// its time. Every byte of the other one counted as its progress, so it was open as long as that went on.
#[tokio::test]
async fn a_stuck_job_is_ended_while_another_one_goes_on() {
    let d = dir("stuck");
    let o = RecvOptions {
        progress_deadline: Some(Duration::from_millis(300)),
        ..staged_opts(&d.join("jobs"))
    };
    let a = Attempt::with(A, &small_manifest(&[1]), Arc::new(plain(&d.join("got"))), o);
    // A real lane, and the other job's frames on it.
    let (near, far) = duplex(1 << 20);
    let (near, far) = (split(near), split(far));
    let (tx, mut rx) = mpsc::channel(8);
    let (reader, writer) = (FrameReader::new(near.0), FrameWriter::new(near.1));
    let (_lane, outbox) = crate::link::drive(reader, writer, quiet(), tx);
    let (router, gen) = (a.router.clone(), a.router.lane_up(1, outbox));
    let mut other = router.register(B);
    let others = tokio::spawn(async move {
        let mut w = FrameWriter::new(far.1);
        let c = Chunk {
            job_id: B,
            file_id: 0,
            offset: 0,
            data: vec![1; 1000],
            cvs: None,
        };
        for seq in 0..u32::MAX {
            w.send_msg(seq, &c).await.unwrap();
            router.route_lane_gen(1, gen, rx.recv().await.unwrap());
            other.recv().await;
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    let r = a.end().await;
    others.abort();
    assert!(
        matches!(&r, Err(SendError::Disconnected(why)) if why.contains("stalled")),
        "{r:?}"
    );
}

/// A list whose pages have no entries never ends, and each page gave the sender more time.
#[tokio::test]
async fn a_list_of_empty_pages_is_refused() {
    let d = dir("empty-pages");
    let o = staged_opts(&d.join("jobs"));
    let a = Attempt::on(A, &d.join("jobs"), |mut link| {
        tokio::spawn(
            async move { receive_job(&mut link, upload_open(A), Arc::new(NoopSink), o).await },
        )
    });
    for _ in 0..2 {
        let page = ManifestPage {
            job_id: A,
            entries: vec![],
        };
        a.router.route_control(frame_of(&page, 0)).await;
    }
    let r = a.end().await;
    assert!(matches!(r, Err(SendError::Protocol(_))), "{r:?}");
}

/// The sender says that a file has 1 TiB, and sends one byte of it. That alone made room for the hashes of all of it,
/// 32 MiB; a hundred such files, and the program was out of memory.
#[test]
fn one_byte_of_a_huge_file_costs_little_memory() {
    let d = dir("huge");
    let groups = (1 << 20) + 1;
    let mut ob = Outboard::open(&d.join("0.ob"), groups).unwrap();
    assert_eq!(ob.in_memory(), 0);
    ob.put(groups - 1, &[7; 32]).unwrap();
    ob.sync().unwrap();
    let again = Outboard::open(&d.join("0.ob"), groups).unwrap();
    assert_eq!((again.get(groups - 1), again.get(0)), (Some([7; 32]), None));
    assert!(ob.in_memory() <= 1024 && again.in_memory() <= 1024);
}

/// Files of a few MiB each, many of them on the way at once. Each had its file of hashes open until it was finished;
/// a program started from the macOS Finder may have 256 open files.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn files_on_the_way_keep_no_descriptor_for_their_hashes() {
    let d = dir("descriptors");
    let m = large_manifest(40, GROUP + 1);
    let mut a = Attempt::new(A, &m, plain(&d.join("got")), &d.join("jobs"));
    for file_id in 0..40 {
        let last = Chunk {
            job_id: A,
            file_id,
            offset: GROUP,
            data: vec![5],
            cvs: None,
        };
        a.router.route_lane(1, frame_of(&last, 0)).await;
    }
    a.durable(&[], 40).await; // one byte of each
    let job = std::fs::canonicalize(&a.dir).unwrap();
    assert!(names_in(&job).len() > 40);
    let open = std::fs::read_dir("/proc/self/fd").unwrap();
    let open = open.filter_map(|fd| std::fs::read_link(fd.ok()?.path()).ok());
    let here: Vec<_> = open.filter(|p| p.starts_with(&job)).collect();
    assert!(here.len() < 10, "{here:?}");
}

/// The record of a job of very many files stays long however often it is written anew. It was written anew with every
/// batch. Now that waits until it has doubled, and what a finished file no longer needs is not in it.
#[test]
fn a_record_that_stays_long_is_not_written_anew_all_the_time() {
    let d = dir("long-record");
    let open = JnlOpen {
        job_id: A,
        manifest_hash: [1; 32],
        kind: gen::JOB_DOWNLOAD,
        flags: 0,
        staged: 1,
        root: "x".into(),
        owner: None,
    };
    let mut st = State::default();
    st.apply(&Record::Batch(JnlBatch {
        roots: vec![RootItem {
            file_id: 1,
            root: [1; 32],
        }],
        ..Default::default()
    }));
    let every_second = (0..120_000).map(|i| gen::FileRun {
        first: 2 * i + 1,
        count: 1,
    });
    st.apply(&Record::Batch(JnlBatch {
        files: every_second.collect(),
        ..Default::default()
    }));
    assert!(st.roots.is_empty());
    let mut j = Journal::create(&d, &open).unwrap();
    j.compact(&open, &st).unwrap();
    let short = j.len();
    assert!(short > journal::COMPACT_AT && !j.is_long(), "{short}");
    while j.len() <= 2 * short {
        j.append(&Record::Snapshot(st.snapshot())).unwrap();
    }
    assert!(j.is_long());
}

// ---- how a job ends ----

/// Everything has arrived, and the console is switched off while the last files are made durable, or while the folder
/// is put in its place. That needs no console: the download ended with "connection lost", and its files stayed in the
/// unfinished folder.
#[tokio::test]
async fn a_download_that_has_everything_ends_well_without_the_sender() {
    for step in [Step::Sweep, Step::Finish] {
        let d = dir(&format!("sender-gone-{step:?}"));
        let door = Door::default();
        let sink = door.before(step, logging(&d.join("got")));
        let mut a = Attempt::new(A, &named(&[("a", b"x")]), sink, &d.join("jobs"));
        a.serve(&[b"x"]).await;
        door.0.entered(1).await;
        let dir = a.dir.clone();
        let task = a.hang_up();
        later(STATUS_EVERY).await; // the sender was to hear that the receiver is there
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        door.0.open();
        let r = ended(task).await;
        assert!(r.is_ok(), "{step:?}: {:?}", r.err());
        assert_eq!(text(d.join("got/a")), "x");
        assert_eq!(journaled(&dir).finished, Some(gen::STATUS_OK), "{step:?}");
    }
}

/// A file does not match its hash and comes again. What it had counted twice: a progress of more than 100 %.
#[tokio::test]
async fn a_file_that_starts_over_is_counted_once() {
    let d = dir("counted-once");
    let data = content(2, 1);
    let o = staged_opts(&d.join("jobs"));
    let progress = o.progress.clone();
    let sink = Arc::new(plain(&d.join("got")));
    let mut a = Attempt::with(A, &named(&[("big", &data)]), sink, o);
    a.block(0, &data, 0).await;
    a.block(0, &data, 1).await;
    a.root(0, [9; 32]).await;
    a.until::<gen::FileRetry>().await;
    assert_eq!(progress.bytes_durable.load(Ordering::Relaxed), 0);
    a.large(0, &data).await;
    a.end().await.unwrap();
    assert_eq!(progress.bytes_durable.load(Ordering::Relaxed), 2 * GROUP);
}
