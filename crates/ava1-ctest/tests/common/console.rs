//! A console to try things on (the C node in a folder of its own, with two devices paired) and what its users do: uploads
//! that stop on their way, copies, discards, an application that starts the node anew, a week that passes.
#![allow(dead_code)]
use std::ffi::{c_char, c_int, CString};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use ava1::conn::Frame;
use ava1::gen::{
    self, Bundle, BundleRecord, Chunk, JobCancel, JobCopy, JobOpen, JobOpenAck, JobRef,
    ManifestEnd, ParkedJob, Status,
};
use ava1::keys::Identity;
use ava1::manifest::{self, Entry, Manifest};
use ava1::peers::PeerStore;
use ava1::router::{Inbound, JobLink, LaneTx};
use ava1::send::{send_job, Progress, SendError, SendOptions};
use ava1::session::{connect, Session, Timing};
use ava1::source::{FileStamp, LocalSource, ReadAt, Source, SourceMeta};
use ava1::wire::{FrameMessage, Message};
use ava1_chaos::{ChaosConfig, ChaosProxy};
use ava1_ctest::{c_b3_group_cv, c_b3_hash, c_b3_root, CApplyJob, CServer, LogOpts, TempDir};

use crate::common::{dir, paired_client, SECRET};

pub const MIB: usize = 1 << 20;
/// The size of a large file of which an upload that stops on its way ([`HALF`]) has all but the last MiB.
pub const LARGE: usize = 5 * MIB;
/// What a limit of time is when it only has to end a test that hangs: a busy computer under a sanitizer needs its time.
pub const LONG: Duration = Duration::from_secs(60);

extern "C" {
    fn ava1_job_retiring(id: *const u8) -> c_int;
    fn ava1_data_boot_recovered() -> c_int;
    fn ava1_test_jobs_gc(jobs: *const c_char, age_s: i64, max_age_s: i64) -> c_int;
    fn ava1_test_chunk_delay(ms: u32);
    fn ava1_test_set_same_device(v: c_int);
    fn ava1_test_apply_statuses() -> u64;
    fn ava1_test_apply_bytes_received() -> u64;
    fn ava1_test_data_knob(name: *const c_char, v: u32) -> c_int;
    static mut ava1_recv_test_mount: [u8; 1025];
}

pub fn cstr(p: &Path) -> CString {
    CString::new(p.to_str().unwrap()).unwrap()
}

/// Each block of a large file is written this much slower, until it is dropped: a slow drive.
pub struct SlowWrites(());
impl SlowWrites {
    pub fn by(ms: u32) -> SlowWrites {
        unsafe { ava1_test_chunk_delay(ms) };
        SlowWrites(())
    }
}
impl Drop for SlowWrites {
    fn drop(&mut self) {
        unsafe { ava1_test_chunk_delay(0) };
    }
}

/// The last step of an upload to a new folder, the folder's rename, fails, until it is dropped.
pub struct NoRename(());
impl NoRename {
    pub fn on() -> NoRename {
        unsafe { ava1_test_set_same_device(-1) };
        NoRename(())
    }
}
impl Drop for NoRename {
    fn drop(&mut self) {
        unsafe { ava1_test_set_same_device(1) };
    }
}

/// A USB drive: the console takes this folder for its mount point, and the drive is connected while something is in the folder.
pub struct Usb {
    at: PathBuf,
    away: PathBuf,
}
impl Usb {
    pub fn at(p: &Path) -> Usb {
        std::fs::create_dir_all(p).unwrap();
        std::fs::write(p.join("label.txt"), b"a drive").unwrap();
        let usb = Usb {
            at: p.into(),
            away: p.with_extension("unplugged"),
        };
        usb.known(true);
        usb
    }
    fn known(&self, yes: bool) {
        let name = if yes { cstr(&self.at) } else { c"".into() };
        let b = name.as_bytes_with_nul();
        unsafe {
            let m = std::ptr::addr_of_mut!(ava1_recv_test_mount) as *mut u8;
            std::ptr::copy_nonoverlapping(b.as_ptr(), m, b.len());
        }
    }
    /// What is left is the empty mount point.
    pub fn unplug(&self) {
        std::fs::rename(&self.at, &self.away).unwrap();
        std::fs::create_dir(&self.at).unwrap();
    }
    pub fn below_the_mount_point(&self) -> Vec<String> {
        assert!(self.away.exists(), "it is connected");
        names(&self.at)
    }
    pub fn plug_in(&self) {
        std::fs::remove_dir_all(&self.at).unwrap(); // hidden by what is mounted there
        std::fs::rename(&self.away, &self.at).unwrap();
    }
}
impl Drop for Usb {
    fn drop(&mut self) {
        self.known(false);
    }
}

/// Long enough for a busy computer: nothing here is about connections that die.
pub fn patient() -> Timing {
    Timing {
        ping_every: Duration::from_millis(500),
        dead_after: Duration::from_secs(20),
        handshake: Duration::from_secs(20),
        ..Timing::default()
    }
}

type Device = (Arc<Identity>, Arc<Mutex<PeerStore>>);

pub struct Console {
    pub srv: CServer,
    devices: [Device; 2],
    pub d: TempDir,
}

impl Console {
    /// As a node ships: small files are safe in its log first, and made durable in their places soon after.
    pub fn new(tag: &str) -> Console {
        Console::with(tag, LogOpts::ON, 0)
    }
    /// `sync_us`: how long each sync of a file takes.
    pub fn with(tag: &str, log: LogOpts, sync_us: u32) -> Console {
        Console::start(tag, log, sync_us, 500)
    }
    /// `ping_ms`: how often the node looks up from a connection on which nothing comes.
    pub fn start(tag: &str, log: LogOpts, sync_us: u32, ping_ms: u32) -> Console {
        let d = dir(tag);
        let peers = d.join("peers");
        let devices = [paired_client(&peers), paired_client(&peers)];
        let jobs = d.join("jobs");
        let srv = CServer::start_data_opts(
            SECRET, &peers, &jobs, ping_ms, 20_000, 20_000, sync_us, 0, log,
        );
        Console { srv, devices, d }
    }

    pub async fn session(&self) -> Arc<Session> {
        self.session_over(&self.srv.addr(), 0).await
    }
    pub async fn another_device(&self) -> Arc<Session> {
        self.session_over(&self.srv.addr(), 1).await
    }
    /// A session of the first or the second device, over a proxy for example.
    pub async fn session_over(&self, addr: &str, device: usize) -> Arc<Session> {
        let (me, peers) = self.devices[device].clone();
        let s = connect(addr, me, peers, "rust", patient()).await;
        Arc::new(s.unwrap())
    }

    /// A Wi-Fi between the console and a device, which the test can make slow or cut.
    pub async fn wifi(&self, bytes_per_sec: Option<u64>) -> ChaosProxy {
        let cfg = ChaosConfig {
            bytes_per_sec,
            ..Default::default()
        };
        let to = self.srv.addr().parse().unwrap();
        ChaosProxy::start(to, cfg).await.unwrap()
    }

    /// The program on the console ends and is started again.
    pub fn restart(&mut self) {
        self.srv.restart_data();
    }

    /// What the program does first after its start: files that a power cut may have damaged are made again from its log.
    pub async fn recovered(&self) {
        until("the recovery at the start", || unsafe {
            ava1_data_boot_recovered() != 0
        })
        .await;
    }

    pub fn job_dir(&self, job: u8) -> PathBuf {
        self.d.join("jobs").join(format!("{job:02x}").repeat(16))
    }

    /// Nothing of a stopped job is open any more: its threads need a moment.
    pub async fn let_go(&self, job: u8) {
        until("the console lets go of the job", || {
            self.srv.job_attached([job; 16]) == -1
                && unsafe { ava1_job_retiring([job; 16].as_ptr()) == 0 }
        })
        .await;
    }

    /// The job's small files are all durable in their places: its log is gone.
    pub async fn settled(&self, job: u8) {
        until("its small files settle", || !self.has_log(job)).await;
    }
    pub fn has_log(&self, job: u8) -> bool {
        names(&self.job_dir(job))
            .iter()
            .any(|n| n.starts_with("pack."))
    }

    /// The clean-up the program runs at its start and daily: how many job folders older than a week it collected.
    pub fn clean_up(&self) -> i32 {
        clean_up(&self.d.join("jobs"))
    }

    /// The job was written to last so many days ago.
    pub fn age(&self, job: u8, days: u64) {
        let (at, then) = (self.job_dir(job), SystemTime::now() - days_of(days));
        let inside = std::fs::read_dir(&at).unwrap().map(|e| e.unwrap().path());
        for p in inside.chain([at.clone()]) {
            std::fs::File::open(p).unwrap().set_modified(then).unwrap();
        }
    }
}

fn days_of(n: u64) -> Duration {
    Duration::from_secs(n * 86_400)
}

/// (`ava1_ctest::jobs_gc` waits for the node to stop.)
pub fn clean_up(jobs: &Path) -> i32 {
    unsafe { ava1_test_jobs_gc(cstr(jobs).as_ptr(), 0, 7 * 86_400) }
}

pub async fn until(what: &str, mut ok: impl FnMut() -> bool) {
    let t = Instant::now();
    while !ok() {
        assert!(t.elapsed() < LONG, "not within {LONG:?}: {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/* ---- files ---------------------------------------------------------------------------- */

/// `n` bytes: each 4 KiB say whose they are (`seed`) and where they belong.
pub fn content(n: usize, seed: u32) -> Vec<u8> {
    let mut v = Vec::with_capacity(n + 4096);
    for page in 0..n.div_ceil(4096) as u32 {
        let mark = (u64::from(seed) << 32 | u64::from(page)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        v.extend_from_slice(&[mark.to_le_bytes(); 512].concat());
    }
    v.truncate(n);
    v
}

/// A file with that content, and the folders above it.
pub fn write(p: &Path, n: usize, seed: u32) {
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(p, content(n, seed)).unwrap();
}

/// Its time is `at` seconds since 1970.
pub fn set_time(p: &Path, at: u64) {
    let f = std::fs::File::options().write(true).open(p).unwrap();
    f.set_modified(SystemTime::UNIX_EPOCH + Duration::from_secs(at))
        .unwrap();
}

/// The names in a folder, sorted; none when it is not there.
pub fn names(p: &Path) -> Vec<String> {
    let entries = std::fs::read_dir(p).into_iter().flatten().flatten();
    let mut v: Vec<String> = entries
        .map(|e| e.file_name().into_string().unwrap())
        .collect();
    v.sort();
    v
}

/// Every file below the folder, by its path there.
pub fn files(p: &Path) -> Vec<String> {
    let mut v = Vec::new();
    for n in names(p) {
        let at = p.join(&n);
        if at.is_dir() {
            v.extend(files(&at).iter().map(|f| format!("{n}/{f}")));
        } else {
            v.push(n);
        }
    }
    v
}

/// The files of `src` that are not below `root` with the same bytes.
pub fn wrong(src: &Path, root: &Path) -> Vec<String> {
    let mut v = files(src);
    v.retain(|f| {
        std::fs::read(src.join(f)).unwrap() != std::fs::read(root.join(f)).unwrap_or_default()
    });
    v
}

/// `<dest>.ava-part`, which holds what is unfinished.
pub fn part_of(dest: &Path) -> PathBuf {
    PathBuf::from(format!("{}.ava-part", dest.display()))
}

/// The list an upload of `src`, a folder or a file, sends.
pub fn list_of(src: &Path) -> Manifest {
    if src.is_dir() {
        return manifest::walk(&LocalSource::new(src.into()), &|_: &str| false).unwrap();
    }
    let dir = LocalSource::new(src.parent().unwrap().into());
    manifest::single(&dir, src.file_name().unwrap().to_str().unwrap()).unwrap()
}

/* ---- uploads -------------------------------------------------------------------------- */

/// A source of which no file is read beyond its first 4 MiB before `open` is set: an upload that is to be stopped on its way
/// does not get through first, however slow the one who stops it is.
struct Gate {
    dir: LocalSource,
    open: Arc<AtomicBool>,
}
pub const GATE: u64 = 4 << 20;

struct GateFile {
    f: Box<dyn ReadAt>,
    open: Arc<AtomicBool>,
}

impl ReadAt for GateFile {
    fn read_at(&mut self, off: u64, buf: &mut [u8]) -> io::Result<usize> {
        let mut most = buf.len();
        while !self.open.load(Ordering::Relaxed) {
            if off < GATE {
                most = most.min((GATE - off) as usize);
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        self.f.read_at(off, &mut buf[..most])
    }
    fn stamp(&mut self) -> Option<FileStamp> {
        self.f.stamp()
    }
    fn identity(&mut self) -> Option<[u64; 4]> {
        self.f.identity()
    }
}

impl Source for Gate {
    fn open(&self, rel: &str) -> io::Result<Box<dyn ReadAt>> {
        Ok(Box::new(GateFile {
            f: self.dir.open(rel)?,
            open: self.open.clone(),
        }))
    }
    fn list(&self, rel: &str) -> io::Result<Vec<(String, SourceMeta)>> {
        self.dir.list(rel)
    }
    fn stat(&self, rel: &str) -> io::Result<SourceMeta> {
        self.dir.stat(rel)
    }
    fn close(&self) {
        self.open.store(true, Ordering::Relaxed);
    }
}

/// How an upload ended, and how many bytes it sent.
pub type Sent = Result<(u16, u64), SendError>;

/// When its user stops an upload: once so many files and so many bytes are durable.
#[derive(Clone, Copy, Debug)]
pub struct Stop {
    pub files: u64,
    pub bytes: u64,
}
/// On its way: the last MiB of its large file is still to come.
pub const HALF: Option<Stop> = Some(Stop {
    files: 0,
    bytes: GATE,
});

/// The same, and so many of its small files are there.
pub fn half_with(files: u64) -> Option<Stop> {
    Some(Stop { files, bytes: GATE })
}

impl Stop {
    async fn reached(self, pg: &Progress) {
        while pg.files_durable.load(Ordering::Relaxed) < self.files
            || pg.bytes_durable.load(Ordering::Relaxed) < self.bytes
        {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}

/// An upload that runs beside the test. It does not get through before it may ([`Running::go_on`]), for which it needs a file
/// of [`LARGE`].
pub struct Running {
    open: Arc<AtomicBool>,
    pub cancel: Arc<AtomicBool>,
    pub progress: Arc<Progress>,
    run: tokio::task::JoinHandle<Sent>,
}

impl Running {
    /// The upload of `src`, a folder or a file, to `root`.
    pub fn start(
        s: &Arc<Session>,
        job: u8,
        src: &Path,
        root: &Path,
        setup: impl FnOnce(&mut SendOptions),
    ) -> Running {
        let single = src.is_file();
        let base = if single { src.parent().unwrap() } else { src };
        let (dir, m) = (LocalSource::new(base.into()), list_of(src));
        let mut o = SendOptions::upload(root.to_str().unwrap());
        if single {
            o.flags |= gen::JF_SINGLE_FILE;
        }
        o.settle_max = Some(Duration::ZERO);
        setup(&mut o);
        let open = Arc::new(AtomicBool::new(false));
        let source = Gate {
            dir,
            open: open.clone(),
        };
        let (s, cancel, progress) = (s.clone(), o.cancel.clone(), o.progress.clone());
        let pg = progress.clone();
        let run = tokio::spawn(async move {
            let mut link = s.job([job; 16]);
            let r = send_job(&mut link, Arc::new(m), Arc::new(source), o).await;
            r.map(|r| (r.status, pg.bytes_sent.load(Ordering::Relaxed)))
        });
        Running {
            open,
            cancel,
            progress,
            run,
        }
    }

    /// So much of it is durable.
    pub async fn reaches(&self, at: Stop) {
        let there = tokio::time::timeout(LONG, at.reached(&self.progress)).await;
        let (of, pg) = (Ordering::Relaxed, &self.progress);
        assert!(
            there.is_ok(),
            "the upload does not get to {at:?}: it has sent {} bytes, {} are durable, and {} files; ended: {}",
            pg.bytes_sent.load(of),
            pg.bytes_durable.load(of),
            pg.files_durable.load(of),
            self.run.is_finished()
        );
    }

    pub fn may_go_on(&self) {
        self.open.store(true, Ordering::Relaxed);
    }

    /// How it ends, now that it may.
    pub async fn go_on(self) -> Sent {
        self.may_go_on();
        self.end().await
    }

    pub async fn end(mut self) -> Sent {
        let r = tokio::time::timeout(2 * LONG, &mut self.run).await;
        r.expect("the upload does not end").unwrap()
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.may_go_on();
        self.run.abort();
    }
}

/// One attempt of an upload; `stop`: its user stops it on its way.
pub async fn send_once(
    s: &Arc<Session>,
    job: u8,
    src: &Path,
    root: &Path,
    stop: Option<Stop>,
    setup: impl FnOnce(&mut SendOptions),
) -> Sent {
    let up = Running::start(s, job, src, root, setup);
    let Some(at) = stop else {
        return up.go_on().await;
    };
    let (pg, cancel) = (up.progress.clone(), up.cancel.clone());
    let user = tokio::spawn(async move {
        at.reached(&pg).await;
        cancel.store(true, Ordering::Relaxed);
    });
    let r = up.end().await;
    user.abort();
    r
}

/// What the console says when another upload can still go on at that place: applications know the case by these words.
pub const TAKEN: &str = "an unfinished upload still has files there";

/// As [`send_once`]. "Busy" for a moment (the run before is closing) is tried again, as applications do.
pub async fn send_with(
    s: &Arc<Session>,
    job: u8,
    src: &Path,
    root: &Path,
    stop: Option<Stop>,
    setup: impl Fn(&mut SendOptions),
) -> Sent {
    let t = Instant::now();
    loop {
        match send_once(s, job, src, root, stop, &setup).await {
            Err(SendError::Refused { status, message })
                if status == gen::ERR_BUSY && !message.starts_with(TAKEN) && t.elapsed() < LONG => {
            }
            r => return r,
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The upload of `src` to `root`, to its end or (`stop`) to where its user stops it.
pub async fn send(s: &Arc<Session>, job: u8, src: &Path, root: &Path, stop: Option<Stop>) -> Sent {
    send_with(s, job, src, root, stop, |_| {}).await
}

/// It ended well: the bytes it sent.
#[track_caller]
pub fn well(r: Sent) -> u64 {
    match r {
        Ok((0, sent)) => sent,
        r => panic!("the upload did not end well: {r:?}"),
    }
}

#[track_caller]
pub fn stopped(r: Sent) {
    assert!(matches!(r, Err(SendError::Cancelled)), "{r:?}");
}

/// The device's unfinished uploads, as the console lists them.
pub async fn unfinished(s: &Session) -> Vec<ParkedJob> {
    ava1::parked::list(s).await.unwrap().unwrap()
}

/* ---- copies and moves on the console --------------------------------------------------- */

/// `job.copy`: the answer, and why when it is a refusal.
pub async fn copy(s: &Session, job: u8, src: &Path, dest: &Path, flags: u32) -> (u16, String) {
    let body = JobCopy {
        job_id: [job; 16],
        src: src.to_str().unwrap().into(),
        dest: dest.to_str().unwrap().into(),
        flags,
    };
    let body = body.to_bytes().unwrap();
    let r = s.rpc(gen::METHOD_JOB_COPY, &body).await.unwrap();
    let why = String::from_utf8_lossy(&r.body).into_owned();
    (r.status, if r.status == 0 { String::new() } else { why })
}

/// The same; "busy" for a moment is tried again.
pub async fn copy_when_free(
    s: &Session,
    job: u8,
    src: &Path,
    dest: &Path,
    flags: u32,
) -> (u16, String) {
    let t = Instant::now();
    loop {
        let r = copy(s, job, src, dest, flags).await;
        if r.0 != gen::ERR_BUSY || r.1.starts_with(TAKEN) || t.elapsed() > LONG {
            return r;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn ask(s: &Session, method: u16, job: u8) -> (u16, Vec<u8>) {
    let body = JobRef { job_id: [job; 16] }.to_bytes().unwrap();
    let r = s.rpc(method, &body).await.unwrap();
    (r.status, r.body.to_vec())
}

pub async fn status(s: &Session, job: u8) -> Result<Status, u16> {
    match ask(s, gen::METHOD_JOB_STATUS, job).await {
        (0, b) => Ok(Status::decode(&b).unwrap()),
        (code, _) => Err(code),
    }
}

pub async fn cancel(s: &Session, job: u8) -> u16 {
    ask(s, gen::METHOD_JOB_CANCEL, job).await.0
}

/// How the copy ended: its state (1 done, 2 failed) and what the console says of it.
pub async fn ended(s: &Session, job: u8) -> (u8, String) {
    let t = Instant::now();
    loop {
        match status(s, job).await {
            Ok(st) if st.state.unwrap_or(0) != 0 => {
                return (st.state.unwrap(), st.current.unwrap_or_default())
            }
            Ok(_) => {}
            Err(code) => panic!("job.status: {code}"),
        }
        assert!(t.elapsed() < 2 * LONG, "the copy does not end");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// The copy runs, and so many of its files are durable.
pub async fn copied(s: &Session, job: u8, files: u32) {
    let t = Instant::now();
    loop {
        let st = status(s, job).await.expect("job.status");
        assert_eq!(st.state, Some(0), "it ended too early: {:?}", st.current);
        if st.files_done >= files {
            return;
        }
        assert!(t.elapsed() < LONG, "nothing is copied");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/* ---- a sender by hand ----------------------------------------------------------------- */

/// A file of a list.
pub fn entry(path: &str, size: u64) -> Entry {
    Entry {
        kind: gen::ENTRY_FILE,
        mode: 0o644,
        size,
        mtime: 1_700_000_000,
        path: path.into(),
        root: None,
    }
}

/// An upload whose sender is the test itself: each message when the test wants it.
pub struct ByHand {
    pub link: JobLink,
    pub open: JobOpen,
}

impl ByHand {
    pub fn new(s: &Session, job: u8, root: &Path) -> ByHand {
        ByHand {
            link: s.job([job; 16]),
            open: JobOpen {
                job_id: [job; 16],
                kind: gen::JOB_UPLOAD,
                root: root.to_str().unwrap().into(),
                ..Default::default()
            },
        }
    }

    /// The next message of one of these types; others are passed over.
    pub async fn next_of(&mut self, types: &[u8]) -> Frame {
        loop {
            let m = tokio::time::timeout(LONG, self.link.rx.recv()).await;
            match m.expect("no answer") {
                Some(Inbound::Control(f)) if types.contains(&f.ty) => return f,
                Some(Inbound::Closed(why)) => panic!("no answer: {why}"),
                None => panic!("no answer: the session is over"),
                _ => {}
            }
        }
    }
    pub async fn next<T: FrameMessage>(&mut self) -> T {
        self.next_of(&[T::TYPE]).await.decode().unwrap()
    }

    /// JobOpen, and its answer.
    pub async fn opens(&mut self) -> JobOpenAck {
        self.link.control.send(&self.open).await.unwrap();
        self.next().await
    }

    /// The same until the answer is not "busy".
    pub async fn opens_when_free(&mut self) -> JobOpenAck {
        let t = Instant::now();
        loop {
            let a = self.opens().await;
            if a.status != gen::ERR_BUSY || t.elapsed() > LONG {
                return a;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// The list of files. `first_seq`: the number of this run's first data frame.
    pub async fn lists(&self, m: &Manifest, first_seq: Option<u32>) {
        let job_id = self.open.job_id;
        for p in m.pages(job_id) {
            self.link.control.send(&p).await.unwrap();
        }
        let end = ManifestEnd {
            job_id,
            files: m.files(),
            bytes: m.bytes(),
            manifest_hash: m.hash(),
            first_seq,
        };
        self.link.control.send(&end).await.unwrap();
    }

    pub async fn lane(&self) -> LaneTx {
        let id = self.link.opener().unwrap().open().await.unwrap();
        self.link.lane(id).unwrap()
    }

    /// A small file, whole.
    pub async fn record(&self, lane: &LaneTx, seq: u32, file_id: u32, data: &[u8]) {
        let one = BundleRecord {
            file_id,
            root: *blake3::hash(data).as_bytes(),
            data: data.to_vec(),
        };
        let b = Bundle {
            job_id: self.open.job_id,
            records: vec![one],
        };
        let b = b.to_bytes().unwrap();
        lane.tx.send_raw(Bundle::TYPE, 0, seq, b).await.unwrap();
    }

    /// A piece of a large one.
    pub async fn chunk(&self, lane: &LaneTx, seq: u32, file_id: u32, offset: u64, data: &[u8]) {
        let c = Chunk {
            job_id: self.open.job_id,
            file_id,
            offset,
            data: data.to_vec(),
            cvs: None,
        };
        let c = c.to_bytes().unwrap();
        lane.tx.send_raw(Chunk::TYPE, 0, seq, c).await.unwrap();
    }

    /// Its user stops it.
    pub async fn cancels(&self) {
        let c = JobCancel {
            job_id: self.open.job_id,
            reason: gen::ERR_CANCELLED,
        };
        self.link.control.send(&c).await.unwrap();
    }
}

/* ---- the disk engine without a session ------------------------------------------------ */

/// How long an event may take on a busy computer.
pub const MS: u64 = 60_000;
/// The block in which a large file is checked.
pub const BLOCK: usize = MIB;

pub fn knob(name: &std::ffi::CStr, v: u32) {
    assert_eq!(
        unsafe { ava1_test_data_knob(name.as_ptr(), v) },
        0,
        "{name:?}"
    );
}

/// (By the C library: a debug build of the other one takes its time.)
pub fn hash(d: &[u8]) -> [u8; 32] {
    if d.len() <= BLOCK {
        return c_b3_hash(d);
    }
    let blocks = d.chunks(BLOCK).enumerate();
    let cvs: Vec<[u8; 32]> = blocks.map(|(k, b)| c_b3_group_cv(b, k as u64)).collect();
    c_b3_root(&cvs)
}

/// How often the job has told its sender that it goes on.
pub fn says() -> u64 {
    unsafe { ava1_test_apply_statuses() }
}

/// How many bytes the job has taken and written.
pub fn taken() -> u64 {
    unsafe { ava1_test_apply_bytes_received() }
}

/// Sends these blocks of a large file.
pub fn blocks(job: &CApplyJob, id: u32, d: &[u8], which: std::ops::Range<usize>) {
    for k in which {
        job.chunk(
            id,
            (k * BLOCK) as u64,
            &d[k * BLOCK..((k + 1) * BLOCK).min(d.len())],
        );
    }
}

pub fn wait_for(what: &str, job: &CApplyJob, ok: impl Fn() -> bool) {
    let t = Instant::now();
    while !ok() {
        assert!(t.elapsed() < LONG, "{what}: {}", job.events());
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// So many events of this kind have come.
pub fn events(job: &CApplyJob, kind: &str, n: usize) {
    wait_for(kind, job, || job.events().matches(kind).count() >= n);
}
