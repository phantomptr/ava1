#![cfg(unix)]
//! The Rust crate against itself: senders whose source changes between two runs, the node (`FolderHost`, the server, the
//! router) with jobs that are stopped and begun again, and devices that are not what they say.
mod common;

use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use ava1::conn::Frame;
use ava1::gen::{self, JobCancel, JobDone, JobMap, JobOpen, JobOpenAck, ManifestEnd};
use ava1::host::FolderHost;
use ava1::keys::Identity;
use ava1::launch::LaunchTokens;
use ava1::manifest::{self, Entry, Manifest};
use ava1::peers::PeerStore;
use ava1::recv::{download_job, download_open, RecvOptions, RecvReport, Sink};
use ava1::router::{Inbound, JobHost, JobLink};
use ava1::send::{send_job, serve_download, SendError, SendOptions, SendReport};
use ava1::server::{serve, ServerCtx, MAX_SESSIONS};
use ava1::session::{connect, Session, Timing};
use ava1::source::{FileError, FileStamp, LocalSource, ReadAt, Source, SourceMeta};
use ava1::wire::FrameMessage;
use ava1_chaos::{ChaosConfig, ChaosProxy};
use common::*;

const MIB: usize = 1 << 20;
/// Far more than anything here takes: what stands still fails its test.
const LIMIT: Duration = Duration::from_secs(60);

// ---- a node and a client that know each other --------------------------------------------

async fn node(host: Arc<dyn JobHost>) -> Session {
    node_with(host, Timing::default()).await
}

async fn node_with(host: Arc<dyn JobHost>, t: Timing) -> Session {
    let (addr, _, me, peers) = paired_ctx(|c| c.with_jobs(host).with_timing(t)).await;
    connect(&addr.to_string(), me, peers, "client", t)
        .await
        .unwrap()
}

/// A node that shares the folder `d/share`.
async fn sharing(d: &Path) -> Session {
    node(folder(d)).await
}

fn folder(d: &Path) -> Arc<FolderHost> {
    std::fs::create_dir_all(d.join("share")).unwrap();
    Arc::new(FolderHost {
        root: d.join("share"),
        jobs_dir: d.join("jobs"),
    })
}

fn listed(src: &Path) -> Manifest {
    manifest::walk(&LocalSource::new(src.into()), &|_: &str| false).unwrap()
}

/// `listed`, with the hash of each file.
fn with_roots(src: &Path) -> Manifest {
    let mut m = listed(src);
    for e in m.entries.iter_mut().filter(|e| e.kind == gen::ENTRY_FILE) {
        let bytes = std::fs::read(src.join(&e.path)).unwrap();
        e.root = Some(*blake3::hash(&bytes).as_bytes());
    }
    m
}

async fn push(
    link: &mut JobLink,
    m: Manifest,
    source: Arc<dyn Source>,
    o: SendOptions,
) -> Result<SendReport, SendError> {
    tokio::time::timeout(LIMIT, send_job(link, Arc::new(m), source, o))
        .await
        .expect("the upload stands still")
}

/// Uploads the folder `src` as it is now.
async fn upload(
    s: &Session,
    job: [u8; 16],
    src: &Path,
    o: SendOptions,
) -> Result<SendReport, SendError> {
    let source = Arc::new(LocalSource::new(src.into()));
    push(&mut s.job(job), listed(src), source, o).await
}

fn receive(d: &Path) -> RecvOptions {
    RecvOptions {
        credit: 64 << 20,
        flags: 0,
        jobs_dir: d.join("my-jobs"),
        ordered: false,
        progress: Arc::default(),
        cancel: Arc::default(),
        progress_deadline: None,
    }
}

async fn fetch(
    link: &mut JobLink,
    root: &str,
    sink: Arc<dyn Sink>,
    o: RecvOptions,
) -> Result<RecvReport, SendError> {
    let job = download_job(link, root, o.flags, sink, o);
    tokio::time::timeout(LIMIT, job)
        .await
        .expect("the download stands still")
}

fn file(path: &str, size: u64) -> Entry {
    Entry {
        kind: gen::ENTRY_FILE,
        mode: 0o644,
        size,
        mtime: 1,
        path: path.into(),
        root: None,
    }
}

// ---- a receiver that does what its test says ---------------------------------------------

/// Takes uploads of large files. It answers the list with what it claims to have, confirms what comes and notes the hash the
/// sender says of each file; then the upload is done.
#[derive(Default)]
struct Scripted {
    /// Of each file, by its number in the list: so many bytes from its start are here already.
    has: Mutex<Vec<(u32, u64)>>,
    /// A `JobDone` that says OK before the map.
    done_early: bool,
    /// What it says after the map that it has for good now.
    durable: Mutex<Vec<gen::Durable>>,
    roots: Mutex<Vec<(u32, [u8; 32])>>,
    skips: AtomicUsize,
}

impl Scripted {
    async fn run(self: Arc<Self>, mut link: JobLink, open: JobOpen) -> Option<()> {
        let job_id = link.job_id;
        let ack = JobOpenAck {
            job_id,
            status: gen::STATUS_OK,
            credit: 64 << 20,
            staged: 0,
            workers: 4,
            message: None,
            run: open.run,
        };
        link.control.send(&ack).await.ok()?;
        let end: ManifestEnd = loop {
            if let Inbound::Control(f) = link.rx.recv().await? {
                if f.ty == ManifestEnd::TYPE {
                    break f.decode().unwrap();
                }
            }
        };
        let done = JobDone {
            job_id,
            files: end.files,
            bytes: end.bytes,
            ..Default::default()
        };
        if self.done_early {
            link.control.send(&done).await.ok()?;
        }
        let has = self.has.lock().unwrap().clone();
        let part = |(file_id, len)| gen::FileRange {
            file_id,
            offset: 0,
            len,
        };
        let map = JobMap {
            job_id,
            last: 1,
            partial: has.into_iter().map(part).collect(),
            ..Default::default()
        };
        link.control.send(&map).await.ok()?;
        let durable = std::mem::take(&mut *self.durable.lock().unwrap());
        for d in durable {
            link.control
                .send(&gen::Durable { job_id, ..d })
                .await
                .ok()?;
        }
        let mut left = end.files;
        while left > 0 {
            match link.rx.recv().await? {
                Inbound::Lane { lane, frame } => {
                    let (seq, bytes) = (frame.channel, frame.body.len() as u64);
                    let got = gen::Received { job_id, lane, seq };
                    link.control.send(&got).await.ok()?;
                    let credit = gen::Credit { job_id, bytes };
                    link.control.send(&credit).await.ok()?;
                }
                Inbound::Control(f) if f.ty == gen::FileRoot::TYPE => {
                    let r: gen::FileRoot = f.decode().unwrap();
                    self.roots.lock().unwrap().push((r.file_id, r.root));
                    left -= 1;
                }
                Inbound::Control(f) if f.ty == gen::SkipProgress::TYPE => {
                    self.skips.fetch_add(1, Ordering::SeqCst);
                }
                Inbound::Control(f) if f.ty == JobCancel::TYPE => return None,
                _ => {}
            }
        }
        link.control.send(&done).await.ok()
    }
    /// What the sender said the file is, the last time.
    fn root(&self, file: u32) -> [u8; 32] {
        let roots = self.roots.lock().unwrap();
        roots.iter().rfind(|r| r.0 == file).expect("no root").1
    }
}

struct On(Arc<Scripted>);
impl JobHost for On {
    fn accept(&self, link: JobLink, first: Frame, _: [u8; 32]) {
        if let Ok(open) = first.decode::<JobOpen>() {
            tokio::spawn(self.0.clone().run(link, open));
        }
    }
}

/// An application's own source: files that say their size and date, and nothing that tells them from a copy.
struct Plain {
    root: std::path::PathBuf,
    /// Milliseconds for each read.
    slow: u64,
    /// The first MiB is read wrong.
    bad: bool,
    read: Arc<AtomicU64>,
}

impl Plain {
    fn at(root: &Path) -> Self {
        Self {
            root: root.into(),
            slow: 0,
            bad: false,
            read: Arc::default(),
        }
    }
}

struct PlainFile(Box<dyn ReadAt>, u64, bool, Arc<AtomicU64>);
impl ReadAt for PlainFile {
    fn read_at(&mut self, off: u64, buf: &mut [u8]) -> std::io::Result<usize> {
        std::thread::sleep(Duration::from_millis(self.1));
        let n = self.0.read_at(off, buf)?;
        self.3.fetch_add(n as u64, Ordering::SeqCst);
        if self.2 && off < MIB as u64 {
            buf[0] ^= 1;
        }
        Ok(n)
    }
    fn stamp(&mut self) -> Option<FileStamp> {
        self.0.stamp()
    }
}
impl Source for Plain {
    fn open(&self, rel: &str) -> std::io::Result<Box<dyn ReadAt>> {
        let f = LocalSource::new(self.root.clone()).open(rel)?;
        let read = self.read.clone();
        Ok(Box::new(PlainFile(f, self.slow, self.bad, read)))
    }
    fn list(&self, rel: &str) -> std::io::Result<Vec<(String, SourceMeta)>> {
        LocalSource::new(self.root.clone()).list(rel)
    }
    fn stat(&self, rel: &str) -> std::io::Result<SourceMeta> {
        LocalSource::new(self.root.clone()).stat(rel)
    }
}

/// Writes `bytes`, always with the same date.
fn put(p: &Path, bytes: &[u8]) {
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(p, bytes).unwrap();
    let f = std::fs::File::options().write(true).open(p).unwrap();
    f.set_modified(std::time::UNIX_EPOCH + Duration::from_secs(1_700_000_000))
        .unwrap();
}

fn noise(seed: u64, len: usize) -> Vec<u8> {
    let mut b = vec![0u8; len];
    ava1::wire::SplitMix(seed).fill(&mut b);
    b
}

fn hash(bytes: &[u8]) -> [u8; 32] {
    *blake3::hash(bytes).as_bytes()
}

// ---- hashes kept between two runs --------------------------------------------------------

/// The sender keeps the hashes of a large file for the next run. Is that one from another copy of the file, or was the file
/// written to, with size and date as they were, the old hashes agreed with what the receiver had of the old bytes: a mix of
/// the two was reported as good.
#[tokio::test(flavor = "multi_thread")]
async fn kept_hashes_do_not_vouch_for_another_source() {
    let d = temp_dir("kept");
    let host = Arc::new(Scripted::default());
    let s = node(Arc::new(On(host.clone()))).await;
    let (one, two) = (d.join("one"), d.join("two"));
    let (old, mut new) = (noise(1, 10 * MIB), noise(1, 10 * MIB));
    // Not in the first block, the last, or the middle: those are looked at again in any case.
    new[2 * MIB..3 * MIB].fill(0xEE);
    for copy in [true, false] {
        let job = [u8::from(copy); 16];
        put(&one.join("big"), &old);
        let source: Arc<dyn Source> = if copy {
            Arc::new(Plain::at(&one))
        } else {
            Arc::new(LocalSource::new(one.clone()))
        };
        host.has.lock().unwrap().clear();
        let o = SendOptions::upload("x");
        let r = push(&mut s.job(job), listed(&one), source.clone(), o).await;
        r.unwrap();
        host.has.lock().unwrap().push((0, 9 * MIB as u64));
        let mut o = SendOptions::upload("x");
        let (m, source) = if copy {
            put(&two.join("big"), &new);
            o.flags = gen::JF_REVERIFY;
            o.policy = gen::POLICY_VERIFY;
            let source: Arc<dyn Source> = Arc::new(Plain::at(&two));
            (with_roots(&two), source)
        } else {
            put(&one.join("big"), &new);
            (listed(&one), source)
        };
        push(&mut s.job(job), m, source, o).await.unwrap();
        assert!(
            host.root(0) == hash(&new),
            "another copy: {copy}: hashes of the old bytes were used"
        );
    }
}

/// The hashes kept on disk had the file's number in the list for a name. When a file before it went, a large file got its
/// neighbour's hashes, and all of it was sent again in the end.
#[tokio::test(flavor = "multi_thread")]
async fn hashes_on_disk_follow_their_file_when_the_list_changes() {
    let d = temp_dir("by-path");
    let host = Arc::new(Scripted::default());
    let s = node(Arc::new(On(host.clone()))).await;
    let src = d.join("src");
    for (k, name) in ["a", "b1", "b2"].into_iter().enumerate() {
        put(&src.join(name), &noise(k as u64, 3 * MIB));
    }
    for run in 0..2 {
        let mut o = SendOptions::upload("x");
        o.persist = Some(d.join("hashes"));
        upload(&s, [3; 16], &src, o).await.unwrap();
        if run == 0 {
            std::fs::remove_file(src.join("a")).unwrap();
            *host.has.lock().unwrap() = vec![(1, 2 * MIB as u64)];
        }
    }
    assert!(host.root(1) == hash(&noise(2, 3 * MIB)), "another's hashes");
}

/// A job goes on from a source that may be another copy (`JF_REVERIFY`). Each attempt threw the hashes on disk away, also
/// those the one before had made of this very source: over a link that breaks now and then nothing new was ever sent.
#[tokio::test(flavor = "multi_thread")]
async fn hashes_made_under_reverify_serve_the_next_attempt() {
    let d = temp_dir("reverify");
    let host = Arc::new(Scripted::default());
    *host.has.lock().unwrap() = vec![(0, 9 * MIB as u64)];
    let s = node(Arc::new(On(host.clone()))).await;
    let src = d.join("src");
    put(&src.join("big"), &noise(4, 10 * MIB));
    let mut read = Vec::new();
    for _ in 0..2 {
        let source = Plain::at(&src);
        let count = source.read.clone();
        let mut o = SendOptions::upload("x");
        o.flags = gen::JF_REVERIFY;
        o.policy = gen::POLICY_VERIFY;
        o.persist = Some(d.join("hashes"));
        push(&mut s.job([4; 16]), with_roots(&src), Arc::new(source), o)
            .await
            .unwrap();
        read.push(count.load(Ordering::SeqCst) >> 20);
    }
    assert!(read[0] >= 10 && read[1] <= 5, "MiB read: {read:?} of 10");
}

/// The first source gave other bytes than the list's hash is of (it was written to since, or its drive is failing), and the
/// user goes on from a good copy. The hashes on disk, of the bad bytes, lay beside the right name and were believed: the bad
/// part stayed.
#[tokio::test(flavor = "multi_thread")]
async fn hashes_on_disk_of_bad_bytes_are_not_believed() {
    let d = temp_dir("bad-bytes");
    let host = Arc::new(Scripted::default());
    let s = node(Arc::new(On(host.clone()))).await;
    let (src, bytes) = (d.join("src"), noise(5, 10 * MIB));
    put(&src.join("big"), &bytes);
    for bad in [true, false] {
        let mut source = Plain::at(&src);
        source.bad = bad;
        let mut o = SendOptions::upload("x");
        o.policy = gen::POLICY_VERIFY;
        o.flags = if bad { 0 } else { gen::JF_REVERIFY };
        o.persist = Some(d.join("hashes"));
        let m = with_roots(&src);
        push(&mut s.job([5; 16]), m, Arc::new(source), o)
            .await
            .unwrap();
        *host.has.lock().unwrap() = vec![(0, 9 * MIB as u64)];
    }
    assert!(
        host.root(0) == hash(&bytes),
        "the hash is not of the good copy"
    );
}

/// The folder for these hashes is only a cache. One that could not be written (a full or read-only drive) ended the upload
/// with "reading the source: No space left on device".
#[tokio::test(flavor = "multi_thread")]
async fn a_folder_for_hashes_that_cannot_be_made_does_not_fail_an_upload() {
    let d = temp_dir("no-cache");
    let s = sharing(&d).await;
    let src = d.join("src");
    put(&src.join("big"), &noise(6, MIB));
    let mut o = SendOptions::upload("in");
    o.policy = gen::POLICY_VERIFY;
    o.persist = Some(src.join("big/hashes")); // below a file
    let source = Arc::new(LocalSource::new(src.clone()));
    let r = push(&mut s.job([6; 16]), with_roots(&src), source, o).await;
    assert_eq!(r.unwrap().status, gen::STATUS_OK);
}

// ---- what a sender says and hears --------------------------------------------------------

/// The start of a large file is at the receiver, and its hashes are not known here: the sender reads it only to hash it.
/// It said nothing while it did, and was ended as stalled each time, always from the start.
/// (The sender speaks every five seconds.)
#[tokio::test(flavor = "multi_thread")]
async fn a_sender_that_only_hashes_says_so() {
    let d = temp_dir("says");
    let host = Arc::new(Scripted::default());
    *host.has.lock().unwrap() = vec![(0, 40 * MIB as u64)];
    let s = node(Arc::new(On(host.clone()))).await;
    let src = d.join("src");
    std::fs::create_dir(&src).unwrap();
    let f = std::fs::File::create(src.join("big")).unwrap();
    f.set_len(41 * MIB as u64).unwrap();
    let mut source = Plain::at(&src);
    source.slow = 1000; // for one or a few MiB
    let o = SendOptions::upload("x");
    let cancel = o.cancel.clone();
    let mut link = s.job([7; 16]);
    let (r, heard) = tokio::join!(push(&mut link, listed(&src), Arc::new(source), o), async {
        let heard = wait_for(Duration::from_secs(30), || {
            host.skips.load(Ordering::SeqCst) > 0 || !host.roots.lock().unwrap().is_empty()
        })
        .await;
        cancel.store(true, Ordering::Relaxed);
        heard
    });
    assert!(heard.is_some() && host.skips.load(Ordering::SeqCst) > 0);
    assert!(matches!(r, Err(SendError::Cancelled)), "{r:?}");
}

/// The receiver takes the list and is then cancelled by its user. The sender passed over that while it waited for the map,
/// and gave up after ten minutes: "said nothing about the job".
#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_of_the_receiver_while_the_job_opens_ends_the_sender() {
    struct Cancels;
    impl JobHost for Cancels {
        fn accept(&self, link: JobLink, first: Frame, _: [u8; 32]) {
            tokio::spawn(async move {
                let open: JobOpen = first.decode().unwrap();
                let ack = JobOpenAck {
                    job_id: link.job_id,
                    status: gen::STATUS_OK,
                    credit: 64 << 20,
                    staged: 0,
                    workers: 4,
                    message: None,
                    run: open.run,
                };
                link.control.send(&ack).await.unwrap();
                let reason = gen::ERR_CANCELLED;
                let job_id = link.job_id;
                let cancel = JobCancel { job_id, reason };
                link.control.send(&cancel).await.unwrap();
                tokio::time::sleep(LIMIT).await;
            });
        }
    }
    let d = temp_dir("opening");
    put(&d.join("src/a"), b"a");
    let s = node(Arc::new(Cancels)).await;
    let mut o = SendOptions::upload("x");
    o.receiver_silent_timeout = Some(Duration::from_secs(10));
    let r = upload(&s, [8; 16], &d.join("src"), o).await;
    assert!(
        matches!(r, Err(SendError::Refused { status, .. }) if status == gen::ERR_CANCELLED),
        "{r:?}"
    );
}

/// The job ends well at the receiver while the sender, whose link had dropped, opens it again: the `JobDone` comes before
/// the map. "refused (0)", said the sender of an upload that was complete.
#[tokio::test(flavor = "multi_thread")]
async fn a_good_end_before_the_map_is_no_refusal() {
    let d = temp_dir("early-end");
    put(&d.join("src/big"), &noise(7, MIB));
    let host = Scripted {
        done_early: true,
        ..Default::default()
    };
    let s = node(Arc::new(On(Arc::new(host)))).await;
    let r = upload(&s, [9; 16], &d.join("src"), SendOptions::upload("x")).await;
    assert_eq!(r.unwrap().status, gen::STATUS_OK);
}

/// A folder that is moved away while it is listed, or whose drive goes, is no smaller one: the rest of it counted as deleted,
/// and an upload without it was reported as complete.
#[test]
fn a_folder_moved_away_while_it_is_listed_is_an_error() {
    struct Moves(LocalSource, std::path::PathBuf, AtomicUsize);
    impl Source for Moves {
        fn open(&self, rel: &str) -> std::io::Result<Box<dyn ReadAt>> {
            self.0.open(rel)
        }
        fn list(&self, rel: &str) -> std::io::Result<Vec<(String, SourceMeta)>> {
            if self.2.fetch_add(1, Ordering::SeqCst) == 3 {
                std::fs::rename(&self.1, self.1.with_extension("away")).unwrap();
            }
            self.0.list(rel)
        }
        fn stat(&self, rel: &str) -> std::io::Result<SourceMeta> {
            self.0.stat(rel)
        }
    }
    let src = temp_dir("moved").join("src");
    for k in 0..6 {
        put(&src.join(format!("sub{k}/f")), b"x");
    }
    let source = Moves(LocalSource::new(src.clone()), src, AtomicUsize::new(0));
    let r = manifest::walk(&source, &|_: &str| false);
    assert!(r.is_err(), "{} entries", r.unwrap().entries.len());
}

/// Takes files of zeros and keeps nothing. `ready`: making the folders waits until it may.
#[derive(Default)]
struct Forgets(Option<Mutex<std::sync::mpsc::Receiver<()>>>);
impl Sink for Forgets {
    fn prepare(&self, _: &Manifest) -> std::io::Result<()> {
        if let Some(ready) = &self.0 {
            let _ = ready.lock().unwrap().recv_timeout(LIMIT);
        }
        Ok(())
    }
    fn write_at(&self, _: u32, _: u64, _: &[u8]) -> std::io::Result<()> {
        Ok(())
    }
    fn write_whole(&self, _: u32, _: &[u8]) -> std::io::Result<()> {
        Ok(())
    }
    fn sync(&self, _: &[u32]) -> std::io::Result<()> {
        Ok(())
    }
    fn read_at(&self, _: u32, _: u64, buf: &mut [u8]) -> std::io::Result<usize> {
        buf.fill(0);
        Ok(buf.len())
    }
    fn commit(&self, _: u32) -> std::io::Result<()> {
        Ok(())
    }
    fn finish(&self) -> std::io::Result<()> {
        Ok(())
    }
}

// ---- runs that are stopped and begun again -----------------------------------------------

/// What a stopped upload had handed to the lanes arrives when the next run has begun, and names its files by their numbers
/// in the old list: each file behind one that had gone got its neighbour's bytes.
#[tokio::test(flavor = "multi_thread")]
async fn an_upload_begun_again_puts_every_file_in_its_place() {
    let d = temp_dir("again");
    let (src, job) = (d.join("src"), [14; 16]);
    for i in 0..400u64 {
        put(&src.join(format!("f{i:04}")), &noise(i, 16 << 10));
    }
    let (host, t) = (folder(&d), Timing::default());
    let (addr, _, me, peers) = paired_ctx(|c| c.with_jobs(host).with_timing(t)).await;
    let slow = ChaosConfig {
        bytes_per_sec: Some(4 << 20), // for each connection: what is said is ahead of the data
        ..Default::default()
    };
    let proxy = ChaosProxy::start(addr, slow).await.unwrap();
    let s = connect(&proxy.addr.to_string(), me, peers, "client", t)
        .await
        .unwrap();
    for run in 0..2 {
        let o = SendOptions::upload("in");
        let (pg, cancel) = (o.progress.clone(), o.cancel.clone());
        let (r, ()) = tokio::join!(upload(&s, job, &src, o), async {
            if run == 0 {
                wait_for(LIMIT, || pg.bytes_sent.load(Ordering::SeqCst) > 0).await;
                cancel.store(true, Ordering::Relaxed);
            } else {
                wait_for(LIMIT, || pg.attempts.load(Ordering::SeqCst) > 0).await;
                proxy.set_bytes_per_sec(None);
            }
        });
        if run == 0 {
            assert!(matches!(r, Err(SendError::Cancelled)), "{r:?}");
            std::fs::remove_file(src.join("f0000")).unwrap();
        } else {
            assert_eq!(r.unwrap().status, gen::STATUS_OK);
        }
    }
    let wrong = (1..400u64)
        .filter(|i| {
            let is = std::fs::read(d.join(format!("share/in/f{i:04}"))).unwrap();
            is != noise(*i, 16 << 10)
        })
        .count();
    assert_eq!(wrong, 0, "files are wrong");
}

/// An upload is given up by its time limit while the node still prepares the job (its drive wakes up), and begun again at
/// once with one file more. The node's first run went on talking: its map, about the old list, was taken for the new run's,
/// and the upload stood still.
#[tokio::test(flavor = "multi_thread")]
async fn the_answers_of_a_replaced_run_are_not_taken_for_the_new_ones() {
    let d = temp_dir("stale");
    let (src, job) = (d.join("src"), [15; 16]);
    for i in 0..30u64 {
        put(&src.join(format!("f{i:02}")), &noise(i, 1000));
    }
    let s = sharing(&d).await;
    // The folder is there from an earlier run.
    let r = upload(&s, job, &src, SendOptions::upload("in")).await;
    assert_eq!(r.unwrap().status, gen::STATUS_OK);
    let lock = ava1::journal::job_dir(&d.join("jobs"), &job).join("run");
    let held = ava1::fslock::lock(&lock).unwrap(); // the job's folder cannot be had for a moment
    let first = upload(&s, job, &src, SendOptions::upload("in"));
    let first = tokio::time::timeout(Duration::from_millis(200), first).await;
    assert!(first.is_err(), "{first:?}");
    put(&src.join("a-new-file"), b"new");
    let (r, ()) = tokio::join!(upload(&s, job, &src, SendOptions::upload("in")), async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        drop(held);
    });
    assert_eq!(r.unwrap().status, gen::STATUS_OK);
    assert!(d.join("share/in/a-new-file").exists());
}

/// A list on its way from a Rust node, and the download begun again at once: what was left of the first run's list came
/// among the second one's, "file ids are not consecutive".
#[tokio::test(flavor = "multi_thread")]
async fn a_download_begun_again_while_its_list_arrives_gets_a_whole_one() {
    struct Serves(Arc<Manifest>);
    impl JobHost for Serves {
        fn accept(&self, mut link: JobLink, first: Frame, _: [u8; 32]) {
            let m = self.0.clone();
            tokio::spawn(async move {
                let open: JobOpen = first.decode().unwrap();
                let src = Arc::new(LocalSource::new("/nowhere".into()));
                let _ = serve_download(&mut link, open, m, src, SendOptions::upload("")).await;
            });
        }
    }
    let entries = (0..60_000).map(|i| file(&format!("file-{i:07}"), 10));
    let m = Arc::new(Manifest {
        entries: entries.collect(),
    });
    let t = Timing::default();
    let (addr, _, me, peers) =
        paired_ctx(|c| c.with_jobs(Arc::new(Serves(m))).with_timing(t)).await;
    let slow = ChaosConfig {
        bytes_per_sec: Some(6 << 20), // half a second for the list
        ..Default::default()
    };
    let proxy = ChaosProxy::start(addr, slow).await.unwrap();
    let s = connect(&proxy.addr.to_string(), me, peers, "client", t)
        .await
        .unwrap();
    for round in 0..3u8 {
        let job = [0x40 + round; 16];
        let mut link = s.job(job);
        let first = download_open(&mut link, "x", 0, 64 << 20);
        let _ =
            tokio::time::timeout(Duration::from_millis(100 + 80 * u64::from(round)), first).await;
        drop(link);
        let mut link = s.job(job);
        let second = download_open(&mut link, "x", 0, 64 << 20);
        let m = tokio::time::timeout(LIMIT, second).await.expect("no list");
        assert_eq!(m.unwrap().entries.len(), 60_000);
    }
}

/// The other side says the end of a failed job twice. The application hears the first word and begins the job again at once;
/// the second one came before the answer to the new `JobOpen`, and ended the new run.
#[tokio::test(flavor = "multi_thread")]
async fn a_last_word_before_the_answer_is_about_the_run_before() {
    struct Late;
    impl JobHost for Late {
        fn accept(&self, mut link: JobLink, first: Frame, _: [u8; 32]) {
            tokio::spawn(async move {
                let open: JobOpen = first.decode().unwrap();
                let reason = gen::ERR_IO;
                let job_id = link.job_id;
                let late = JobCancel { job_id, reason };
                link.control.send(&late).await.unwrap();
                let m = Arc::new(Manifest {
                    entries: vec![file("a", 10)],
                });
                let src = Arc::new(LocalSource::new("/nowhere".into()));
                let _ = serve_download(&mut link, open, m, src, SendOptions::upload("")).await;
            });
        }
    }
    let s = node(Arc::new(Late)).await;
    let r = download_open(&mut s.job([16; 16]), "x", 0, 64 << 20).await;
    assert_eq!(r.unwrap().entries.len(), 1);
}

/// Drops an upload of 60 MiB into the folder `in` while its data flows, as a time limit does.
async fn dropped_upload(s: &Session, d: &Path, job: [u8; 16]) {
    let mut o = SendOptions::upload("in");
    o.bandwidth_cap = Some(20 << 20);
    let (pg, src) = (o.progress.clone(), d.join("src"));
    tokio::select! {
        r = upload(s, job, &src, o) => panic!("{r:?}"),
        t = wait_for(LIMIT, || pg.bytes_sent.load(Ordering::SeqCst) > 0) => assert!(t.is_some()),
    }
}

/// A Rust node refused a job as "still closing" whose last run had been dropped, for 36 seconds or 15 minutes.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_upload_can_begin_again_at_once() {
    let d = temp_dir("dropped");
    put(&d.join("src/big"), &vec![7; 60 * MIB]);
    let s = sharing(&d).await;
    dropped_upload(&s, &d, [17; 16]).await;
    let r = upload(&s, [17; 16], &d.join("src"), SendOptions::upload("in")).await;
    assert_eq!(r.unwrap().status, gen::STATUS_OK);
}

/// And it kept its destination for as long: another job to the same place was refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_upload_lets_go_of_its_destination() {
    let d = temp_dir("lets-go");
    put(&d.join("src/big"), &vec![7; 60 * MIB]);
    let s = sharing(&d).await;
    dropped_upload(&s, &d, [18; 16]).await;
    let t = Instant::now();
    loop {
        let o = SendOptions::upload("in");
        match upload(&s, [19; 16], &d.join("src"), o).await {
            Err(SendError::Refused { status, message }) if status == gen::ERR_BUSY => {
                assert!(t.elapsed() < Duration::from_secs(12), "still: {message}");
            }
            r => break assert_eq!(r.unwrap().status, gen::STATUS_OK),
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// A free-space check asks the node, and the node, which has everything already, says so meanwhile. That `JobDone` was taken
/// for a refusal: each further attempt of a complete upload failed with "refused (0)".
#[tokio::test(flavor = "multi_thread")]
async fn a_complete_upload_passes_its_space_check() {
    let d = temp_dir("space");
    put(&d.join("src/a"), b"a");
    let s = sharing(&d).await;
    for checked in [false, true] {
        let mut o = SendOptions::upload("in");
        if checked {
            o.space_gate = Some(Arc::new(|_| {
                std::thread::sleep(Duration::from_millis(200));
                Ok(())
            }));
        }
        let r = upload(&s, [20; 16], &d.join("src"), o).await;
        assert!(r.is_ok(), "checked: {checked}: {r:?}");
    }
}

// ---- the session -------------------------------------------------------------------------

/// The other side says every 250 ms how far a job is. A job that did not read for 16 seconds (it checked what it had, it asked
/// for free space) filled its queue with that, and then no answer to anything on the session got through.
#[tokio::test(flavor = "multi_thread")]
async fn a_session_answers_while_a_job_does_not_read() {
    struct Talks;
    impl JobHost for Talks {
        fn accept(&self, link: JobLink, _: Frame, _: [u8; 32]) {
            tokio::spawn(async move {
                let job_id = link.job_id;
                for files_done in 0..1000 {
                    let st = gen::Status {
                        job_id,
                        files_done,
                        ..Default::default()
                    };
                    link.control.send_ignorable(&st).await.unwrap();
                }
                tokio::time::sleep(LIMIT).await;
            });
        }
    }
    let s = node(Arc::new(Talks)).await;
    let link = s.job([21; 16]);
    let open = JobOpen {
        job_id: link.job_id,
        ..Default::default()
    };
    link.control.send(&open).await.unwrap();
    for _ in 0..20 {
        let r = tokio::time::timeout(Duration::from_secs(20), s.node_info()).await;
        r.expect("no answer").unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// A sender has to keep to the window it was granted. One that does not could make the receiver keep gigabytes while the job
/// was busy with its drive: the window was looked at only when the job came to a frame.
#[tokio::test(flavor = "multi_thread")]
async fn a_receiver_closes_the_lanes_of_a_sender_that_ignores_its_window() {
    /// Sends 1 MiB after the other, whatever it was granted, until its lanes are closed.
    struct Pushes(tokio::sync::mpsc::UnboundedSender<u32>);
    impl JobHost for Pushes {
        fn accept(&self, mut link: JobLink, first: Frame, _: [u8; 32]) {
            let told = self.0.clone();
            tokio::spawn(async move {
                let (job_id, open) = (link.job_id, first.decode::<JobOpen>().unwrap());
                let m = Manifest {
                    entries: vec![file("a", 1 << 40)],
                };
                let ack = JobOpenAck {
                    job_id,
                    status: gen::STATUS_OK,
                    credit: 0,
                    staged: 0,
                    workers: 0,
                    message: None,
                    run: open.run,
                };
                link.control.send(&ack).await.unwrap();
                for p in m.pages(job_id) {
                    link.control.send(&p).await.unwrap();
                }
                let end = ManifestEnd {
                    job_id,
                    files: m.files(),
                    bytes: m.bytes(),
                    manifest_hash: m.hash(),
                    first_seq: None,
                };
                link.control.send(&end).await.unwrap();
                loop {
                    match link.rx.recv().await {
                        Some(Inbound::Control(f)) if f.ty == JobMap::TYPE => break,
                        Some(_) => {}
                        None => return,
                    }
                }
                let mut body = vec![0u8; MIB];
                body[..16].copy_from_slice(&job_id);
                let body = Arc::new(body);
                for lane in link.lanes() {
                    let (told, body) = (told.clone(), body.clone());
                    tokio::spawn(async move {
                        let mut n = 0;
                        while n < 3000 {
                            let sent = lane.tx.send_raw(gen::Chunk::TYPE, 0, n + 1, body.clone());
                            if sent.await.is_err() {
                                break;
                            }
                            n += 1;
                        }
                        let _ = told.send(n);
                    });
                }
                while link.rx.recv().await.is_some() {}
            });
        }
    }
    let (told, mut heard) = tokio::sync::mpsc::unbounded_channel();
    // Nobody is taken for dead here: a lane closes because of what came on it.
    let patient = Timing {
        dead_after: 2 * LIMIT,
        ..Timing::default()
    };
    let s = node_with(Arc::new(Pushes(told)), patient).await;
    let (go, ready) = std::sync::mpsc::channel();
    let mut o = receive(&temp_dir("window"));
    o.credit = 8 << 20;
    let cancel = o.cancel.clone();
    let mut link = s.job([22; 16]);
    let (_, sent) = tokio::join!(
        fetch(
            &mut link,
            "x",
            Arc::new(Forgets(Some(Mutex::new(ready)))),
            o
        ),
        async {
            let mut sent = 0;
            for _ in 0..2 {
                let lane = tokio::time::timeout(Duration::from_secs(20), heard.recv()).await;
                sent += lane.map_or(3000, |n| n.unwrap());
            }
            cancel.store(true, Ordering::Relaxed);
            let _ = go.send(());
            sent
        }
    );
    assert!(sent < 3000, "the lanes stay open with a window of 8 MiB");
}

/// A node with its 16 sessions refused a device that connected again, because of its own old session.
#[tokio::test(flavor = "multi_thread")]
async fn a_device_takes_the_place_of_its_own_old_session() {
    let id = Identity::generate().unwrap();
    let mut mine = PeerStore::in_memory();
    mine.add(id.public(), "node").unwrap();
    let mine = Arc::new(Mutex::new(mine));
    let ids: Vec<Arc<Identity>> = (0..MAX_SESSIONS)
        .map(|_| Arc::new(Identity::generate().unwrap()))
        .collect();
    let mut known = PeerStore::in_memory();
    for id in &ids {
        known.add(id.public(), "a device").unwrap();
    }
    let t = Timing::default();
    let ctx = ServerCtx::new(id, "node", known, node_info_rpc("node"));
    let (addr, _) = start(ctx.with_timing(t).with_limits(roomy())).await;
    let addr = addr.to_string();
    let mut held = Vec::new();
    for id in &ids {
        let s = connect(&addr, id.clone(), mine.clone(), "a device", t).await;
        held.push(s.unwrap());
    }
    for _ in 0..5 {
        let again = connect(&addr, ids[0].clone(), mine.clone(), "a device", t).await;
        held[0] = again.expect("refused for its own session");
    }
}

/// The node listed the folder of a download on the threads that serve the network: a big one cost every device its session.
/// (The node has one thread here. While the folder is listed, another device's calls have to be answered.)
#[test]
fn a_node_that_lists_a_big_folder_answers_others() {
    let d = temp_dir("big");
    for i in 0..30_000 {
        let p = d.join(format!("share/d{:02}", i / 1000));
        if i % 1000 == 0 {
            std::fs::create_dir_all(&p).unwrap();
        }
        std::fs::File::create(p.join(format!("f{i}"))).unwrap();
    }
    let (id, a, b) = (
        Identity::generate().unwrap(),
        Arc::new(Identity::generate().unwrap()),
        Arc::new(Identity::generate().unwrap()),
    );
    let (mut known, mut mine) = (PeerStore::in_memory(), PeerStore::in_memory());
    known.add(a.public(), "a").unwrap();
    known.add(b.public(), "b").unwrap();
    mine.add(id.public(), "node").unwrap();
    let mine = Arc::new(Mutex::new(mine));
    let (tx, rx) = std::sync::mpsc::channel();
    let host = folder(&d);
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async move {
            let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            tx.send(l.local_addr().unwrap().to_string()).unwrap();
            let ctx = ServerCtx::new(id, "node", known, node_info_rpc("node")).with_jobs(host);
            let _ = serve(l, Arc::new(ctx)).await;
        });
    });
    let addr = rx.recv().unwrap();
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let t = Timing::default();
        let a = connect(&addr, a, mine.clone(), "a", t).await.unwrap();
        let b = connect(&addr, b, mine, "b", t).await.unwrap();
        // (Once is enough: a busy computer may be slow, a node that lists on its one thread answers nothing at all.)
        let mut answered = Vec::new();
        for k in 0..6 {
            let mut link = a.job([30 + k; 16]);
            let open = JobOpen {
                job_id: link.job_id,
                kind: gen::JOB_DOWNLOAD,
                credit: Some(64 << 20),
                ..Default::default()
            };
            link.control.send(&open).await.unwrap();
            let mut calls = 0;
            loop {
                tokio::select! {
                    biased;
                    ev = link.rx.recv() => match ev.expect("the session ended") {
                        Inbound::Control(f) if f.ty == JobOpenAck::TYPE => break,
                        Inbound::Closed(why) => panic!("{why}"),
                        _ => {}
                    },
                    r = b.node_info() => {
                        r.unwrap();
                        calls += 1;
                    }
                }
            }
            if calls >= 10 {
                return;
            }
            answered.push(calls);
        }
        panic!("so many calls were answered while the folder was listed: {answered:?}");
    });
}

// ---- strangers ---------------------------------------------------------------------------

/// A console that is known already gets a new launch token at each start. It was not spent when the console answered: who had
/// read it off the network was trusted with it for ten minutes, without a code.
#[tokio::test]
async fn a_launch_token_is_spent_by_a_console_that_is_known() {
    let (me, real) = (
        Arc::new(Identity::generate().unwrap()),
        Identity::generate().unwrap(),
    );
    let tokens = LaunchTokens::in_memory();
    let token = tokens.issue().unwrap();
    let mut peers = PeerStore::in_memory().with_launch_tokens(tokens);
    peers.add(real.public(), "console").unwrap();
    let peers = Arc::new(Mutex::new(peers));
    let launched = |id| {
        let none = PeerStore::in_memory();
        let ctx = ServerCtx::new(id, "console", none, node_info_rpc("console"));
        start(ctx.with_launch(me.public(), token))
    };
    let t = Timing::default();
    let (addr, _) = launched(real).await;
    let s = connect(&addr.to_string(), me.clone(), peers.clone(), "laptop", t).await;
    assert!(!s.unwrap().pairing_pending());
    let thief = Identity::generate().unwrap();
    let key = thief.public();
    let (addr, _) = launched(thief).await;
    let s = connect(&addr.to_string(), me.clone(), peers.clone(), "laptop", t).await;
    assert!(s.unwrap().pairing_pending(), "trusted without a code");
    assert!(!peers.lock().unwrap().contains(&key));
}

/// A device that only says it knows us, and is not paired here, was told the destination and the names of all files.
#[tokio::test(flavor = "multi_thread")]
async fn a_device_that_is_not_paired_learns_nothing_of_a_job() {
    struct Listens(Arc<AtomicUsize>);
    impl JobHost for Listens {
        fn accept(&self, _: JobLink, _: Frame, _: [u8; 32]) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let (me, heard) = (Arc::new(Identity::generate().unwrap()), Arc::default());
    let (id, none) = (Identity::generate().unwrap(), PeerStore::in_memory());
    let ctx = ServerCtx::new(id, "PS5", none, node_info_rpc("PS5"))
        .with_launcher(me.public())
        .with_jobs(Arc::new(Listens(Arc::clone(&heard))));
    let (addr, _) = start(ctx).await;
    let mine = Arc::new(Mutex::new(PeerStore::in_memory()));
    let addr = addr.to_string();
    let s = connect(&addr, me, mine, "c", Timing::default());
    let s = s.await.unwrap();
    assert!(s.pairing_pending());
    let src = temp_dir("stranger");
    put(&src.join("taxes.pdf"), b"x");
    let mut o = SendOptions::upload("/private");
    o.open_ack_timeout = Some(Duration::from_millis(500));
    let r = upload(&s, [24; 16], &src, o).await;
    assert!(
        matches!(r, Err(SendError::Refused { status, .. }) if status == gen::ERR_NOT_PAIRED),
        "{r:?}"
    );
    assert_eq!(heard.load(Ordering::SeqCst), 0);
}

/// An upload left the shared folder through a link in it, and wrote over the owner's files there.
#[tokio::test(flavor = "multi_thread")]
async fn an_upload_does_not_leave_the_share_through_a_link() {
    let d = temp_dir("share");
    let s = sharing(&d).await;
    put(&d.join("outside/mine"), b"the owner's");
    put(&d.join("src/mine"), b"the peer's");
    std::os::unix::fs::symlink(d.join("outside"), d.join("share/link")).unwrap();
    for (k, root) in ["link", "link/new"].into_iter().enumerate() {
        let o = SendOptions::upload(root);
        let r = upload(&s, [25 + k as u8; 16], &d.join("src"), o).await;
        assert!(
            matches!(r, Err(SendError::Refused { status, .. }) if status == gen::ERR_PATH),
            "{root}: {r:?}"
        );
    }
    assert_eq!(
        std::fs::read(d.join("outside/mine")).unwrap(),
        b"the owner's"
    );
    assert!(!d.join("outside/new").exists());
}

/// But the check for links took a file for a folder that is none: a single file could not be sent over the one that was
/// there, nor the same job again when its last answer was lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_single_file_can_be_sent_over_the_one_that_is_there() {
    let d = temp_dir("single");
    let s = sharing(&d).await;
    std::fs::create_dir(d.join("share/dir")).unwrap();
    for (job, bytes) in [(27u8, &b"one"[..]), (27, b"one"), (28, b"another")] {
        put(&d.join("src/a"), bytes);
        let source = Arc::new(LocalSource::new(d.join("src")));
        let m = manifest::single(&*source, "a").unwrap();
        let mut o = SendOptions::upload("dir/a");
        o.flags = gen::JF_SINGLE_FILE;
        let r = push(&mut s.job([job; 16]), m, source, o).await;
        assert_eq!(r.unwrap().status, gen::STATUS_OK);
        assert_eq!(std::fs::read(d.join("share/dir/a")).unwrap(), bytes);
    }
}

/// A range that is in the receiver's map is named once more, when the batch of the session before is through. It was counted
/// twice: 109 % of a file were saved.
#[tokio::test(flavor = "multi_thread")]
async fn a_range_that_is_named_twice_counts_once() {
    let d = temp_dir("counts-once");
    put(&d.join("src/big"), &noise(3, 4 * MIB + 5));
    let size = 4 * MIB as u64 + 5;
    let says = |offset: usize, end: u64, done: bool| gen::Durable {
        job_id: [0; 16],
        files: Vec::from_iter(done.then_some(gen::FileRun { first: 0, count: 1 })),
        ranges: vec![gen::FileRange {
            file_id: 0,
            offset: offset as u64,
            len: end - offset as u64,
        }],
    };
    let host = Arc::new(Scripted {
        durable: Mutex::new(vec![
            says(0, 2 * MIB as u64, false),
            says(MIB, 3 * MIB as u64, false),
            says(0, size, true),
            says(0, size, false),
        ]),
        ..Default::default()
    });
    *host.has.lock().unwrap() = vec![(0, MIB as u64)];
    let s = node(Arc::new(On(host))).await;
    let o = SendOptions::upload("x");
    let pg = o.progress.clone();
    let r = upload(&s, [11; 16], &d.join("src"), o).await;
    assert_eq!(r.unwrap().status, gen::STATUS_OK);
    assert_eq!(pg.bytes_durable.load(Ordering::Relaxed), size);
}

/// An application finds its own error in the one that ended the upload, and one of the system names the file and is in there.
#[tokio::test(flavor = "multi_thread")]
async fn the_error_of_a_source_reaches_the_application() {
    #[derive(Debug)]
    struct Damaged;
    impl std::fmt::Display for Damaged {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("the archive is damaged")
        }
    }
    impl std::error::Error for Damaged {}
    struct Fails(bool);
    impl ReadAt for Fails {
        fn read_at(&mut self, _: u64, _: &mut [u8]) -> std::io::Result<usize> {
            Err(if self.0 {
                std::io::Error::other(Damaged)
            } else {
                std::io::Error::from_raw_os_error(5)
            })
        }
    }
    impl Source for Fails {
        fn open(&self, _: &str) -> std::io::Result<Box<dyn ReadAt>> {
            Ok(Box::new(Fails(self.0)))
        }
        fn list(&self, _: &str) -> std::io::Result<Vec<(String, SourceMeta)>> {
            unreachable!("its list is made by hand")
        }
        fn stat(&self, _: &str) -> std::io::Result<SourceMeta> {
            unreachable!("its list is made by hand")
        }
    }
    let s = node(Arc::new(On(Arc::default()))).await;
    for (n, size) in [100, 3 * MIB as u64].into_iter().enumerate() {
        for own in [true, false] {
            let m = Manifest {
                entries: vec![file("a/b", size)],
            };
            let mut link = s.job([20 + 2 * n as u8 + u8::from(own); 16]);
            let o = SendOptions::upload("x");
            let r = push(&mut link, m, Arc::new(Fails(own)), o).await;
            let Err(SendError::Source(e)) = r else {
                panic!("{r:?}")
            };
            let inner = e.get_ref().expect("nothing in it");
            if own {
                assert!(inner.is::<Damaged>(), "{e:?}");
            } else {
                let f = inner.downcast_ref::<FileError>().expect("no name");
                assert_eq!((f.path.as_str(), f.cause.raw_os_error()), ("a/b", Some(5)));
                assert!(e.to_string().starts_with("a/b: "), "{e}");
            }
        }
    }
}
