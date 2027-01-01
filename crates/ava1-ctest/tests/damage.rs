#![cfg(unix)]
//! Damaged blocks (SPEC.md §13.6), both ways between the Rust crate and the C library. Bytes that change
//! between the read of the source and the receiver's check (a fault in a computer's memory, a network card)
//! used to be found only by the whole file's hash at its end: a 198 GB file was then sent again from its
//! first byte, silently, as often as it took (ps5upload, 2026-12-24). Now only the damaged block is.
mod common;

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use ava1::gen::{
    self, Chunk, FileRetry, FileRoot, JobDone, JobMap, JobOpen, JobOpenAck, ManifestEnd,
};
use ava1::manifest::{self, Entry, Manifest};
use ava1::recv::{download_job, LocalSink, RecvOptions};
use ava1::router::{Inbound, JobLink};
use ava1::send::{send_job, Progress, SendError, SendOptions, SendReport};
use ava1::session::{connect, Session};
use ava1::source::{LocalSource, ReadAt, Source, SourceMeta};
use ava1::verify::{group_hashes, GROUP};
use ava1::wire::{FrameMessage, Message};
use ava1_ctest::{events, CServer, TempDir};
use common::*;

const G: usize = GROUP as usize;

type CDamage = extern "C" fn(id: u32, off: u64, data: *mut u8, len: usize);
extern "C" {
    static mut ava1_send_test_damage: Option<CDamage>;
    static mut ava1_apply_root_wait_ms: u32;
    static mut ava1_apply_test_commit_ms: u32;
}

/// One test at a time: the faults and the event log are the process's.
struct Lab {
    d: TempDir,
    _one: MutexGuard<'static, ()>,
}

static ONE: Mutex<()> = Mutex::new(());

impl Lab {
    fn new(tag: &str) -> Self {
        let _one = ONE.lock().unwrap_or_else(|e| e.into_inner());
        let d = dir(&format!("damage-{tag}"));
        events::set(Some(&d.join("events.log")), 0);
        Self { d, _one }
    }
    fn events(&self, what: &str) -> usize {
        let log = std::fs::read_to_string(self.d.join("events.log")).unwrap_or_default();
        log.lines()
            .filter(|l| l.split(' ').nth(1) == Some(what))
            .count()
    }
    fn server(&self) -> CServer {
        CServer::start_data(
            SECRET,
            &self.d.join("peers"),
            &self.d.join("jobs"),
            200,
            2000,
            2000,
            0,
        )
    }
}

impl Drop for Lab {
    fn drop(&mut self) {
        events::set(None, 0);
        ava1::damage::test::set(None);
        ava1::damage::test::ROOT_WAIT_MS.store(30_000, Ordering::SeqCst);
        unsafe {
            ava1_send_test_damage = None;
            ava1_apply_root_wait_ms = 30_000;
            ava1_apply_test_commit_ms = 0;
        }
    }
}

fn bytes(n: usize) -> Vec<u8> {
    (0..n)
        .map(|i| (i * 7 + i / 4093 + i / 1_000_003) as u8)
        .collect()
}

/// Flips a byte of block `block` the next `times` times it is in a chunk; returns how often it did.
fn fault(block: usize, times: u32) -> impl FnMut(u32, u64, &mut [u8]) + Send {
    let mut left = times;
    move |_, off, data| {
        let at = block * G + 3;
        if left > 0 && (off as usize..off as usize + data.len()).contains(&at) {
            left -= 1;
            data[at - off as usize] ^= 0x10;
        }
    }
}

async fn send_one(
    srv: &CServer,
    ids: &Ids,
    source: Arc<dyn Source>,
    m: Manifest,
    root: &Path,
    pg: &Arc<Progress>,
    cancel: &Arc<AtomicBool>,
) -> Result<SendReport, SendError> {
    let s = connect(&srv.addr(), ids.0.clone(), ids.1.clone(), "rust", calm())
        .await
        .unwrap();
    let mut link = s.job([0x71; 16]);
    let mut o = SendOptions::upload(root.to_str().unwrap());
    o.progress = pg.clone();
    o.cancel = cancel.clone();
    let r = tokio::time::timeout(
        Duration::from_secs(120),
        send_job(&mut link, Arc::new(m), source, o),
    )
    .await
    .expect("the upload hung");
    s.close().await;
    r
}

/// `send_one`, tried again while the job of the session before is still closing there.
async fn until_open(
    srv: &CServer,
    ids: &Ids,
    source: &Arc<dyn Source>,
    m: &Manifest,
    root: &Path,
    pg: &Arc<Progress>,
) -> Result<SendReport, SendError> {
    loop {
        let (source, m) = (source.clone(), m.clone());
        match send_one(srv, ids, source, m, root, pg, &Arc::default()).await {
            Err(SendError::Refused { status, .. }) if status == gen::ERR_BUSY => {
                tokio::time::sleep(Duration::from_millis(50)).await
            }
            r => return r,
        }
    }
}

type Ids = (
    Arc<ava1::keys::Identity>,
    Arc<Mutex<ava1::peers::PeerStore>>,
);

/// `src/big.bin` with these bytes, its source and manifest.
fn folder(lab: &Lab, data: &[u8]) -> (Arc<dyn Source>, Manifest) {
    let src = lab.d.join("src");
    std::fs::create_dir_all(&src).unwrap();
    std::fs::write(src.join("big.bin"), data).unwrap();
    let s = LocalSource::new(src);
    let m = manifest::walk(&s, &|_: &str| false).unwrap();
    (Arc::new(s), m)
}

fn counts(pg: &Progress) -> (u64, u64) {
    (
        pg.damaged_blocks.load(Ordering::Relaxed),
        pg.files_restarted.load(Ordering::Relaxed),
    )
}

// ---- Rust sends, C receives ----

#[tokio::test(flavor = "multi_thread")]
async fn only_the_damaged_blocks_of_an_upload_are_sent_again() {
    let lab = Lab::new("up");
    let data = bytes(40 * G + 5);
    let (source, m) = folder(&lab, &data);
    let ids = paired_client(&lab.d.join("peers"));
    let srv = lab.server();
    let (mut a, mut b, mut c) = (fault(3, 1), fault(23, 3), fault(40, 1));
    ava1::damage::test::set(Some(Box::new(move |id, off, d| {
        a(id, off, d);
        b(id, off, d);
        c(id, off, d);
    })));
    let pg = Arc::new(Progress::default());
    let dest = lab.d.join("dest");
    let r = send_one(&srv, &ids, source, m, &dest, &pg, &Arc::default())
        .await
        .unwrap();
    assert_eq!(r.status, 0, "{:?}", r.message);
    assert!(std::fs::read(dest.join("big.bin")).unwrap() == data);
    assert_eq!((r.damaged_blocks, r.files_restarted), (5, 0));
    assert_eq!(counts(&pg), (5, 0));
    // Block 40 is the file's last 5 bytes.
    let again = pg.resent_bytes.load(Ordering::Relaxed);
    assert_eq!(again, 4 * GROUP + 5, "only the damaged blocks went again");
    assert_eq!(lab.events("damaged-block"), 5);
    assert_eq!(lab.events("root-mismatch"), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_of_one_block_is_checked_as_it_arrives_too() {
    let lab = Lab::new("one");
    let data = bytes(300 << 10);
    let (source, m) = folder(&lab, &data);
    let ids = paired_client(&lab.d.join("peers"));
    let srv = lab.server();
    ava1::damage::test::set(Some(Box::new(fault(0, 2))));
    let pg = Arc::new(Progress::default());
    let dest = lab.d.join("dest");
    let r = send_one(&srv, &ids, source, m, &dest, &pg, &Arc::default())
        .await
        .unwrap();
    assert_eq!((r.status, r.damaged_blocks, r.files_restarted), (0, 2, 0));
    assert!(std::fs::read(dest.join("big.bin")).unwrap() == data);
}

/// Damage all over a file is no reason to end the job, as long as every block arrives in the end.
#[tokio::test(flavor = "multi_thread")]
async fn damage_all_over_a_file_does_not_end_the_job() {
    let lab = Lab::new("many");
    let data = bytes(150 * G);
    let (source, m) = folder(&lab, &data);
    let ids = paired_client(&lab.d.join("peers"));
    let srv = lab.server();
    let mut n = 0u32;
    ava1::damage::test::set(Some(Box::new(move |_, _, d| {
        n += 1;
        if n.is_multiple_of(3) {
            let at = d.len() / 2;
            d[at] ^= 1;
        }
    })));
    let pg = Arc::new(Progress::default());
    let dest = lab.d.join("dest");
    let r = send_one(&srv, &ids, source, m, &dest, &pg, &Arc::default())
        .await
        .unwrap();
    assert_eq!((r.status, r.files_restarted), (0, 0), "{:?}", r.message);
    assert!(r.damaged_blocks > 3, "{}", r.damaged_blocks);
    assert!(std::fs::read(dest.join("big.bin")).unwrap() == data);
}

/// A block that never arrives whole ends the job with the reason, and the count goes on over a lost session.
#[tokio::test(flavor = "multi_thread")]
async fn a_block_that_never_arrives_whole_ends_the_upload_over_two_sessions() {
    let lab = Lab::new("never");
    let data = bytes(20 * G);
    let (source, m) = folder(&lab, &data);
    let ids = paired_client(&lab.d.join("peers"));
    let srv = lab.server();
    let pg = Arc::new(Progress::default());
    let dest = lab.d.join("dest");
    let sent = Arc::new(AtomicU32::new(0));
    let cancel = Arc::new(AtomicBool::new(false));
    let (n, stop) = (sent.clone(), cancel.clone());
    ava1::damage::test::set(Some(Box::new(move |_, off, d| {
        let at = 6 * G;
        if (off as usize..off as usize + d.len()).contains(&at) {
            d[at - off as usize] ^= 4;
            if n.fetch_add(1, Ordering::SeqCst) + 1 == 5 {
                stop.store(true, Ordering::SeqCst); // the first session ends in the middle of it
            }
        }
    })));
    let r = send_one(&srv, &ids, source.clone(), m.clone(), &dest, &pg, &cancel).await;
    assert!(matches!(r, Err(SendError::Cancelled)), "{r:?}");
    let first = sent.load(Ordering::SeqCst);
    assert!((5..8).contains(&first), "{first}");
    let t = Instant::now();
    let (source2, m2) = (source.clone(), m.clone());
    let r = until_open(&srv, &ids, &source, &m, &dest, &pg).await;
    let (status, why) = match r {
        Ok(r) => (r.status, r.message.unwrap_or_default()),
        Err(SendError::Refused { status, message }) => (status, message),
        Err(e) => panic!("{e}"),
    };
    assert_eq!(status, gen::ERR_VERIFY, "{why}");
    assert!(why.contains("damaged on the way"), "{why}");
    let all = sent.load(Ordering::SeqCst);
    assert!(all <= 9, "the count started over: {all} sends");
    assert!(t.elapsed() < Duration::from_secs(30));
    assert!(!dest.join("big.bin").exists());
    assert_eq!(
        lab.events("damaged-gave-up"),
        1,
        "the receiver's log says so too"
    );

    // The fault is gone but for one more time: the next try of the same job goes through.
    ava1::damage::test::set(Some(Box::new(fault(6, 1))));
    let r = until_open(&srv, &ids, &source2, &m2, &dest, &pg).await;
    assert_eq!(r.unwrap().status, 0);
    assert!(std::fs::read(dest.join("big.bin")).unwrap() == data);
}

/// The session is cut after a block arrived damaged and before it went again: the resume sends it, and only
/// what else was missing.
#[tokio::test(flavor = "multi_thread")]
async fn an_upload_cut_between_the_damage_and_the_resend_resumes() {
    let lab = Lab::new("cut");
    let data = bytes(30 * G + 9);
    let (source, m) = folder(&lab, &data);
    let ids = paired_client(&lab.d.join("peers"));
    let srv = lab.server();
    let cancel = Arc::new(AtomicBool::new(false));
    let (stop, mut flip, mut seen) = (cancel.clone(), fault(2, 1), 0);
    ava1::damage::test::set(Some(Box::new(move |id, off, d| {
        flip(id, off, d);
        if (off as usize..off as usize + d.len()).contains(&(2 * G)) {
            seen += 1;
            if seen == 2 {
                stop.store(true, Ordering::SeqCst); // it is about to go again
            }
        }
    })));
    let pg = Arc::new(Progress::default());
    let dest = lab.d.join("dest");
    let r = send_one(&srv, &ids, source.clone(), m.clone(), &dest, &pg, &cancel).await;
    assert!(matches!(r, Err(SendError::Cancelled)), "{r:?}");
    let r = until_open(&srv, &ids, &source, &m, &dest, &pg).await;
    let r = r.unwrap();
    assert_eq!((r.status, r.damaged_blocks, r.files_restarted), (0, 1, 0));
    assert!(std::fs::read(dest.join("big.bin")).unwrap() == data);
}

/// A source that gives wrong bytes once, from their first read: what it hashed then was wrong too, so the
/// root of the first pass is. The block is read again (it was also damaged on its way), and the new root counts.
struct Flaky {
    inner: LocalSource,
    reads: Arc<AtomicU32>,
}
struct FlakyFile(Box<dyn ReadAt>, Arc<AtomicU32>);
impl ReadAt for FlakyFile {
    fn read_at(&mut self, off: u64, buf: &mut [u8]) -> std::io::Result<usize> {
        let n = self.0.read_at(off, buf)?;
        let at = 2 * G + 9;
        if (off as usize..off as usize + n).contains(&at)
            && self.1.fetch_add(1, Ordering::SeqCst) == 0
        {
            buf[at - off as usize] ^= 0xff;
        }
        Ok(n)
    }
}
impl Source for Flaky {
    fn open(&self, rel: &str) -> std::io::Result<Box<dyn ReadAt>> {
        Ok(Box::new(FlakyFile(
            self.inner.open(rel)?,
            self.reads.clone(),
        )))
    }
    fn list(&self, rel: &str) -> std::io::Result<Vec<(String, SourceMeta)>> {
        self.inner.list(rel)
    }
    fn stat(&self, rel: &str) -> std::io::Result<SourceMeta> {
        self.inner.stat(rel)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_block_read_differently_the_second_time_gives_the_file_a_new_root() {
    let lab = Lab::new("flaky");
    let data = bytes(5 * G);
    let (_, m) = folder(&lab, &data);
    let ids = paired_client(&lab.d.join("peers"));
    let srv = lab.server();
    ava1::damage::test::set(Some(Box::new(fault(2, 1))));
    let source = Arc::new(Flaky {
        inner: LocalSource::new(lab.d.join("src")),
        reads: Arc::default(),
    });
    let pg = Arc::new(Progress::default());
    let dest = lab.d.join("dest");
    let r = send_one(&srv, &ids, source, m, &dest, &pg, &Arc::default())
        .await
        .unwrap();
    assert_eq!((r.status, r.damaged_blocks, r.files_restarted), (0, 1, 0));
    assert!(std::fs::read(dest.join("big.bin")).unwrap() == data);
}

/// Writes one byte at the start of the file, which gets a new time by it.
fn touch(f: &Path) {
    use std::io::Write;
    let mut f = std::fs::OpenOptions::new().write(true).open(f).unwrap();
    f.write_all(&[0xaa]).unwrap();
}

fn changed(pg: &Progress) -> Vec<String> {
    let set = pg.changed_files.lock().unwrap();
    set.iter().cloned().collect()
}

/// A file that is written to after it was read, and of which a block is then read again, may be a mix of two
/// versions: it is named (SPEC.md §12.9).
#[tokio::test(flavor = "multi_thread")]
async fn a_file_written_to_before_a_block_is_read_again_is_named() {
    let lab = Lab::new("touched");
    let data = bytes(3 * G);
    let (source, m) = folder(&lab, &data);
    let ids = paired_client(&lab.d.join("peers"));
    let srv = lab.server();
    let (mut flip, f) = (fault(1, 1), lab.d.join("src/big.bin"));
    ava1::damage::test::set(Some(Box::new(move |id, off, d| {
        if d.len() == G {
            touch(&f); // the block alone: it is read again, all else was read before
        }
        flip(id, off, d);
    })));
    let pg = Arc::new(Progress::default());
    let dest = lab.d.join("dest");
    let r = send_one(&srv, &ids, source, m, &dest, &pg, &Arc::default())
        .await
        .unwrap();
    assert_eq!((r.status, r.damaged_blocks, r.files_restarted), (0, 1, 0));
    assert_eq!(changed(&pg), ["big.bin"]);
}

/// A relay's source gives its bytes once: it sends no hashes, so nothing asks it for a range.
#[tokio::test(flavor = "multi_thread")]
async fn a_source_that_cannot_read_again_is_checked_at_the_end_as_before() {
    struct Once(LocalSource);
    impl Source for Once {
        fn open(&self, rel: &str) -> std::io::Result<Box<dyn ReadAt>> {
            self.0.open(rel)
        }
        fn list(&self, rel: &str) -> std::io::Result<Vec<(String, SourceMeta)>> {
            self.0.list(rel)
        }
        fn stat(&self, rel: &str) -> std::io::Result<SourceMeta> {
            self.0.stat(rel)
        }
        fn can_reread(&self) -> bool {
            false
        }
    }
    let lab = Lab::new("once");
    let data = bytes(6 * G + 1);
    let (_, m) = folder(&lab, &data);
    let ids = paired_client(&lab.d.join("peers"));
    let srv = lab.server();
    ava1::damage::test::set(Some(Box::new(fault(1, 1))));
    let pg = Arc::new(Progress::default());
    let dest = lab.d.join("dest");
    let source = Arc::new(Once(LocalSource::new(lab.d.join("src"))));
    let r = send_one(&srv, &ids, source, m, &dest, &pg, &Arc::default())
        .await
        .unwrap();
    assert_eq!((r.status, r.damaged_blocks, r.files_restarted), (0, 0, 1));
    assert!(std::fs::read(dest.join("big.bin")).unwrap() == data);
    assert_eq!(lab.events("root-mismatch"), 1, "no longer silent");
}

// ---- a hand-made sender, C receives ----

async fn control(link: &mut JobLink, ty: u8) -> ava1::conn::Frame {
    let t = Instant::now();
    loop {
        assert!(t.elapsed() < Duration::from_secs(30), "no frame {ty:#x}");
        match tokio::time::timeout(Duration::from_secs(30), link.rx.recv())
            .await
            .expect("the receiver said nothing")
            .expect("the session ended")
        {
            Inbound::Control(f) if f.ty == ty => return f,
            Inbound::Control(f) if f.ty == JobDone::TYPE => {
                panic!("the job ended: {:?}", f.decode::<JobDone>().unwrap())
            }
            Inbound::Closed(why) => panic!("closed: {why}"),
            _ => {}
        }
    }
}

struct Hand {
    s: Session,
    link: JobLink,
    lane: ava1::router::LaneTx,
    job: [u8; 16],
    data: Vec<u8>,
    seq: u32,
    /// The file the calls below are about.
    file: u32,
}

/// A job of one file `f0` with `data`, opened by hand and ready for its chunks.
async fn by_hand(srv: &CServer, ids: &Ids, dest: &Path, data: Vec<u8>) -> Hand {
    by_hand_n(srv, ids, dest, data, 1).await
}

/// The same with `n` files, `f0` and on, of the same bytes.
async fn by_hand_n(srv: &CServer, ids: &Ids, dest: &Path, data: Vec<u8>, n: u32) -> Hand {
    let s = connect(&srv.addr(), ids.0.clone(), ids.1.clone(), "rust", calm())
        .await
        .unwrap();
    let job = [0x72u8; 16];
    let mut link = s.job(job);
    link.control
        .send(&JobOpen {
            job_id: job,
            kind: gen::JOB_UPLOAD,
            root: dest.to_str().unwrap().into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let ack: JobOpenAck = control(&mut link, JobOpenAck::TYPE).await.decode().unwrap();
    assert_eq!(ack.status, 0);
    let file = |i| Entry {
        kind: gen::ENTRY_FILE,
        mode: 0o644,
        size: data.len() as u64,
        mtime: 1,
        path: format!("f{i}"),
        root: None,
    };
    let m = Manifest {
        entries: (0..n).map(file).collect(),
    };
    for p in m.pages(job) {
        link.control.send(&p).await.unwrap();
    }
    link.control
        .send(&ManifestEnd {
            job_id: job,
            files: n,
            bytes: m.bytes(),
            manifest_hash: m.hash(),
            first_seq: None,
        })
        .await
        .unwrap();
    control(&mut link, JobMap::TYPE).await;
    let id = link.opener().unwrap().open().await.unwrap();
    let lane = link.lane(id).unwrap();
    Hand {
        s,
        link,
        lane,
        job,
        data,
        seq: 0,
        file: 0,
    }
}

impl Hand {
    /// Blocks `a..b` as one chunk, `flip`ped at one byte of block `flip` after hashing.
    async fn chunk(&mut self, a: usize, b: usize, cvs: bool, flip: Option<usize>) {
        let (from, to) = (a * G, (b * G).min(self.data.len()));
        let mut d = self.data[from..to].to_vec();
        let h = group_hashes(self.data.len() as u64, from as u64, &d).concat();
        if let Some(g) = flip {
            d[(g - a) * G + 50] ^= 2;
        }
        self.raw(from as u64, d, cvs.then_some(h)).await;
    }
    async fn raw(&mut self, offset: u64, data: Vec<u8>, cvs: Option<Vec<u8>>) {
        self.seq += 1;
        let body = Chunk {
            job_id: self.job,
            file_id: self.file,
            offset,
            data,
            cvs,
        }
        .to_bytes()
        .unwrap();
        self.lane
            .tx
            .send_raw(Chunk::TYPE, 0, self.seq, body)
            .await
            .unwrap();
    }
    async fn root(&mut self, root: [u8; 32]) {
        self.link
            .control
            .send(&FileRoot {
                job_id: self.job,
                file_id: self.file,
                root,
            })
            .await
            .unwrap();
    }
    async fn retry(&mut self) -> FileRetry {
        control(&mut self.link, FileRetry::TYPE)
            .await
            .decode()
            .unwrap()
    }
    /// Waits until the receiver says that it has `n` bytes for good.
    async fn durable(&mut self, n: u64) {
        loop {
            let f = control(&mut self.link, gen::Status::TYPE).await;
            if f.decode::<gen::Status>().unwrap().bytes_durable >= n {
                return;
            }
        }
    }
    async fn done(&mut self) -> JobDone {
        loop {
            match tokio::time::timeout(Duration::from_secs(30), self.link.rx.recv())
                .await
                .expect("no JobDone")
                .expect("the session ended")
            {
                Inbound::Control(f) if f.ty == JobDone::TYPE => return f.decode().unwrap(),
                Inbound::Closed(why) => panic!("closed: {why}"),
                _ => {}
            }
        }
    }
}

/// Of a chunk of several blocks only the damaged ones are asked for; a damaged copy of a block that is
/// already here changes nothing and is not asked for.
#[tokio::test(flavor = "multi_thread")]
async fn the_good_blocks_of_a_chunk_are_kept_and_a_damaged_duplicate_is_dropped() {
    let lab = Lab::new("part");
    let ids = paired_client(&lab.d.join("peers"));
    let srv = lab.server();
    let dest = lab.d.join("dest");
    let data = bytes(6 * G + 77);
    let root = *blake3::hash(&data).as_bytes();
    let mut h = by_hand(&srv, &ids, &dest, data.clone()).await;
    h.chunk(0, 4, true, Some(2)).await;
    let r = h.retry().await;
    assert_eq!(
        (r.file_id, r.reason, r.offset, r.len),
        (0, gen::RETRY_VERIFY, Some(2 * GROUP), Some(GROUP))
    );
    h.chunk(0, 2, true, Some(1)).await; // a requeued copy, damaged: blocks 0 and 1 are here
    h.chunk(4, 7, true, Some(6)).await;
    let r = h.retry().await;
    assert_eq!((r.offset, r.len), (Some(6 * GROUP), Some(77)));
    h.root(root).await;
    h.chunk(2, 3, true, None).await;
    h.chunk(6, 7, true, None).await;
    let d = h.done().await;
    assert_eq!(d.status, 0, "{:?}", d.message);
    assert!(std::fs::read(dest.join("f0")).unwrap() == data);
    assert_eq!(lab.events("damaged-block"), 2);
    h.s.close().await;
}

/// The sender of 1.0.26 and before: no hashes in its chunks. The whole file is asked for again, as before, but
/// it is logged now and ends after the third time.
#[tokio::test(flavor = "multi_thread")]
async fn an_older_senders_file_that_never_matches_ends_after_three_times() {
    let lab = Lab::new("old");
    let ids = paired_client(&lab.d.join("peers"));
    let srv = lab.server();
    let data = bytes(3 * G);
    let root = *blake3::hash(&data).as_bytes();
    let mut h = by_hand(&srv, &ids, &lab.d.join("dest"), data).await;
    for n in 1..=3 {
        h.chunk(0, 3, false, Some(1)).await;
        h.root(root).await;
        if n < 3 {
            let r = h.retry().await;
            assert_eq!((r.offset, r.len), (None, None), "it cannot read a range");
        }
    }
    let d = h.done().await;
    assert_eq!(d.status, gen::ERR_VERIFY);
    let why = d.message.unwrap_or_default();
    assert!(why.contains("damaged on the way"), "{why}");
    assert_eq!(lab.events("root-mismatch"), 3);
    assert_eq!(lab.events("damaged-gave-up"), 1);
    h.s.close().await;
}

/// After a range was asked for again the root may be an old one: a mismatch waits for the next root. When that
/// is right the file is done; when none comes the file starts over.
#[tokio::test(flavor = "multi_thread")]
async fn a_root_that_may_be_old_waits_for_the_next_one_but_not_for_ever() {
    let lab = Lab::new("oldroot");
    unsafe { ava1_apply_root_wait_ms = 1500 };
    let ids = paired_client(&lab.d.join("peers"));
    let srv = lab.server();
    let dest = lab.d.join("dest");
    let data = bytes(3 * G);
    let root = *blake3::hash(&data).as_bytes();
    let mut h = by_hand(&srv, &ids, &dest, data.clone()).await;
    // No newer root: the file starts over once the wait is up.
    h.chunk(0, 3, true, Some(1)).await;
    h.retry().await;
    h.root([9; 32]).await;
    h.chunk(1, 2, true, None).await;
    let t = Instant::now();
    let r = h.retry().await;
    assert_eq!((r.offset, r.len), (None, None));
    assert!(
        t.elapsed() >= Duration::from_millis(1200),
        "it did not wait"
    );
    // A newer one in time: done, with nothing sent again.
    h.chunk(0, 3, true, Some(2)).await;
    h.retry().await;
    h.root([9; 32]).await;
    h.chunk(2, 3, true, None).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    h.root(root).await;
    let d = h.done().await;
    assert_eq!(d.status, 0, "{:?}", d.message);
    assert!(std::fs::read(dest.join("f0")).unwrap() == data);
    assert_eq!(lab.events("root-mismatch"), 1);
    h.s.close().await;
}

/// A root of an earlier session that does not match never starts the file over: the sender that comes back sends
/// its own, however long it reads the file for that.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_outlives_the_root_of_a_dropped_session() {
    /// When the session drops: (after the last block?, away for ms, back for ms before the root, node restarts?)
    const CASES: [(bool, u64, u64, bool); 5] = [
        (true, 2000, 0, false),
        (true, 0, 2000, false),
        (false, 0, 2000, false),
        (true, 0, 2000, true),
        (false, 0, 2000, true),
    ];
    for (k, (complete, away, back, restart)) in CASES.into_iter().enumerate() {
        let lab = Lab::new(&format!("rootdrop{k}"));
        unsafe { ava1_apply_root_wait_ms = 1000 };
        let ids = paired_client(&lab.d.join("peers"));
        let mut srv = Some(lab.server());
        let dest = lab.d.join("dest");
        let data = bytes(3 * G);
        let mut h = by_hand(srv.as_ref().unwrap(), &ids, &dest, data.clone()).await;
        h.chunk(0, 3, true, Some(1)).await;
        h.retry().await;
        h.root([9; 32]).await;
        if complete {
            h.chunk(1, 2, true, None).await;
        }
        tokio::time::sleep(Duration::from_millis(600)).await; // the root is in the journal
        if restart && complete {
            h.durable(data.len() as u64).await; // a busy drive takes longer, and nobody here would send the block again
        }
        h.s.close().await;
        if restart {
            drop(srv.take());
            srv = Some(lab.server());
        }
        tokio::time::sleep(Duration::from_millis(away)).await;
        let mut h = by_hand(srv.as_ref().unwrap(), &ids, &dest, data.clone()).await;
        if !complete {
            h.chunk(1, 2, true, None).await;
        }
        tokio::time::sleep(Duration::from_millis(back)).await;
        h.root(*blake3::hash(&data).as_bytes()).await;
        let d = h.done().await;
        assert_eq!(d.status, 0, "{k}: {:?}", d.message);
        assert_eq!(lab.events("root-mismatch"), 0, "{k}: the file started over");
        assert!(std::fs::read(dest.join("f0")).unwrap() == data);
        h.s.close().await;
    }
}

/// The newer root comes while the file is being compared with the older one.
#[tokio::test(flavor = "multi_thread")]
async fn a_newer_root_that_comes_during_the_comparison_is_used() {
    let lab = Lab::new("rootrace");
    let ids = paired_client(&lab.d.join("peers"));
    let srv = lab.server();
    let dest = lab.d.join("dest");
    let data = bytes(3 * G);
    let mut h = by_hand(&srv, &ids, &dest, data.clone()).await;
    h.chunk(0, 3, true, Some(1)).await;
    h.retry().await;
    unsafe { ava1_apply_test_commit_ms = 1500 };
    h.root([9; 32]).await;
    h.chunk(1, 2, true, None).await;
    tokio::time::sleep(Duration::from_millis(700)).await;
    h.root(*blake3::hash(&data).as_bytes()).await;
    let t = Instant::now();
    let d = h.done().await;
    assert_eq!(d.status, 0, "{:?}", d.message);
    assert!(
        t.elapsed() < Duration::from_secs(8),
        "it sat there for {:?}",
        t.elapsed()
    );
    assert_eq!(lab.events("root-mismatch"), 0);
    h.s.close().await;
}

/// Two files wait for a newer root. The second one is being compared once more when the first one's wait ends:
/// its own wait still does.
#[tokio::test(flavor = "multi_thread")]
async fn each_file_that_waits_for_its_root_starts_over_in_its_time() {
    let lab = Lab::new("rootwaits");
    unsafe { ava1_apply_root_wait_ms = 3000 };
    let ids = paired_client(&lab.d.join("peers"));
    let srv = lab.server();
    let dest = lab.d.join("dest");
    let mut h = by_hand_n(&srv, &ids, &dest, bytes(3 * G), 2).await;
    for file in [0, 1] {
        h.file = file;
        h.chunk(0, 3, true, Some(1)).await;
        assert_eq!(h.retry().await.file_id, file);
        h.root([9; 32]).await;
        h.chunk(1, 2, true, None).await;
        let pause = [1500, 1200][file as usize];
        tokio::time::sleep(Duration::from_millis(pause)).await;
    }
    // The first one's wait ends in about 300 ms, while the second one is compared; that one's 1500 ms later.
    unsafe { ava1_apply_test_commit_ms = 900 };
    h.root([8; 32]).await;
    for file in [0, 1] {
        let r = tokio::time::timeout(Duration::from_secs(6), h.retry()).await;
        let r = r.expect("a wait was forgotten");
        assert_eq!((r.file_id, r.offset), (file, None));
    }
    h.s.close().await;
}

/// A sender that answers a range with the whole file does no harm: what is here already is dropped.
#[tokio::test(flavor = "multi_thread")]
async fn a_sender_that_sends_the_whole_file_for_a_range_is_taken() {
    let lab = Lab::new("whole");
    let ids = paired_client(&lab.d.join("peers"));
    let srv = lab.server();
    let dest = lab.d.join("dest");
    let data = bytes(5 * G);
    let root = *blake3::hash(&data).as_bytes();
    let mut h = by_hand(&srv, &ids, &dest, data.clone()).await;
    h.chunk(0, 5, true, Some(3)).await;
    h.root(root).await;
    h.retry().await;
    for g in 0..5 {
        h.chunk(g, g + 1, g % 2 == 0, None).await;
    }
    h.root(root).await;
    assert_eq!(h.done().await.status, 0);
    assert!(std::fs::read(dest.join("f0")).unwrap() == data);
    assert_eq!(lab.events("damaged-block"), 1);
    h.s.close().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chunk_with_the_wrong_number_of_hashes_ends_the_job() {
    let lab = Lab::new("badcvs");
    let ids = paired_client(&lab.d.join("peers"));
    let srv = lab.server();
    let mut h = by_hand(&srv, &ids, &lab.d.join("dest"), bytes(3 * G)).await;
    let d = h.data[..2 * G].to_vec();
    h.raw(0, d, Some(vec![0; 33])).await;
    assert_eq!(h.done().await.status, gen::ERR_PROTOCOL);
    h.s.close().await;
}

// ---- C sends, Rust receives ----

static C_BLOCK: AtomicU32 = AtomicU32::new(0);
static C_TIMES: AtomicU32 = AtomicU32::new(0);
/// Written to when the damaged block goes out again.
static C_TOUCH: Mutex<Option<std::path::PathBuf>> = Mutex::new(None);

extern "C" fn c_fault(_id: u32, off: u64, data: *mut u8, len: usize) {
    let at = C_BLOCK.load(Ordering::SeqCst) as usize * G + 3;
    if len == G {
        if let Some(f) = C_TOUCH.lock().unwrap().take() {
            touch(&f);
        }
    }
    if (off as usize..off as usize + len).contains(&at) && C_TIMES.load(Ordering::SeqCst) > 0 {
        C_TIMES.fetch_sub(1, Ordering::SeqCst);
        unsafe { *data.add(at - off as usize) ^= 0x40 };
    }
}

fn c_damages(block: u32, times: u32) {
    C_BLOCK.store(block, Ordering::SeqCst);
    C_TIMES.store(times, Ordering::SeqCst);
    unsafe { ava1_send_test_damage = Some(c_fault) };
}

async fn fetch(
    lab: &Lab,
    srv: &CServer,
    ids: &Ids,
    ordered: bool,
    credit: u64,
    pg: &Arc<Progress>,
) -> Result<(), SendError> {
    fetch_until(lab, srv, ids, ordered, credit, pg, &Arc::default()).await
}

async fn fetch_until(
    lab: &Lab,
    srv: &CServer,
    ids: &Ids,
    ordered: bool,
    credit: u64,
    pg: &Arc<Progress>,
    cancel: &Arc<AtomicBool>,
) -> Result<(), SendError> {
    let s = connect(&srv.addr(), ids.0.clone(), ids.1.clone(), "rust", calm())
        .await
        .unwrap();
    let mut link = s.job([0x73; 16]);
    let sink = Arc::new(LocalSink::new(lab.d.join("got"), false));
    let o = RecvOptions {
        credit,
        flags: 0,
        jobs_dir: lab.d.join("ejobs"),
        ordered,
        progress: pg.clone(),
        cancel: cancel.clone(),
        progress_deadline: None,
    };
    let flags = if ordered { gen::JF_ORDERED } else { 0 };
    let src = lab.d.join("src");
    let r = tokio::time::timeout(
        Duration::from_secs(120),
        download_job(&mut link, src.to_str().unwrap(), flags, sink, o),
    )
    .await
    .expect("the download hung");
    s.close().await;
    r.map(|_| ())
}

#[tokio::test(flavor = "multi_thread")]
async fn only_the_damaged_block_of_a_download_is_sent_again() {
    ava1_ctest::c_set_read_allowed(true);
    // The first block, one in the middle, the last (short) one; in order with a small window too: there
    // everything after the block waits for it.
    for (n, block, ordered, credit) in [
        (0, 0u32, false, 64u64 << 20),
        (1, 31, false, 64 << 20),
        (2, 90, false, 64 << 20),
        (3, 5, true, 8 << 20),
        (4, 90, true, 64 << 20),
    ] {
        let lab = Lab::new(&format!("down{n}"));
        let data = bytes(90 * G + 1234);
        folder(&lab, &data);
        let ids = paired_client(&lab.d.join("peers"));
        let srv = lab.server();
        c_damages(block, 2);
        let pg = Arc::new(Progress::default());
        let before = srv.sent_chunk_bytes();
        fetch(&lab, &srv, &ids, ordered, credit, &pg).await.unwrap();
        assert!(std::fs::read(lab.d.join("got/big.bin")).unwrap() == data);
        assert_eq!(counts(&pg), (2, 0), "block {block}, ordered {ordered}");
        assert_eq!(lab.events("damaged-block"), 2, "the sender's log");
        // A chunk carries at most 4 MiB; what went again is the block alone, twice.
        let sent = srv.sent_chunk_bytes() - before;
        assert!(sent < data.len() as u64 + 2 * GROUP + (1 << 20), "{sent}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_downloaded_file_written_to_before_a_block_is_read_again_is_named() {
    ava1_ctest::c_set_read_allowed(true);
    let lab = Lab::new("downtouched");
    folder(&lab, &bytes(3 * G));
    let ids = paired_client(&lab.d.join("peers"));
    let srv = lab.server();
    c_damages(1, 1);
    *C_TOUCH.lock().unwrap() = Some(lab.d.join("src/big.bin"));
    let pg = Arc::new(Progress::default());
    fetch(&lab, &srv, &ids, false, 64 << 20, &pg).await.unwrap();
    assert_eq!(counts(&pg), (1, 0));
    assert_eq!(changed(&pg), ["big.bin"]);
    assert_eq!(lab.events("source-changed"), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_small_large_file_of_one_block_downloads_through_damage() {
    ava1_ctest::c_set_read_allowed(true);
    let lab = Lab::new("downone");
    let data = bytes(400 << 10);
    folder(&lab, &data);
    let ids = paired_client(&lab.d.join("peers"));
    let srv = lab.server();
    c_damages(0, 3);
    let pg = Arc::new(Progress::default());
    fetch(&lab, &srv, &ids, false, 64 << 20, &pg).await.unwrap();
    assert!(std::fs::read(lab.d.join("got/big.bin")).unwrap() == data);
    assert_eq!(counts(&pg), (3, 0));
}

/// The receiver's count is its caller's, so a second session goes on with it; once the job has given up, the
/// next try starts anew.
#[tokio::test(flavor = "multi_thread")]
async fn a_block_that_never_arrives_whole_ends_the_download() {
    ava1_ctest::c_set_read_allowed(true);
    let lab = Lab::new("downnever");
    folder(&lab, &bytes(9 * G));
    let ids = paired_client(&lab.d.join("peers"));
    let srv = lab.server();
    c_damages(4, 1000);
    let pg = Arc::new(Progress::default());
    let cancel = Arc::new(AtomicBool::new(false));
    let (p, stop) = (pg.clone(), cancel.clone());
    let watch = tokio::spawn(async move {
        while p.damaged_blocks.load(Ordering::Relaxed) < 3 {
            tokio::time::sleep(Duration::from_micros(50)).await;
        }
        stop.store(true, Ordering::SeqCst);
    });
    let r = fetch_until(&lab, &srv, &ids, false, 64 << 20, &pg, &cancel).await;
    watch.await.unwrap();
    let first = counts(&pg).0;
    if first < 8 {
        assert!(matches!(r, Err(SendError::Cancelled)), "{r:?}");
    } else {
        *pg.damage.lock().unwrap() = Default::default(); // too fast to be cut
        pg.damaged_blocks.store(0, Ordering::Relaxed);
    }
    let e = fetch(&lab, &srv, &ids, false, 64 << 20, &pg)
        .await
        .unwrap_err();
    let SendError::Refused { status, message } = &e else {
        panic!("{e}")
    };
    assert_eq!(*status, gen::ERR_VERIFY);
    assert!(message.contains("big.bin") && message.contains("damaged on the way 8 times"));
    assert_eq!(counts(&pg), (8, 0));
    C_TIMES.store(1, Ordering::SeqCst);
    fetch(&lab, &srv, &ids, false, 64 << 20, &pg).await.unwrap();
    assert_eq!(counts(&pg), (9, 0));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_download_cut_after_the_damage_resumes() {
    ava1_ctest::c_set_read_allowed(true);
    let lab = Lab::new("downcut");
    let data = bytes(60 * G);
    folder(&lab, &data);
    let ids = paired_client(&lab.d.join("peers"));
    let srv = lab.server();
    c_damages(1, 1);
    let pg = Arc::new(Progress::default());
    let cancel = Arc::new(AtomicBool::new(false));
    let (p, stop) = (pg.clone(), cancel.clone());
    let watch = tokio::spawn(async move {
        while p.damaged_blocks.load(Ordering::Relaxed) == 0 {
            tokio::time::sleep(Duration::from_micros(50)).await;
        }
        stop.store(true, Ordering::SeqCst);
    });
    let r = fetch_until(&lab, &srv, &ids, false, 64 << 20, &pg, &cancel).await;
    watch.await.unwrap();
    assert!(matches!(r, Err(SendError::Cancelled)), "{r:?}");
    fetch(&lab, &srv, &ids, false, 64 << 20, &pg).await.unwrap();
    assert!(std::fs::read(lab.d.join("got/big.bin")).unwrap() == data);
    assert_eq!(counts(&pg), (1, 0));
}

/// The C sender against a range its file does not have: the session goes, as for a file id past the manifest.
#[tokio::test(flavor = "multi_thread")]
async fn a_range_outside_the_file_closes_the_c_senders_session() {
    ava1_ctest::c_set_read_allowed(true);
    for (n, (off, len)) in [
        (Some(GROUP), None),
        (Some(5), Some(GROUP)),
        (Some(GROUP), Some(5)),
        (Some(18 * GROUP), Some(GROUP)),
        (Some(0), Some(u64::MAX)),
        (Some(0), Some(17 * GROUP)),
        (Some(0), Some(0)),
    ]
    .into_iter()
    .enumerate()
    {
        let lab = Lab::new(&format!("badrange{n}"));
        folder(&lab, &bytes(18 * G));
        let ids = paired_client(&lab.d.join("peers"));
        let srv = lab.server();
        let s = connect(&srv.addr(), ids.0.clone(), ids.1.clone(), "rust", calm())
            .await
            .unwrap();
        let job = [0x74; 16];
        let mut link = s.job(job);
        link.control
            .send(&JobOpen {
                job_id: job,
                kind: gen::JOB_DOWNLOAD,
                root: lab.d.join("src").to_str().unwrap().into(),
                credit: Some(64 << 20),
                ..Default::default()
            })
            .await
            .unwrap();
        control(&mut link, ManifestEnd::TYPE).await;
        link.control
            .send(&FileRetry {
                job_id: job,
                file_id: 0,
                reason: gen::RETRY_VERIFY,
                offset: off,
                len,
            })
            .await
            .unwrap();
        let t = Instant::now();
        while !s.is_closed() {
            assert!(t.elapsed() < Duration::from_secs(10), "{off:?} {len:?}");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}
