#![cfg(unix)]
//! The C node as the sender of a download, and what it says to a sender while it works: a source that changes, vanishes or
//! cannot be read under it, hashes it keeps between sessions, drives and links that are slow.
mod common;
#[path = "common/sending.rs"]
mod sending;

use std::ffi::{c_char, c_int, CString};
use std::path::Path;
use std::sync::atomic::{AtomicU32, Ordering};
#[cfg(target_os = "linux")]
use std::sync::Mutex;
use std::time::{Duration, Instant, SystemTime};

use ava1::gen::{self, FileRoot, JobCancel, JobDone, JobMap, JobOpen, JobOpenAck, ManifestEnd};
use ava1::manifest::{Entry, Manifest};
use ava1::router::{Inbound, JobLink};
use ava1::session::Session;
use ava1::wire::{FrameMessage, Message};
use ava1_chaos::ChaosConfig;
use sending::*;

const MIB: usize = 1 << 20;

/// The download `job` of `root`, opened by hand.
async fn opened(s: &Session, job: [u8; 16], root: &Path) -> (JobLink, JobOpenAck) {
    let mut link = s.job(job);
    link.control.send(&open_of(job, root)).await.unwrap();
    let ack = control_of(&mut link, JobOpenAck::TYPE)
        .await
        .decode()
        .unwrap();
    (link, ack)
}

/// The receiver's map: it has these bytes of file 0.
fn has(job: [u8; 16], bytes: usize) -> JobMap {
    let first = gen::FileRange {
        file_id: 0,
        offset: 0,
        len: bytes as u64,
    };
    JobMap {
        job_id: job,
        last: 1,
        partial: if bytes > 0 { vec![first] } else { vec![] },
        ..Default::default()
    }
}

type Damage = extern "C" fn(id: u32, off: u64, data: *mut u8, len: usize);
extern "C" {
    static mut ava1_send_test_damage: Option<Damage>;
    fn mkfifo(path: *const c_char, mode: u32) -> c_int;
}

/// What the node sends goes through `f` first; until it is dropped.
struct Damaged;
impl Damaged {
    fn by(f: Damage) -> Self {
        unsafe { ava1_send_test_damage = Some(f) };
        Self
    }
}
impl Drop for Damaged {
    fn drop(&mut self) {
        unsafe { ava1_send_test_damage = None };
    }
}

// ---- hashes kept between sessions --------------------------------------------------------

/// The node keeps the hashes of a large file for the next session. Between the two the file was written to, and its size and
/// date stayed (a Switch's save data has no date). The old hashes agreed with what the receiver had of the old version: a mix
/// of the two was reported as good.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_replaced_between_two_sessions_is_never_mixed() {
    let c = Console::start("send-mix");
    let f = c.d.join("save.img");
    let put = |bytes: &[u8]| {
        std::fs::write(&f, bytes).unwrap();
        let f = std::fs::File::options().write(true).open(&f).unwrap();
        f.set_modified(SystemTime::UNIX_EPOCH).unwrap();
    };
    let mut bytes = bytes_of(1, 1, 10 * MIB);
    put(&bytes);
    let job = [0x51; 16];
    for had in [0, 9 * MIB] {
        let s = c.session().await;
        s.job(job).opener().unwrap().open().await.unwrap();
        let (mut link, _) = opened(&s, job, &f).await;
        control_of(&mut link, ManifestEnd::TYPE).await;
        link.control.send(&has(job, had)).await.unwrap();
        let root: FileRoot = control_of(&mut link, FileRoot::TYPE)
            .await
            .decode()
            .unwrap();
        assert!(
            root.root == *blake3::hash(&bytes).as_bytes(),
            "the root is not of what the file is now (the receiver had {had} bytes)"
        );
        s.close().await;
        // Not in the first block, the last, or the middle: those are looked at again in any case.
        bytes[2 * MIB..3 * MIB].fill(0xEE);
        put(&bytes);
    }
}

// ---- listing the folder ------------------------------------------------------------------

/// `readdir` of the folder with this name fails after 20 entries, as on a drive with a bad block.
#[cfg(target_os = "linux")]
static UNREADABLE: Mutex<Option<String>> = Mutex::new(None);

/// The C library's own one; Rust's standard library calls `readdir64`.
#[cfg(target_os = "linux")]
#[no_mangle]
unsafe extern "C" fn readdir(d: *mut std::ffi::c_void) -> *mut std::ffi::c_void {
    use std::ffi::c_void;
    extern "C" {
        fn dlsym(handle: *mut c_void, name: *const c_char) -> *mut c_void;
        fn dirfd(d: *mut c_void) -> c_int;
        fn __errno_location() -> *mut c_int;
    }
    static SEEN: AtomicU32 = AtomicU32::new(0);
    let bad = UNREADABLE.lock().unwrap().clone();
    if let Some(name) = bad {
        let at = std::fs::read_link(format!("/proc/self/fd/{}", dirfd(d))).unwrap_or_default();
        if at.ends_with(&name) && SEEN.fetch_add(1, Ordering::SeqCst) >= 20 {
            *__errno_location() = 5; // EIO
            return std::ptr::null_mut();
        }
    }
    let next = dlsym(-1isize as *mut c_void, c"readdir".as_ptr()); // RTLD_NEXT
    let real: unsafe extern "C" fn(*mut c_void) -> *mut c_void = std::mem::transmute(next);
    real(d)
}

/// An error in the middle of a folder was taken for its end: the list lacked the rest, and the download of a failing drive,
/// a backup above all, ended well without it.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread")]
async fn a_folder_that_cannot_be_read_to_its_end_is_not_sent_as_whole() {
    let c = Console::start("send-eio");
    let src = c.d.join("console");
    for sub in ["a", "b", "c"] {
        numbered(&src.join(sub), 50, 10);
    }
    let s = c.session().await;
    *UNREADABLE.lock().unwrap() = Some("console/b".into());
    let (_link, ack) = opened(&s, [0x52; 16], &src).await;
    *UNREADABLE.lock().unwrap() = None;
    assert_eq!(ack.status, gen::ERR_IO, "{:?}", ack.message);
}

/// A program makes and deletes temporary files in a folder that is listed. One that is gone when the listing comes to it
/// refused the whole download.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_deleted_while_its_folder_is_listed_is_left_out() {
    let c = Console::start("send-deleted");
    let src = c.d.join("console");
    numbered(&src, 500, 10);
    c.srv.knob("walks", 0);
    c.srv.knob("walk_gap_ms", 100); // before the folder is opened and after every 64 files
    let s = c.session().await;
    let (mut link, ack) = tokio::join!(async { opened(&s, [0x53; 16], &src).await }, async {
        until("the node lists the folder", || c.srv.walks() == 1).await;
        tokio::time::sleep(Duration::from_millis(150)).await; // it has the names, and has looked at few files
        for i in 0..300 {
            std::fs::remove_file(src.join(format!("f{i:05}"))).unwrap();
        }
    })
    .0;
    assert_eq!(ack.status, gen::STATUS_OK, "{:?}", ack.message);
    let end: ManifestEnd = control_of(&mut link, ManifestEnd::TYPE)
        .await
        .decode()
        .unwrap();
    assert!((200..=500).contains(&end.files), "{} files", end.files);
}

/// But a folder that is moved away, or whose drive is pulled out, while it is listed is no smaller one: a list of what the
/// node had come to was sent as the whole, and a receiver that had those files already ended well without the others.
#[tokio::test(flavor = "multi_thread")]
async fn a_folder_moved_away_while_it_is_listed_is_an_error() {
    let c = Console::start("send-moved");
    let src = c.d.join("console");
    for k in 0..20 {
        numbered(&src.join(format!("sub{k}")), 30, 10);
    }
    c.srv.knob("walks", 0);
    c.srv.knob("walk_gap_ms", 60);
    let s = c.session().await;
    let (mut link, ack) = tokio::join!(async { opened(&s, [0x54; 16], &src).await }, async {
        until("the node lists the folder", || c.srv.walks() == 1).await;
        tokio::time::sleep(Duration::from_millis(150)).await;
        std::fs::rename(&src, c.d.join("elsewhere")).unwrap();
    })
    .0;
    if ack.status == gen::STATUS_OK {
        // (On a very slow computer it was through before.)
        let end: ManifestEnd = control_of(&mut link, ManifestEnd::TYPE)
            .await
            .decode()
            .unwrap();
        assert_eq!(end.files, 600, "a part of the folder is sent as the whole");
    } else {
        assert_eq!(ack.status, gen::ERR_IO, "{:?}", ack.message);
    }
}

// ---- reading the files -------------------------------------------------------------------

/// A drive takes seconds to answer a read (it spins up, it repeats a bad block), and the download that reads it is opened
/// again. Every other download had to wait for that read before it could open.
#[tokio::test(flavor = "multi_thread")]
async fn a_drive_that_does_not_answer_holds_up_only_its_own_download() {
    let c = Console::start("send-drive");
    let (slow, good) = (c.d.join("slow"), c.d.join("good"));
    numbered(&slow, 3, 10);
    numbered(&good, 3, 10);
    let s = c.session().await;
    c.srv.knob("read_gap_ms", 3000);
    let job = [0x55; 16];
    let (mut link, _) = opened(&s, job, &slow).await;
    control_of(&mut link, ManifestEnd::TYPE).await;
    link.control.send(&has(job, 0)).await.unwrap();
    until("the node reads", || c.srv.small_reads() > 0).await;
    let reading = Instant::now();
    link.control.send(&open_of(job, &slow)).await.unwrap(); // ends the first one, which waits for the drive
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (_other, ack) = opened(&s, [0x56; 16], &good).await;
    c.srv.knob("read_gap_ms", 0);
    assert_eq!(ack.status, gen::STATUS_OK, "{:?}", ack.message);
    assert!(
        reading.elapsed() < Duration::from_millis(2500),
        "it waited for the other one's drive"
    );
}

/// What was a file when it was listed is a pipe when it is read: the node waited in `open()` for somebody to write to it,
/// for good. The job could not be cancelled any more, nor the node stopped.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_became_a_pipe_ends_its_download() {
    let c = Console::start("send-pipe");
    let src = c.d.join("console");
    numbered(&src, 3, 10);
    let s = c.session().await;
    let job = [0x57; 16];
    let (mut link, _) = opened(&s, job, &src).await;
    control_of(&mut link, ManifestEnd::TYPE).await;
    let pipe = src.join("f00001");
    std::fs::remove_file(&pipe).unwrap();
    let path = CString::new(pipe.to_str().unwrap()).unwrap();
    assert_eq!(unsafe { mkfifo(path.as_ptr(), 0o644) }, 0);
    link.control.send(&has(job, 0)).await.unwrap();
    let end = control_of(&mut link, JobCancel::TYPE);
    let end = tokio::time::timeout(Duration::from_secs(15), end).await;
    // Should it wait there, this lets it go, and the node can stop.
    let _writer = std::fs::File::options().read(true).write(true).open(&pipe);
    let end: JobCancel = end.expect("the node waits in open()").decode().unwrap();
    assert_eq!(end.reason, gen::ERR_IO);
}

static DAMAGE_LEFT: AtomicU32 = AtomicU32::new(0);
extern "C" fn damage_the_small_one(_: u32, _: u64, data: *mut u8, len: usize) {
    if len == 100 && DAMAGE_LEFT.swap(0, Ordering::SeqCst) > 0 {
        unsafe { *data.add(7) ^= 0x10 };
    }
}

/// A download that needs its files in order (into an archive) holds all that comes after a missing one. A small file that
/// arrived damaged once was read again only after everything else: past four windows the receiver gave up.
#[tokio::test(flavor = "multi_thread")]
async fn a_small_file_that_arrives_damaged_does_not_end_an_ordered_download() {
    let c = Console::start("send-ordered");
    let (src, to) = (c.d.join("console"), c.d.join("got"));
    std::fs::create_dir_all(&src).unwrap();
    std::fs::write(src.join("a"), [5u8; 100]).unwrap();
    std::fs::write(src.join("b"), vec![6u8; 48 * MIB]).unwrap();
    DAMAGE_LEFT.store(1, Ordering::SeqCst);
    let _damaged = Damaged::by(damage_the_small_one);
    let mut o = receive(&c.d);
    (o.credit, o.ordered, o.flags) = (8 << 20, true, gen::JF_ORDERED);
    let s = c.session().await;
    let r = fetch(&mut s.job([0x5b; 16]), &src, &to, o).await;
    assert_eq!(DAMAGE_LEFT.load(Ordering::SeqCst), 0, "nothing was damaged");
    assert_eq!(r.unwrap().files, 2);
    assert_eq!(std::fs::read(to.join("a")).unwrap(), [5u8; 100]);
}

// ---- the node as the receiver, as its sender sees it -------------------------------------

/// Opens an upload of one file by hand and sends its list.
async fn upload(s: &Session, job: [u8; 16], to: &Path, policy: u8, size: u64) -> JobLink {
    let mut link = s.job(job);
    let open = JobOpen {
        job_id: job,
        kind: gen::JOB_UPLOAD,
        policy,
        root: to.to_str().unwrap().into(),
        ..Default::default()
    };
    link.control.send(&open).await.unwrap();
    let ack: JobOpenAck = control_of(&mut link, JobOpenAck::TYPE)
        .await
        .decode()
        .unwrap();
    assert_eq!(ack.status, gen::STATUS_OK, "{:?}", ack.message);
    let m = Manifest {
        entries: vec![Entry {
            kind: gen::ENTRY_FILE,
            mode: 0o644,
            size,
            mtime: 1_700_000_000,
            path: "big".into(),
            root: (policy == gen::POLICY_VERIFY).then_some([9; 32]),
        }],
    };
    for p in m.pages(job) {
        link.control.send(&p).await.unwrap();
    }
    let end = ManifestEnd {
        job_id: job,
        files: m.files(),
        bytes: m.bytes(),
        manifest_hash: m.hash(),
        first_seq: None,
    };
    link.control.send(&end).await.unwrap();
    link
}

/// The node hashes a large file that it has already before it answers what it lacks. It said nothing meanwhile, and a sender
/// gives a receiver up that is silent for ten minutes: 60 GB on a USB drive.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_reads_what_it_has_says_that_it_works() {
    let c = Console::start("send-verify");
    let (to, size) = (c.d.join("dest"), 1 << 30);
    std::fs::create_dir_all(&to).unwrap();
    let f = std::fs::File::create(to.join("big")).unwrap();
    f.set_len(size).unwrap(); // no blocks on the drive
    let s = c.session().await;
    let mut link = upload(&s, [0x5c; 16], &to, gen::POLICY_VERIFY, size).await;
    let (t, mut said) = (Instant::now(), 0);
    loop {
        match tokio::time::timeout(LIMIT, link.rx.recv()).await {
            Ok(Some(Inbound::Control(f))) if f.ty == JobMap::TYPE => break,
            Ok(Some(Inbound::Control(f))) => said += u32::from(f.ty == gen::Status::TYPE),
            Ok(Some(Inbound::Closed(why))) => panic!("{why}"),
            Ok(Some(_)) => {}
            _ => panic!("no map"),
        }
    }
    let took = t.elapsed();
    assert!(
        said > 0 || took < Duration::from_millis(900),
        "not a word in {took:?}"
    );
}

/// Over a slow link one frame takes longer to arrive than the node waits for data. It counted whole frames only, and ended
/// an upload as stalled whose bytes came all the time.
#[tokio::test(flavor = "multi_thread")]
async fn a_frame_that_is_still_arriving_is_progress() {
    let c = Console::start("send-slow");
    let job = [0x5d; 16];
    c.srv.knob("progress_ms", 1500);
    let proxy = c
        .proxy(ChaosConfig {
            bytes_per_sec: Some(1400 << 10),
            ..Default::default()
        })
        .await;
    let s = c.session_at(&proxy.addr.to_string()).await;
    let to = c.d.join("dest");
    let mut link = upload(&s, job, &to, gen::POLICY_REPLACE, 4 << 20).await;
    control_of(&mut link, JobMap::TYPE).await;
    let lane = link.opener().unwrap().open().await.unwrap();
    let data = vec![3u8; 4 * MIB]; // three seconds
    let root = FileRoot {
        job_id: job,
        file_id: 0,
        root: *blake3::hash(&data).as_bytes(),
    };
    let chunk = gen::Chunk {
        job_id: job,
        file_id: 0,
        offset: 0,
        data,
        cvs: None,
    };
    let tx = link.lane(lane).unwrap().tx;
    tx.send_raw(gen::Chunk::TYPE, 0, 1, chunk.to_bytes().unwrap())
        .await
        .unwrap();
    link.control.send(&root).await.unwrap();
    let done: JobDone = control_of(&mut link, JobDone::TYPE).await.decode().unwrap();
    assert_eq!(done.status, gen::STATUS_OK, "{:?}", done.message);
}
