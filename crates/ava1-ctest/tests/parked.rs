#![cfg(unix)]
//! Unfinished uploads on the C node (SPEC.md §7.1.2, §11.5): `job.parked` lists an upload to the
//! device that opened it alone, `job.discard` deletes it, and a resume under `JF_REVERIFY` from
//! another copy of the source keeps only the progress that copy matches.
mod common;

use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ava1::gen::{self, ParkedJob};
use ava1::keys::Identity;
use ava1::manifest::{self, Manifest};
use ava1::peers::PeerStore;
use ava1::send::{send_job, Progress, SendError, SendOptions, SendReport};
use ava1::session::{connect, Session};
use ava1::source::LocalSource;
use ava1_ctest::CServer;
use common::*;

const MIB: usize = 1 << 20;

fn fill(p: &Path, len: usize, seed: u8) {
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    std::fs::write(
        p,
        (0..len)
            .map(|k| (k.wrapping_mul(31) ^ (k >> 11)) as u8 ^ seed)
            .collect::<Vec<u8>>(),
    )
    .unwrap();
}

/// A tree with small files, a few mid-sized ones and one big one at the end of the manifest.
fn tree(src: &Path) {
    for i in 0..24 {
        fill(
            &src.join(format!("a/small{i:02}.bin")),
            3000 + i * 7,
            i as u8,
        );
    }
    for i in 0..4 {
        fill(
            &src.join(format!("b/mid{i}.bin")),
            2 * MIB + i,
            0x40 + i as u8,
        );
    }
    fill(&src.join("z/big.bin"), 96 * MIB, 0x77);
}

fn walk(src: &Path) -> Manifest {
    manifest::walk(&LocalSource::new(src.to_path_buf()), &|_: &str| false).unwrap()
}

/// Every file's BLAKE3 root in the manifest (`POLICY_VERIFY`, SPEC.md §11.4).
fn with_roots(src: &Path, mut m: Manifest) -> Manifest {
    for e in m.entries.iter_mut().filter(|e| e.kind == gen::ENTRY_FILE) {
        e.root = Some(*blake3::hash(&std::fs::read(src.join(&e.path)).unwrap()).as_bytes());
    }
    m
}

async fn session(addr: &str, me: Arc<Identity>, peers: Arc<Mutex<PeerStore>>) -> Session {
    connect(addr, me, peers, "rust", calm()).await.unwrap()
}

/// One attempt of an upload: stopped (the sender's own cancel) once `stop_at` bytes are durable, or
/// run to the end when `stop_at` is `None`.
async fn send_once(
    s: &Session,
    job: [u8; 16],
    m: Manifest,
    src: &Path,
    setup: impl FnOnce(&mut SendOptions),
    stop_at: Option<u64>,
) -> (Result<SendReport, SendError>, Arc<Progress>) {
    let progress = Arc::new(Progress::default());
    let mut o = SendOptions::upload("");
    o.progress = progress.clone();
    setup(&mut o);
    let cancel = o.cancel.clone();
    let mut link = s.job(job);
    let watch = {
        let (pg, cancel) = (progress.clone(), cancel.clone());
        tokio::spawn(async move {
            let Some(at) = stop_at else { return };
            while pg.bytes_durable.load(Ordering::Relaxed) < at {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            cancel.store(true, Ordering::Relaxed);
        })
    };
    let r = tokio::time::timeout(
        Duration::from_secs(120),
        send_job(
            &mut link,
            Arc::new(m),
            Arc::new(LocalSource::new(src.to_path_buf())),
            o,
        ),
    )
    .await
    .expect("the upload did not end");
    watch.abort();
    (r, progress)
}

async fn parked(s: &Session) -> Vec<ParkedJob> {
    ava1::parked::list(s)
        .await
        .unwrap()
        .expect("the node serves job.parked")
}

/// A second device the C node knows, paired like `paired_client`.
fn second_client(peers_file: &Path) -> (Arc<Identity>, Arc<Mutex<PeerStore>>) {
    paired_client(peers_file)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stopped_upload_is_listed_to_its_device_alone_and_discard_removes_it() {
    let d = dir("parked-list");
    let src = d.join("src");
    tree(&src);
    let peers = d.join("peers");
    let (me, mine) = paired_client(&peers);
    let (other, others) = second_client(&peers);
    // A slow disk, so the stop lands with the big file part-way.
    let srv = CServer::start_data(SECRET, &peers, &d.join("jobs"), 200, 2000, 2000, 1500);
    let root = d.join("dest");
    let job = [0x31; 16];
    let m = walk(&src);
    let (total_files, total_bytes, shape) = (m.files(), m.bytes(), m.shape());
    {
        let s = session(&srv.addr(), me.clone(), mine.clone()).await;
        assert!(ava1::parked::supported(&s));
        assert!(
            parked(&s).await.is_empty(),
            "nothing is listed before any upload"
        );
        let root_s = root.to_str().unwrap().to_string();
        let (r, pg) = send_once(&s, job, m, &src, |o| o.root = root_s, Some(12 * MIB as u64)).await;
        assert!(
            matches!(r, Err(SendError::Cancelled)),
            "the upload stopped part-way: {:?}",
            r.map(|r| r.status)
        );
        assert!(pg.bytes_durable.load(Ordering::Relaxed) < total_bytes);
        s.close().await;
    }
    let s = session(&srv.addr(), me.clone(), mine.clone()).await;
    let list = parked(&s).await;
    assert_eq!(list.len(), 1, "the stopped upload is listed");
    let p = &list[0];
    assert_eq!(p.job_id, job);
    assert_eq!(p.root, root.to_str().unwrap());
    assert_eq!((p.files_total, p.bytes_total), (total_files, total_bytes));
    assert!(
        p.bytes_done > 0 && p.bytes_done < total_bytes,
        "{} of {total_bytes}",
        p.bytes_done
    );
    assert!(p.files_done < total_files);
    assert_eq!(p.staged & 1, 1, "a new folder is staged");
    assert_eq!(p.running, 0);
    assert_eq!(p.shape, shape, "the node's shape is the sender's");
    assert!(d.join("dest.ava-part").exists());

    // Another paired device is told nothing of it, and cannot delete it.
    let so = session(&srv.addr(), other, others).await;
    assert!(
        parked(&so).await.is_empty(),
        "another device does not see the job"
    );
    match ava1::parked::discard(&so, job).await {
        Err(ava1::Ava1Error::Refused { code, .. }) => assert_eq!(code, gen::ERR_UNKNOWN_JOB),
        other => panic!("another device's discard: {other:?}"),
    }
    assert_eq!(parked(&s).await.len(), 1);

    // Its own device deletes it: the journal and the staged copy go.
    let mut tries = 0;
    loop {
        match ava1::parked::discard(&s, job).await {
            Ok(()) => break,
            Err(ava1::Ava1Error::Refused { code, .. }) if code == gen::ERR_BUSY && tries < 100 => {
                tries += 1;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(e) => panic!("discard: {e}"),
        }
    }
    assert!(parked(&s).await.is_empty());
    assert!(!d.join("dest.ava-part").exists(), "the staged copy is gone");
    assert!(!root.exists(), "the lock folder is gone");
    assert!(
        std::fs::read_dir(d.join("jobs")).unwrap().next().is_none(),
        "the job directory is gone"
    );
}

/// Stops an upload of `tree` part-way, then takes it up from a copy in another folder (new mtimes)
/// with one small and one mid-sized file changed in place, and the big file changed too when
/// `change_big`. Returns (bytes durable before, bytes the resume sent, total bytes).
async fn resume_from_a_copy(tag: &str, change_big: bool) -> (u64, u64, u64) {
    let d = dir(tag);
    let src = d.join("src");
    tree(&src);
    let peers = d.join("peers");
    let (me, mine) = paired_client(&peers);
    let srv = CServer::start_data(SECRET, &peers, &d.join("jobs"), 200, 2000, 2000, 1500);
    let root = d.join("dest");
    let root_s = root.to_str().unwrap().to_string();
    let job = [0x32; 16];
    let m = walk(&src);
    let total = m.bytes();
    {
        let s = session(&srv.addr(), me.clone(), mine.clone()).await;
        let r = root_s.clone();
        let (r, _) = send_once(&s, job, m, &src, |o| o.root = r, Some(20 * MIB as u64)).await;
        assert!(matches!(r, Err(SendError::Cancelled)));
        s.close().await;
    }

    let src2 = d.join("elsewhere");
    copy_dir(&src, &src2);
    fill(&src2.join("a/small03.bin"), 3000 + 3 * 7, 0xEE);
    fill(&src2.join("b/mid1.bin"), 2 * MIB + 1, 0xEE);
    if change_big {
        use std::io::{Seek, SeekFrom, Write};
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .open(src2.join("z/big.bin"))
            .unwrap();
        f.seek(SeekFrom::Start(0)).unwrap();
        f.write_all(&vec![0xEE; MIB]).unwrap();
    }
    let later = std::time::SystemTime::now() + Duration::from_secs(3600);
    for p in ["a/small00.bin", "b/mid0.bin", "z/big.bin"] {
        std::fs::File::options()
            .write(true)
            .open(src2.join(p))
            .unwrap()
            .set_modified(later)
            .unwrap();
    }

    let s = session(&srv.addr(), me.clone(), mine.clone()).await;
    let list = parked(&s).await;
    assert_eq!(list.len(), 1);
    let p = list[0].clone();
    let done_before = p.bytes_done;
    assert!(done_before > 0 && done_before < total);
    let m2 = with_roots(&src2, walk(&src2));
    assert_eq!(m2.shape(), p.shape, "same paths and sizes: the same shape");

    // Without the verify policy the flag is refused.
    {
        let r = root_s.clone();
        let flags = p.flags | gen::JF_REVERIFY;
        let (r, _) = send_once(
            &s,
            job,
            m2.clone(),
            &src2,
            |o| {
                o.root = r;
                o.flags = flags;
            },
            None,
        )
        .await;
        match r {
            Err(SendError::Refused { status, .. }) => assert_eq!(status, gen::ERR_PROTOCOL),
            other => panic!("JF_REVERIFY under replace: {:?}", other.map(|r| r.status)),
        }
    }

    let r = root_s.clone();
    let flags = p.flags | gen::JF_REVERIFY;
    let (r, pg) = send_once(
        &s,
        job,
        m2,
        &src2,
        |o| {
            o.root = r;
            o.flags = flags;
            o.policy = gen::POLICY_VERIFY;
        },
        None,
    )
    .await;
    let r = r.expect("the resumed upload");
    assert_eq!(r.status, gen::STATUS_OK, "{:?}", r.message);
    assert!(
        same_tree(&src2, &root),
        "the destination is the new folder, byte for byte"
    );
    assert!(
        parked(&s).await.is_empty(),
        "a finished upload is not listed"
    );
    (done_before, pg.bytes_sent.load(Ordering::Relaxed), total)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_resume_from_another_folder_keeps_what_matches_and_sends_the_changed_files_again() {
    let (done_before, sent, total) = resume_from_a_copy("parked-reverify", false).await;
    // Kept: everything durable before except the two changed files (3 KB and 2 MiB), which went
    // again. A resume that kept nothing would send the whole job.
    let bound = total - done_before + 4 * MIB as u64;
    eprintln!("REVERIFY kept: durable before {done_before}, resume sent {sent}, total {total}, bound {bound}");
    assert!(
        sent <= bound,
        "sent {sent}, bound {bound} (durable before {done_before} of {total}): progress was not kept"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_changed_part_written_file_is_sent_again_whole_never_spliced() {
    // The big file was part-way and its first MiB differs in the copy: its old bytes are found at
    // the commit (the root does not match) and it is sent again whole. `resume_from_a_copy`
    // checks the destination byte for byte.
    let (_, sent, total) = resume_from_a_copy("parked-reverify-big", true).await;
    assert!(sent > 0 && total > 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_journal_names_its_opener_and_an_old_journal_is_not_listed() {
    let d = dir("parked-owner");
    let src = d.join("src");
    for i in 0..8 {
        fill(&src.join(format!("f{i}.bin")), 1000 + i, i as u8);
    }
    let peers = d.join("peers");
    let (me, mine) = paired_client(&peers);
    let srv = CServer::start_data(SECRET, &peers, &d.join("jobs"), 200, 2000, 2000, 0);
    let s = session(&srv.addr(), me.clone(), mine.clone()).await;
    let root = d.join("dest");
    let r = root.to_str().unwrap().to_string();
    let (rep, _) = send_once(&s, [0x33; 16], walk(&src), &src, |o| o.root = r, None).await;
    assert_eq!(rep.unwrap().status, gen::STATUS_OK);
    // The journal's first record is a JnlOpen naming this device.
    let jd = d.join("jobs").join(ava1::hex::encode(&[0x33; 16]));
    let b = std::fs::read(jd.join("journal")).unwrap();
    let len = u32::from_le_bytes(b[8..12].try_into().unwrap()) as usize;
    assert_eq!(b[12], 1, "the first record is the Open");
    let o = <gen::JnlOpen as ava1::wire::Message>::decode(&b[13..12 + len]).unwrap();
    assert_eq!(o.owner, Some(me.public()));
    assert!(
        parked(&s).await.is_empty(),
        "a finished upload is not listed"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_taken_over_by_another_device_is_listed_to_the_new_one_alone() {
    // Device A stops an upload; device B takes it up (#444) and stops too. The journal names B from
    // then on: A neither sees the job nor can discard B's progress.
    let d = dir("parked-takeover");
    let src = d.join("src");
    tree(&src);
    let peers = d.join("peers");
    let (a, a_peers) = paired_client(&peers);
    let (b, b_peers) = second_client(&peers);
    let srv = CServer::start_data(SECRET, &peers, &d.join("jobs"), 200, 2000, 2000, 1500);
    let root_s = d.join("dest").to_str().unwrap().to_string();
    let job = [0x33; 16];
    {
        let s = session(&srv.addr(), a.clone(), a_peers.clone()).await;
        let r = root_s.clone();
        let (r, _) = send_once(
            &s,
            job,
            walk(&src),
            &src,
            |o| o.root = r,
            Some(8 * MIB as u64),
        )
        .await;
        assert!(matches!(r, Err(SendError::Cancelled)));
        s.close().await;
    }
    let sb = session(&srv.addr(), b.clone(), b_peers.clone()).await;
    {
        let mut tries = 0;
        loop {
            let r = root_s.clone();
            let (r, _) = send_once(
                &sb,
                job,
                walk(&src),
                &src,
                |o| o.root = r,
                Some(40 * MIB as u64),
            )
            .await;
            match r {
                Err(SendError::Cancelled) => break,
                Err(SendError::Refused { status, .. })
                    if status == gen::ERR_BUSY && tries < 100 =>
                {
                    tries += 1;
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                other => panic!("the takeover: {:?}", other.map(|r| r.status)),
            }
        }
    }
    let list = parked(&sb).await;
    assert_eq!(list.len(), 1, "the new device sees the job it took over");
    assert_eq!(list[0].job_id, job);

    let sa = session(&srv.addr(), a, a_peers).await;
    assert!(
        parked(&sa).await.is_empty(),
        "the former device no longer sees it"
    );
    match ava1::parked::discard(&sa, job).await {
        Err(ava1::Ava1Error::Refused { code, .. }) => assert_eq!(code, gen::ERR_UNKNOWN_JOB),
        other => panic!("the former device's discard: {other:?}"),
    }
    assert_eq!(parked(&sb).await.len(), 1, "the job is still there");
}

/// A forward-only source of one file.
struct OneFile(std::path::PathBuf);
impl ava1::seq::SeqSource for OneFile {
    fn pass(
        &self,
        _from: ava1::seq::Restart,
        want: &mut dyn FnMut(&str, u64) -> ava1::seq::Keep,
        sink: &mut dyn ava1::seq::EntrySink,
        _cancel: &std::sync::atomic::AtomicBool,
    ) -> std::io::Result<()> {
        let b = std::fs::read(self.0.join("big.bin"))?;
        if want("big.bin", b.len() as u64) == ava1::seq::Keep::Skip {
            return Ok(());
        }
        sink.begin("big.bin")?;
        for c in b.chunks(65536) {
            sink.data(c)?;
        }
        sink.end()
    }
    fn restart_for(&self, _id: u32) -> ava1::seq::Restart {
        ava1::seq::Restart::START
    }
}

/// JF_REVERIFY from an archive: another copy of the same size, whose first MiB differs. The hashes kept of
/// the first copy must not vouch for a mix of the two.
#[tokio::test(flavor = "multi_thread")]
async fn a_reverified_sequential_source_is_never_spliced() {
    let d = dir("splice-seq");
    let (src, src2, persist) = (d.join("src"), d.join("src2"), d.join("send"));
    fill(&src.join("big.bin"), 96 * MIB, 0x77);
    copy_dir(&src, &src2);
    let mut b = std::fs::read(src2.join("big.bin")).unwrap();
    b[..MIB].fill(0xEE);
    std::fs::write(src2.join("big.bin"), &b).unwrap();
    let peers = d.join("peers");
    let (me, mine) = paired_client(&peers);
    let srv = CServer::start_data(SECRET, &peers, &d.join("jobs"), 200, 2000, 2000, 1500);
    let root = d.join("dest");
    let r = root.to_str().unwrap().to_string();
    let job = [0x39; 16];
    let s = session(&srv.addr(), me, mine).await;
    let (r1, p) = (r.clone(), persist.clone());
    let set = move |o: &mut SendOptions| {
        o.policy = gen::POLICY_VERIFY;
        o.root = r1;
        o.persist = Some(p);
    };
    let (a, _) = send_once(&s, job, walk(&src), &src, set, Some(20 * MIB as u64)).await;
    assert!(matches!(a, Err(SendError::Cancelled)));
    tokio::time::sleep(Duration::from_secs(3)).await;
    let flags = parked(&s).await[0].flags | gen::JF_REVERIFY;
    let (m2, sq) = (with_roots(&src2, walk(&src2)), src2.clone());
    let set = move |o: &mut SendOptions| {
        o.root = r;
        o.flags = flags;
        o.policy = gen::POLICY_VERIFY;
        o.persist = Some(persist);
        o.seq = Some(Arc::new(OneFile(sq)));
    };
    let (z, _) = send_once(&s, job, m2, &src2, set, None).await;
    assert_eq!(z.unwrap().status, gen::STATUS_OK);
    assert!(std::fs::read(root.join("big.bin")).unwrap() == b);
}

/// The connection breaks in the middle: the node keeps the job ready, with its journal open. A node that cannot open
/// such a file to look at it (a Switch) lists the upload all the same, and lets its device discard it. While the
/// files go, nobody else gets the destination.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread")]
async fn an_upload_whose_journal_is_still_open_is_listed_and_discarded() {
    let d = dir("parked-open");
    let src = d.join("src");
    tree(&src);
    let peers = d.join("peers");
    let (me, mine) = paired_client(&peers);
    let (other, others) = second_client(&peers);
    let srv = CServer::start_data(SECRET, &peers, &d.join("jobs"), 200, 2000, 2000, 1500);
    let (root, job) = (d.join("dest"), [0x32; 16]);
    let m = walk(&src);
    let (files, total, shape) = (m.files(), m.bytes(), m.shape());
    srv.knob("journal_open_mode", 1);
    {
        let s = Arc::new(session(&srv.addr(), me.clone(), mine.clone()).await);
        let (s2, root_s) = (s.clone(), root.to_str().unwrap().to_string());
        let src2 = src.clone();
        let up =
            tokio::spawn(
                async move { send_once(&s2, job, m, &src2, |o| o.root = root_s, None).await },
            );
        for _ in 0..4000 {
            match parked(&s).await.first() {
                Some(p) if p.bytes_done > 12 * MIB as u64 => break,
                _ => tokio::time::sleep(Duration::from_millis(5)).await,
            }
        }
        let running = parked(&s).await;
        assert_eq!(running.len(), 1, "a running upload is listed too");
        assert_eq!(running[0].running, 1);
        up.abort(); // no goodbye: nothing tells the node to close the job
        let _ = up.await;
        if let Ok(s) = Arc::try_unwrap(s) {
            s.close().await;
        }
    }
    let s = session(&srv.addr(), me.clone(), mine.clone()).await;
    let mut list = parked(&s).await;
    for _ in 0..600 {
        if list.first().is_some_and(|p| p.running == 0) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        list = parked(&s).await;
    }
    assert_eq!(list.len(), 1, "the stopped upload is listed");
    let p = &list[0];
    assert_eq!((p.job_id, p.running, p.shape), (job, 0, shape));
    assert_eq!(p.root, root.to_str().unwrap());
    assert_eq!((p.files_total, p.bytes_total), (files, total));
    assert!(p.bytes_done > 0 && p.bytes_done < total && p.files_done < files);
    assert_eq!(p.staged & 1, 1);
    let so = session(&srv.addr(), other, others).await;
    assert!(parked(&so).await.is_empty(), "another device sees it");
    match ava1::parked::discard(&so, job).await {
        Err(ava1::Ava1Error::Refused { code, .. }) => assert_eq!(code, gen::ERR_UNKNOWN_JOB),
        other => panic!("another device's discard: {other:?}"),
    }
    srv.knob("discard_delay_ms", 700);
    let gone = async {
        for _ in 0..100 {
            match ava1::parked::discard(&s, job).await {
                Ok(()) => return,
                Err(ava1::Ava1Error::Refused { code, .. }) if code == gen::ERR_BUSY => {
                    tokio::time::sleep(Duration::from_millis(50)).await
                }
                Err(e) => panic!("discard: {e}"),
            }
        }
        panic!("the discard stays busy");
    };
    let meanwhile = async {
        tokio::time::sleep(Duration::from_millis(350)).await;
        let root_s = root.to_str().unwrap().to_string();
        let (r, _) = send_once(&so, [0x33; 16], walk(&src), &src, |o| o.root = root_s, None).await;
        match r {
            Err(SendError::Refused { status, message }) => (status, message),
            r => panic!("let in while the files go: {:?}", r.map(|r| r.status)),
        }
    };
    let ((), (status, message)) = tokio::join!(gone, meanwhile);
    srv.knob("discard_delay_ms", 0);
    srv.knob("journal_open_mode", 0);
    assert_eq!(status, gen::ERR_BUSY);
    assert!(
        message.starts_with("another transfer is writing"),
        "{message:?}"
    );
    assert!(parked(&s).await.is_empty());
    assert!(!root.exists() && !d.join("dest.ava-part").exists());
}
