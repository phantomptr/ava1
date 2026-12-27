//! What a copy on the console leaves when it is cancelled or fails: nothing of its own, and everything that was
//! there before (SPEC.md §15.5).
#![cfg(unix)]
mod common;

use std::path::{Path, PathBuf};
use std::time::Duration;

use ava1::gen::{self, JobCopy, JobRef, Status};
use ava1::session::{connect, Session};
use ava1::wire::Message;
use ava1_ctest::{jobs_gc, CServer};
use common::*;

// The C server is a process-wide singleton: run this binary with `--test-threads=1`.

const BIG: u64 = 24 << 20;

fn bytes(i: usize, n: usize) -> Vec<u8> {
    (0..n).map(|k| ((k / 251 + k) ^ i) as u8).collect()
}

/// Small files, large ones, a game's param file (held back under another name) and an empty folder.
fn source(at: &Path, small: usize, big: usize) {
    write_tree(at, small, |_| 2048);
    std::fs::create_dir_all(at.join("sce_sys")).unwrap();
    std::fs::create_dir_all(at.join("empty/inside")).unwrap();
    std::fs::write(at.join("sce_sys/param.json"), b"{}").unwrap();
    for i in 0..big {
        std::fs::write(at.join(format!("z-big{i}")), bytes(i, BIG as usize)).unwrap();
    }
}

fn server(d: &Path, fsync_us: u32) -> CServer {
    let (p, j) = (d.join("peers"), d.join("jobs"));
    CServer::start_data(SECRET, &p, &j, 200, 2000, 2000, fsync_us)
}

async fn rpc(s: &Session, method: u16, job: [u8; 16]) -> (u16, Vec<u8>) {
    let body = JobRef { job_id: job }.to_bytes().unwrap();
    let r = s.rpc(method, &body).await.unwrap();
    (r.status, r.body.to_vec())
}

async fn start(s: &Session, job: [u8; 16], src: &Path, dest: &Path, flags: u32) -> u16 {
    let body = JobCopy {
        job_id: job,
        src: src.to_str().unwrap().into(),
        dest: dest.to_str().unwrap().into(),
        flags,
    };
    let body = body.to_bytes().unwrap();
    s.rpc(gen::METHOD_JOB_COPY, &body).await.unwrap().status
}

/// The same once what an earlier copy left there is gone. Until then the answer is BUSY, never "it exists".
async fn start_after(s: &Session, job: [u8; 16], src: &Path, dest: &Path, flags: u32) {
    for _ in 0..600 {
        match start(s, job, src, dest, flags).await {
            0 => return,
            gen::ERR_BUSY => tokio::time::sleep(Duration::from_millis(25)).await,
            other => panic!("the next copy is refused with {other}"),
        }
    }
    panic!("the destination stays busy");
}

async fn status(s: &Session, job: [u8; 16]) -> Status {
    let (code, body) = rpc(s, gen::METHOD_JOB_STATUS, job).await;
    assert_eq!(code, gen::STATUS_OK);
    Status::decode(&body).unwrap()
}

async fn until(what: &str, mut ok: impl FnMut() -> bool) {
    for _ in 0..3000 {
        if ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("not within 30 s: {what}");
}

async fn ended(s: &Session, job: [u8; 16]) -> Status {
    for _ in 0..3000 {
        let st = status(s, job).await;
        if st.state.unwrap_or(0) != 0 {
            return st;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the copy did not end");
}

async fn durable_files(s: &Session, job: [u8; 16], n: u32) {
    for _ in 0..3000 {
        let st = status(s, job).await;
        assert_eq!(st.state, Some(0), "it ended too early: {:?}", st.current);
        if st.files_done >= n {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("no progress");
}

fn part_of(dest: &Path) -> PathBuf {
    PathBuf::from(format!("{}.ava-part", dest.display()))
}

fn job_dirs(d: &Path) -> usize {
    std::fs::read_dir(d.join("jobs"))
        .map_or(0, |r| r.flatten().filter(|e| e.path().is_dir()).count())
}

fn copy_of(from: &Path, to: &Path) {
    for e in std::fs::read_dir(from).unwrap().flatten() {
        let t = to.join(e.file_name());
        if e.path().is_dir() {
            std::fs::create_dir_all(&t).unwrap();
            copy_of(&e.path(), &t);
        } else {
            std::fs::copy(e.path(), t).unwrap();
        }
    }
}

fn root_user() -> bool {
    extern "C" {
        fn geteuid() -> u32;
    }
    unsafe { geteuid() == 0 }
}

async fn cancelled(tag: &str, flags: u32) {
    let d = dir(tag);
    let (src, dest, kept) = (d.join("usb/g"), d.join("data/g"), d.join("kept"));
    source(&src, 1500, 3);
    std::fs::create_dir_all(&kept).unwrap();
    copy_of(&src, &kept);
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = server(&d, 3000);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    assert_eq!(start(&s, [1; 16], &src, &dest, flags).await, 0);
    durable_files(&s, [1; 16], 200).await;
    assert!(
        part_of(&dest).join("d00").exists(),
        "nothing was copied yet"
    );
    assert_eq!(rpc(&s, gen::METHOD_JOB_CANCEL, [1; 16]).await.0, 0);
    // The same copy again, at once, as a client does it: under a new id.
    start_after(&s, [2; 16], &src, &dest, flags).await;
    assert!(same_tree(&src, &kept), "the source is complete");
    assert_eq!(job_dirs(&d), 1, "the cancelled job's directory is gone");
    assert_eq!(rpc(&s, gen::METHOD_JOB_CANCEL, [2; 16]).await.0, 0);
    until("nothing of it is left", || {
        !dest.exists() && !part_of(&dest).exists() && job_dirs(&d) == 0
    })
    .await;
    assert!(same_tree(&src, &kept), "the source is complete");
    // And it works when it is let.
    start_after(&s, [3; 16], &src, &dest, flags).await;
    assert_eq!(ended(&s, [3; 16]).await.state, Some(1));
    assert!(same_tree(&kept, &dest));
    assert_eq!(src.exists(), flags & gen::JF_MOVE == 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_folder_copy_leaves_nothing() {
    cancelled("left-cancel", 0).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_folder_move_leaves_nothing_and_the_source_whole() {
    cancelled("left-cancel-move", gen::JF_MOVE).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_folder_copy_on_a_full_drive_leaves_nothing_once_it_says_failed() {
    let d = dir("left-full");
    let (src, dest) = (d.join("usb/g"), d.join("data/g"));
    source(&src, 300, 4);
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = server(&d, 0);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    let last = {
        let from = ava1::source::LocalSource::new(src.clone());
        let m = ava1::manifest::walk(&from, &|_: &str| false).unwrap();
        m.entries.iter().position(|e| e.path == "z-big3").unwrap() as u32
    };
    for flags in [0, gen::JF_MOVE] {
        srv.fault_prealloc(Some(last));
        let job = [10 + flags as u8; 16];
        start_after(&s, job, &src, &dest, flags).await;
        let st = ended(&s, job).await;
        srv.fault_prealloc(None);
        assert_eq!(
            (st.state, st.code),
            (Some(2), Some(gen::ERR_NO_SPACE)),
            "{:?}",
            st.current
        );
        // Not a moment later: a client reads the free space when it hears of the failure.
        assert!(
            !dest.exists() && !part_of(&dest).exists(),
            "something is left"
        );
        assert_eq!(job_dirs(&d), 0);
        assert!(
            src.join("z-big3").exists() && src.join("d00/f00000").exists(),
            "the source is complete"
        );
        // It still says how it ended, and can be put away.
        assert_eq!(ended(&s, job).await.state, Some(2));
        assert_eq!(rpc(&s, gen::METHOD_JOB_CANCEL, job).await.0, 0);
    }
    start_after(&s, [12; 16], &src, &dest, 0).await;
    assert_eq!(ended(&s, [12; 16]).await.state, Some(1));
    assert!(same_tree(&src, &dest));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_move_whose_source_cannot_be_read_leaves_nothing_and_the_source_whole() {
    use std::os::unix::fs::PermissionsExt;
    if root_user() {
        return; // root reads everything
    }
    let d = dir("left-unreadable");
    let (src, dest) = (d.join("usb/g"), d.join("data/g"));
    source(&src, 300, 2);
    let kept = d.join("kept");
    std::fs::create_dir_all(&kept).unwrap();
    copy_of(&src, &kept);
    std::fs::set_permissions(src.join("z-big1"), std::fs::Permissions::from_mode(0o000)).unwrap();
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = server(&d, 0);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    assert_eq!(start(&s, [20; 16], &src, &dest, gen::JF_MOVE).await, 0);
    assert_eq!(ended(&s, [20; 16]).await.state, Some(2));
    assert!(
        !dest.exists() && !part_of(&dest).exists(),
        "something is left"
    );
    std::fs::set_permissions(src.join("z-big1"), std::fs::Permissions::from_mode(0o644)).unwrap();
    // The same id again is a new start too.
    assert!(same_tree(&src, &kept), "the source is complete");
    start_after(&s, [20; 16], &src, &dest, gen::JF_MOVE).await;
    assert_eq!(ended(&s, [20; 16]).await.state, Some(1));
    assert!(same_tree(&kept, &dest) && !src.exists());
}

/// Somebody puts a file into the folder that holds the copy's place: that folder and the file stay.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_copy_keeps_what_somebody_put_at_its_destination() {
    let d = dir("left-foreign");
    let (src, dest) = (d.join("usb/g"), d.join("data/g"));
    source(&src, 1500, 0);
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = server(&d, 3000);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    assert_eq!(start(&s, [30; 16], &src, &dest, 0).await, 0);
    durable_files(&s, [30; 16], 200).await;
    std::fs::write(dest.join("mine"), b"mine").unwrap();
    assert_eq!(rpc(&s, gen::METHOD_JOB_CANCEL, [30; 16]).await.0, 0);
    until("the unfinished folder is gone", || {
        !part_of(&dest).exists() && job_dirs(&d) == 0
    })
    .await;
    assert_eq!(std::fs::read(dest.join("mine")).unwrap(), b"mine");
}

/// Into a folder that is there: the user's files stay, no part file does, and none of the job's odd names.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_copy_into_an_existing_folder_keeps_every_file_and_leaves_no_part() {
    let d = dir("left-merge");
    let (src, dest) = (d.join("usb/g"), d.join("data/g"));
    source(&src, 200, 3);
    for f in ["mine", "z-big1", "z-big2", "x.ava-part"] {
        std::fs::create_dir_all(&dest).unwrap();
        std::fs::write(dest.join(f), f).unwrap();
    }
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = server(&d, 0);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    let last = {
        let from = ava1::source::LocalSource::new(src.clone());
        let m = ava1::manifest::walk(&from, &|_: &str| false).unwrap();
        m.entries.iter().position(|e| e.path == "z-big2").unwrap() as u32
    };
    srv.fault_prealloc(Some(last));
    assert_eq!(start(&s, [40; 16], &src, &dest, gen::JF_OVERWRITE).await, 0);
    let st = ended(&s, [40; 16]).await;
    srv.fault_prealloc(None);
    assert_eq!(
        (st.state, st.code),
        (Some(2), Some(gen::ERR_NO_SPACE)),
        "{:?}",
        st.current
    );
    for f in ["mine", "z-big2", "x.ava-part"] {
        assert_eq!(std::fs::read(dest.join(f)).unwrap(), f.as_bytes());
    }
    let big1 = std::fs::read(dest.join("z-big1")).unwrap();
    assert!(
        big1 == b"z-big1" || big1 == bytes(1, BIG as usize),
        "half of a file"
    );
    let odd: Vec<_> = std::fs::read_dir(&dest)
        .unwrap()
        .chain(std::fs::read_dir(dest.join("sce_sys")).unwrap())
        .flatten()
        .map(|e| e.file_name().into_string().unwrap())
        .filter(|n| (n.ends_with(".ava-part") && n != "x.ava-part") || n.ends_with(".ava-hold"))
        .collect();
    assert!(odd.is_empty(), "{odd:?}");
    // The same id takes up what is there, and nothing of the removed parts is counted as copied.
    start_after(&s, [40; 16], &src, &dest, gen::JF_OVERWRITE).await;
    let st = ended(&s, [40; 16]).await;
    assert_eq!(st.state, Some(1), "{:?}", st.current);
    std::fs::remove_file(dest.join("mine")).unwrap();
    std::fs::remove_file(dest.join("x.ava-part")).unwrap();
    assert!(same_tree(&src, &dest));
}

/// Cancelled: the same, and the job's own directory goes too. The same id is a new start.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_copy_into_an_existing_folder_leaves_only_whole_files() {
    let d = dir("left-merge-cancel");
    let (src, dest) = (d.join("usb/g"), d.join("data/g"));
    source(&src, 1500, 2);
    std::fs::create_dir_all(dest.join("sce_sys")).unwrap();
    std::fs::write(dest.join("mine"), b"mine").unwrap();
    std::fs::write(dest.join("sce_sys/param.json"), b"old").unwrap();
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = server(&d, 3000);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    assert_eq!(start(&s, [45; 16], &src, &dest, gen::JF_OVERWRITE).await, 0);
    durable_files(&s, [45; 16], 200).await;
    assert_eq!(rpc(&s, gen::METHOD_JOB_CANCEL, [45; 16]).await.0, 0);
    until("the job's directory is gone", || job_dirs(&d) == 0).await;
    assert_eq!(std::fs::read(dest.join("mine")).unwrap(), b"mine");
    assert_eq!(
        std::fs::read(dest.join("sce_sys/param.json")).unwrap(),
        b"old"
    );
    assert!(!dest.join("sce_sys/param.json.ava-hold").exists());
    for i in 0..2 {
        assert!(!dest.join(format!("z-big{i}.ava-part")).exists());
    }
    start_after(&s, [45; 16], &src, &dest, gen::JF_OVERWRITE).await;
    assert_eq!(ended(&s, [45; 16]).await.state, Some(1));
    std::fs::remove_file(dest.join("mine")).unwrap();
    assert!(same_tree(&src, &dest));
}

/// The console restarted in the middle and nobody asked for the copy again: housekeeping clears it away.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_nobody_took_up_again_is_collected() {
    let d = dir("left-gc");
    let (src, dest) = (d.join("usb/g"), d.join("data/g"));
    source(&src, 1500, 0);
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = server(&d, 3000);
    {
        let s = connect(&srv.addr(), me, mine, "rust", calm())
            .await
            .unwrap();
        assert_eq!(start(&s, [50; 16], &src, &dest, 0).await, 0);
        durable_files(&s, [50; 16], 200).await;
    }
    drop(srv);
    assert!(
        part_of(&dest).exists() && dest.exists(),
        "a restart keeps it: it can go on"
    );
    assert_eq!(
        jobs_gc(&d.join("jobs"), 0, 86_400),
        0,
        "not while it is young"
    );
    assert!(part_of(&dest).exists());
    assert_eq!(jobs_gc(&d.join("jobs"), 3 * 86_400, 86_400), 1);
    assert!(
        !part_of(&dest).exists() && !dest.exists(),
        "something is left"
    );
}
