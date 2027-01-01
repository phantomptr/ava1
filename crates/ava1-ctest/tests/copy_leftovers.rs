//! What a copy on the console leaves when it is cancelled or fails: nothing of its own, and everything that was
//! there before (SPEC.md §15.5).
#![cfg(unix)]
mod common;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use ava1::gen::{self, JobCopy, JobRef, Status};
use ava1::session::{connect, Session};
use ava1::wire::Message;
use ava1_ctest::{jobs_gc, CRecv, CServer};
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

/// `<dest>.ava-part` of an earlier job nobody remembers (versions before 1.0.31 left them) is there already.
#[tokio::test(flavor = "multi_thread")]
async fn an_old_unfinished_folder_does_not_get_into_a_new_copy() {
    let d = dir("left-stale");
    let (src, dest) = (d.join("usb/g"), d.join("data/g"));
    source(&src, 40, 1);
    std::fs::create_dir_all(part_of(&dest).join("d00")).unwrap();
    std::fs::write(part_of(&dest).join("d00/other-game"), b"not of this copy").unwrap();
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = server(&d, 0);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    assert_eq!(start(&s, [60; 16], &src, &dest, 0).await, 0);
    assert_eq!(ended(&s, [60; 16]).await.state, Some(1));
    assert!(
        same_tree(&src, &dest),
        "the copy holds something that is not in its source"
    );
}

/// A folder that was there before the job, empty: it stays, and so does the empty folder itself.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_copy_never_removes_a_folder_that_was_there() {
    let d = dir("left-empty");
    let (src, dest) = (d.join("usb/g"), d.join("data/g"));
    source(&src, 1500, 1);
    std::fs::create_dir_all(&dest).unwrap();
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = server(&d, 3000);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    assert_eq!(start(&s, [61; 16], &src, &dest, 0).await, gen::ERR_EXISTS);
    assert!(dest.is_dir());
    assert_eq!(start(&s, [62; 16], &src, &dest, gen::JF_OVERWRITE).await, 0);
    // Before anything is durable: nothing finished is in it.
    until("it began", || dest.join("d00").exists()).await;
    assert_eq!(rpc(&s, gen::METHOD_JOB_CANCEL, [62; 16]).await.0, 0);
    until("the job is gone", || job_dirs(&d) == 0).await;
    assert!(dest.is_dir(), "the user's folder is gone");
    assert!(!part_of(&dest).exists());
}

/// A move deletes its source once the copy is in its place. Stopped in that moment, it removes nothing there.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_cancelled_while_it_deletes_its_source_keeps_the_copy() {
    let d = dir("left-move-delete");
    let (src, dest, kept) = (d.join("usb/g"), d.join("data/g"), d.join("kept"));
    source(&src, 300, 1);
    std::fs::create_dir_all(&kept).unwrap();
    copy_of(&src, &kept);
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = server(&d, 0);
    srv.knob("copy_delete_delay_ms", 1500);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    assert_eq!(start(&s, [63; 16], &src, &dest, gen::JF_MOVE).await, 0);
    until("it deletes the source", || srv.copy_delete_active()).await;
    assert_eq!(rpc(&s, gen::METHOD_JOB_CANCEL, [63; 16]).await.0, 0);
    until("the job has let go", || !srv.copy_delete_active()).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    srv.knob("copy_delete_delay_ms", 0);
    assert!(same_tree(&kept, &dest), "the copy is not whole");
}

/// The source of a move could not all be deleted: it is reported as failed, and the copy stays.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_that_leaves_source_files_keeps_the_copy() {
    let d = dir("left-move-left");
    let (src, dest, kept) = (d.join("usb/g"), d.join("data/g"), d.join("kept"));
    source(&src, 300, 1);
    std::fs::create_dir_all(&kept).unwrap();
    copy_of(&src, &kept);
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = server(&d, 0);
    srv.knob("copy_delete_delay_ms", 1000);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    assert_eq!(start(&s, [64; 16], &src, &dest, gen::JF_MOVE).await, 0);
    until("it deletes the source", || srv.copy_delete_active()).await;
    std::fs::write(src.join("new"), b"came since").unwrap();
    let st = ended(&s, [64; 16]).await;
    srv.knob("copy_delete_delay_ms", 0);
    assert_eq!(st.state, Some(2));
    assert!(same_tree(&kept, &dest), "the copy is not whole");
    assert_eq!(std::fs::read(src.join("new")).unwrap(), b"came since");
    assert_eq!(rpc(&s, gen::METHOD_JOB_CANCEL, [64; 16]).await.0, 0);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(same_tree(&kept, &dest), "the cancel took the copy");
}

/// A link inside the unfinished folder: the link goes, what it names stays.
#[tokio::test(flavor = "multi_thread")]
async fn links_in_the_unfinished_folder_are_not_followed() {
    let d = dir("left-links");
    let (src, dest, own) = (d.join("usb/g"), d.join("data/g"), d.join("own"));
    source(&src, 1500, 0);
    std::fs::create_dir_all(&own).unwrap();
    std::fs::write(own.join("f"), b"precious").unwrap();
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = server(&d, 3000);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    assert_eq!(start(&s, [65; 16], &src, &dest, 0).await, 0);
    durable_files(&s, [65; 16], 100).await;
    std::os::unix::fs::symlink(&own, part_of(&dest).join("d00/dir")).unwrap();
    std::os::unix::fs::symlink(own.join("f"), part_of(&dest).join("file")).unwrap();
    assert_eq!(rpc(&s, gen::METHOD_JOB_CANCEL, [65; 16]).await.0, 0);
    until("it is cleared", || {
        !part_of(&dest).exists() && !dest.exists()
    })
    .await;
    assert_eq!(std::fs::read(own.join("f")).unwrap(), b"precious");
}

/// The drive goes away in the middle and comes back: the failure is reported, the source is whole, and its leftovers
/// are not forgotten.
#[tokio::test(flavor = "multi_thread")]
async fn a_drive_that_went_away_is_cleared_when_it_is_back() {
    let d = dir("left-drive");
    let (src, dest, kept) = (d.join("usb/g"), d.join("data/g"), d.join("kept"));
    source(&src, 1500, 2);
    std::fs::create_dir_all(&kept).unwrap();
    copy_of(&src, &kept);
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = server(&d, 3000);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    assert_eq!(start(&s, [66; 16], &src, &dest, gen::JF_MOVE).await, 0);
    durable_files(&s, [66; 16], 100).await;
    std::fs::rename(d.join("data"), d.join("unplugged")).unwrap();
    assert_eq!(ended(&s, [66; 16]).await.state, Some(2));
    assert!(same_tree(&src, &kept), "the source is not whole");
    assert_eq!(job_dirs(&d), 1, "nobody knows of its leftovers any more");
    drop(s);
    drop(srv);
    let _ = std::fs::remove_dir_all(d.join("data")); // what a write in that moment made anew
    std::fs::rename(d.join("unplugged"), d.join("data")).unwrap();
    assert!(part_of(&dest).exists());
    assert_eq!(jobs_gc(&d.join("jobs"), 3 * 86_400, 86_400), 1);
    assert!(
        !part_of(&dest).exists() && !dest.exists(),
        "something is left"
    );
}

/// Another drive mounted inside the unfinished folder is not emptied. Mounting takes root: skipped without it.
#[tokio::test(flavor = "multi_thread")]
async fn what_is_mounted_in_the_unfinished_folder_is_not_entered() {
    let d = dir("left-mount");
    let (src, dest) = (d.join("usb/g"), d.join("data/g"));
    source(&src, 1500, 0);
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = server(&d, 3000);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    assert_eq!(start(&s, [67; 16], &src, &dest, 0).await, 0);
    durable_files(&s, [67; 16], 100).await;
    let at = part_of(&dest).join("d00/mnt");
    std::fs::create_dir_all(&at).unwrap();
    let mounted = root_user()
        && std::process::Command::new("mount")
            .args(["-t", "tmpfs", "none", at.to_str().unwrap()])
            .status()
            .is_ok_and(|s| s.success());
    if !mounted {
        eprintln!("SKIPPED: this test cannot mount here");
        return;
    }
    std::fs::write(at.join("f"), b"precious").unwrap();
    assert_eq!(rpc(&s, gen::METHOD_JOB_CANCEL, [67; 16]).await.0, 0);
    until("the rest is cleared", || {
        !part_of(&dest).join("d01").exists()
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let inside = std::fs::read(at.join("f"));
    let known = job_dirs(&d);
    std::process::Command::new("umount")
        .arg(&at)
        .status()
        .unwrap();
    assert_eq!(inside.unwrap(), b"precious");
    assert_eq!(known, 1, "nobody knows of what is left");
}

/// An upload to `dest` stopped part-way and can go on. Its empty `dest` was deleted, its `.ava-part` was not: a new
/// job there would deliver the upload's files as its own.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_job_waits_for_an_unfinished_upload_to_the_same_place() {
    use ava1::manifest::{Entry, Manifest};
    let d = dir("left-shared");
    let (src, dest) = (d.join("usb/g"), d.join("data/g"));
    source(&src, 40, 1);
    std::fs::create_dir_all(d.join("data")).unwrap();
    let body = b"of the upload".to_vec();
    let entry = |path: &str| Entry {
        kind: gen::ENTRY_FILE,
        mode: 0o644,
        size: body.len() as u64,
        mtime: 1_700_000_000,
        path: path.into(),
        root: None,
    };
    {
        let up = CRecv::open(&d.join("jobs"), &dest, 0, gen::POLICY_REPLACE, 0);
        up.manifest(&Manifest {
            entries: vec![entry("a-uploaded"), entry("b-still-to-come")],
        });
        up.wait_event("map status=0", 5000);
        up.record(0, &body, *blake3::hash(&body).as_bytes());
        up.wait_event("durable", 10_000);
    }
    std::fs::remove_dir(&dest).unwrap();
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = server(&d, 0);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    let body70 = JobCopy {
        job_id: [70; 16],
        src: src.to_str().unwrap().into(),
        dest: dest.to_str().unwrap().into(),
        flags: 0,
    };
    let r = s
        .rpc(gen::METHOD_JOB_COPY, &body70.to_bytes().unwrap())
        .await
        .unwrap();
    assert_eq!(r.status, gen::ERR_BUSY);
    // PS5Upload knows the case by these words, for a copy and for an upload.
    let words = "an unfinished upload still has files there";
    let why = String::from_utf8_lossy(&r.body).into_owned();
    assert!(why.starts_with(words), "{why:?}");
    let from = Arc::new(ava1::source::LocalSource::new(src.clone()));
    let m = Arc::new(ava1::manifest::walk(&*from, &|_: &str| false).unwrap());
    let opts = ava1::send::SendOptions::upload(dest.to_str().unwrap());
    let mut link = s.job([72; 16]);
    match ava1::send::send_job(&mut link, m, from, opts).await {
        Err(ava1::send::SendError::Refused { status, message }) => {
            assert_eq!(status, gen::ERR_BUSY);
            assert!(message.starts_with(words), "{message:?}");
        }
        other => panic!("the upload was let in: {:?}", other.map(|r| r.status)),
    }
    assert_eq!(
        std::fs::read(part_of(&dest).join("a-uploaded")).unwrap(),
        body,
        "the upload lost what it had"
    );
    assert!(!dest.exists());
    assert_eq!(job_dirs(&d), 1, "only the upload's");
    // With its files gone too there is nothing to mix.
    std::fs::remove_dir_all(part_of(&dest)).unwrap();
    assert_eq!(start(&s, [71; 16], &src, &dest, 0).await, 0);
    assert_eq!(ended(&s, [71; 16]).await.state, Some(1));
    assert!(same_tree(&src, &dest));
}

/// A new upload to `dest` with its own job id: the refusal's status and words, or None when it was let in.
async fn refused_upload(
    s: &Session,
    job: [u8; 16],
    src: &Path,
    dest: &Path,
) -> Option<(u16, String)> {
    let from = Arc::new(ava1::source::LocalSource::new(src.to_path_buf()));
    let m = Arc::new(ava1::manifest::walk(&*from, &|_: &str| false).unwrap());
    let opts = ava1::send::SendOptions::upload(dest.to_str().unwrap());
    let mut link = s.job(job);
    match ava1::send::send_job(&mut link, m, from, opts).await {
        Err(ava1::send::SendError::Refused { status, message }) => Some((status, message)),
        Ok(_) => None,
        Err(e) => panic!("{e}"),
    }
}

/// Every journal is unreadable for the moment (open elsewhere, no descriptor left): a new job must not take that for
/// "nobody has files there". Once it can be read, the answer is the one with the known words.
#[tokio::test(flavor = "multi_thread")]
async fn a_journal_that_cannot_be_read_now_is_not_nobody() {
    use ava1::manifest::{Entry, Manifest};
    let d = dir("left-unread");
    let (src, dest) = (d.join("usb/g"), d.join("data/g"));
    source(&src, 40, 0);
    std::fs::create_dir_all(d.join("data")).unwrap();
    let body = b"of the upload".to_vec();
    {
        let up = CRecv::open(&d.join("jobs"), &dest, 0, gen::POLICY_REPLACE, 0);
        let entry = |path: &str| Entry {
            kind: gen::ENTRY_FILE,
            mode: 0o644,
            size: body.len() as u64,
            mtime: 1_700_000_000,
            path: path.into(),
            root: None,
        };
        up.manifest(&Manifest {
            entries: vec![entry("a-uploaded"), entry("b-still-to-come")],
        });
        up.wait_event("map status=0", 5000);
        up.record(0, &body, *blake3::hash(&body).as_bytes());
        up.wait_event("durable", 10_000);
    }
    std::fs::remove_dir(&dest).unwrap();
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = server(&d, 0);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    srv.knob("journal_open_mode", 2);
    let upload = refused_upload(&s, [81; 16], &src, &dest).await;
    let copy = start(&s, [82; 16], &src, &dest, 0).await;
    drop((s, srv)); // the clean-up takes the C server's lock
    let collected = jobs_gc(&d.join("jobs"), 3 * 86_400, 86_400);
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = server(&d, 0);
    srv.knob("journal_open_mode", 0);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    let kept = std::fs::read(part_of(&dest).join("a-uploaded"));
    let (code, why) = upload.expect("the upload was let in");
    assert_eq!(code, gen::ERR_BUSY, "{why:?}");
    assert_eq!(copy, gen::ERR_BUSY, "the copy was let in");
    assert_eq!(collected, 0, "collected without knowing its folder");
    assert_eq!(kept.unwrap(), body, "the upload lost what it had");
    let (code, why) = refused_upload(&s, [83; 16], &src, &dest).await.unwrap();
    assert_eq!(code, gen::ERR_BUSY);
    assert!(
        why.starts_with("an unfinished upload still has files there"),
        "{why:?}"
    );
}

/// An upload is cancelled, its empty `dest` deleted and another one sent there at once, on a device that cannot
/// open a journal that is still open for writing (a Switch). The first one's files stay its own at every moment.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread")]
async fn another_upload_right_behind_a_cancelled_one_never_gets_its_folder() {
    let d = dir("left-closing");
    let (one, two, dest) = (d.join("usb/one"), d.join("usb/two"), d.join("data/g"));
    source(&one, 600, 1);
    std::fs::create_dir_all(&two).unwrap();
    std::fs::write(two.join("of-two"), b"two").unwrap();
    std::fs::create_dir_all(d.join("data")).unwrap();
    let (me, mine) = paired_client(&d.join("peers"));
    // Slow syncs: a cancelled job needs a while to close its files.
    let srv = server(&d, 60_000);
    let s = Arc::new(
        connect(&srv.addr(), me, mine, "rust", calm())
            .await
            .unwrap(),
    );
    srv.knob("journal_open_mode", 1);
    let up = {
        let (s, one, dest) = (s.clone(), one.clone(), dest.clone());
        tokio::spawn(async move {
            let from = Arc::new(ava1::source::LocalSource::new(one));
            let m = Arc::new(ava1::manifest::walk(&*from, &|_: &str| false).unwrap());
            let opts = ava1::send::SendOptions::upload(dest.to_str().unwrap());
            let mut link = s.job([84; 16]);
            let _ = ava1::send::send_job(&mut link, m, from, opts).await;
        })
    };
    let journal = d.join("jobs").join("54".repeat(16)).join("journal");
    until("it writes", || {
        journal.exists() && part_of(&dest).join("d00").exists()
    })
    .await;
    assert_eq!(rpc(&s, gen::METHOD_JOB_CANCEL, [84; 16]).await.0, 0);
    up.abort();
    let _ = std::fs::remove_dir(&dest);
    let mut last = String::new();
    for i in 0..400u16 {
        let mut id = [85; 16];
        id[..2].copy_from_slice(&i.to_le_bytes());
        let r = refused_upload(&s, id, &two, &dest).await;
        assert!(!part_of(&dest).join("of-two").exists() && !dest.join("of-two").exists());
        let (code, why) = r.expect("the second upload was let in");
        assert_eq!(code, gen::ERR_BUSY, "{why:?}");
        last = why;
        if last.starts_with("an unfinished upload") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    srv.knob("journal_open_mode", 0);
    assert!(last.starts_with("an unfinished upload"), "{last:?}");
    assert!(journal.exists() && part_of(&dest).join("d00").exists());
}

/// `job.discard` of an upload whose journal cannot be read now: "busy", never "unknown", and nothing is removed.
#[tokio::test(flavor = "multi_thread")]
async fn a_discard_that_cannot_read_the_journal_removes_nothing() {
    let d = dir("left-discard");
    let id = "56".repeat(16);
    std::fs::create_dir_all(d.join("jobs").join(&id)).unwrap();
    std::fs::write(d.join("jobs").join(&id).join("journal"), b"x").unwrap();
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = server(&d, 0);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    srv.knob("journal_open_mode", 2);
    let r = rpc(&s, gen::METHOD_JOB_DISCARD, [0x56; 16]).await.0;
    srv.knob("journal_open_mode", 0);
    assert_eq!(r, gen::ERR_BUSY);
    assert_eq!(job_dirs(&d), 1);
}

/// Cancels `job` and asks until it is gone (None) or at an end, as an application does.
async fn cancel_and_ask(s: &Session, job: [u8; 16]) -> Option<Status> {
    assert_eq!(rpc(s, gen::METHOD_JOB_CANCEL, job).await.0, 0);
    for _ in 0..3000 {
        let (code, body) = rpc(s, gen::METHOD_JOB_STATUS, job).await;
        if code == gen::ERR_UNKNOWN_JOB {
            return None;
        }
        assert_eq!(code, gen::STATUS_OK);
        let st = Status::decode(&body).unwrap();
        if st.state.unwrap_or(0) != 0 {
            return Some(st);
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("no end");
}

/// Everything has its final name and the drive is still busy with it: a cancel comes too late, and the copy says done.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_after_the_last_file_is_in_its_place_ends_as_done() {
    // name, source is a folder, its size in files of 64 KiB (0: one large file), the destination is there before
    let cases = [
        ("large file", false, 0, false),
        ("large file replaced", false, 0, true),
        ("small file", false, 1, false),
        ("new folder", true, 30, false),
        ("into a folder", true, 30, true),
    ];
    for (k, (name, folder, small, there)) in cases.into_iter().enumerate() {
        for mv in [false, true] {
            let d = dir(&format!("left-late-{k}-{mv}"));
            let (src, dest, kept) = (d.join("usb/s"), d.join("data/s"), d.join("kept"));
            for p in [&src, &dest, &kept] {
                std::fs::create_dir_all(p.parent().unwrap()).unwrap();
            }
            if folder {
                std::fs::create_dir_all(&src).unwrap();
                std::fs::create_dir_all(&kept).unwrap();
                for i in 0..small {
                    std::fs::write(src.join(format!("f{i}")), bytes(i, 65_536)).unwrap();
                }
                std::fs::write(src.join("large"), bytes(9, 2 << 20)).unwrap();
                copy_of(&src, &kept);
                if there {
                    std::fs::create_dir_all(&dest).unwrap();
                }
            } else {
                let n = if small == 0 { 2 << 20 } else { 65_536 };
                std::fs::write(&src, bytes(5, n)).unwrap();
                std::fs::copy(&src, &kept).unwrap();
                if there {
                    std::fs::write(&dest, b"the old one").unwrap();
                }
            }
            let (me, mine) = paired_client(&d.join("peers"));
            let srv = server(&d, 300_000);
            srv.knob("renamed_delay_ms", 400);
            let s = connect(&srv.addr(), me, mine, "rust", calm())
                .await
                .unwrap();
            let mut flags = if folder { 0 } else { gen::JF_SINGLE_FILE };
            if there {
                flags |= gen::JF_OVERWRITE;
            }
            if mv {
                flags |= gen::JF_MOVE;
            }
            assert_eq!(start(&s, [90; 16], &src, &dest, flags).await, 0, "{name}");
            until("everything has its name", || {
                if folder {
                    dest.join("large").exists()
                        && (0..small).all(|i| {
                            std::fs::metadata(dest.join(format!("f{i}")))
                                .is_ok_and(|m| m.len() == 65_536)
                        })
                } else {
                    let whole = std::fs::metadata(&kept).unwrap().len();
                    std::fs::metadata(&dest).is_ok_and(|m| m.len() == whole)
                }
            })
            .await;
            let early = status(&s, [90; 16]).await.state;
            let end = cancel_and_ask(&s, [90; 16]).await;
            srv.knob("renamed_delay_ms", 0);
            assert_eq!(early, Some(0), "{name}: it had ended before the cancel");
            let end =
                end.unwrap_or_else(|| panic!("{name} (move {mv}): cancelled, and it is there"));
            assert_eq!(end.state, Some(1), "{name} (move {mv}): {:?}", end.current);
            if folder {
                assert!(same_tree(&kept, &dest), "{name}");
            } else {
                assert_eq!(std::fs::read(&kept).unwrap(), std::fs::read(&dest).unwrap());
            }
            assert_eq!(src.exists(), !mv, "{name}: the source");
        }
    }
}

/// A moment earlier, with every byte there but not the name, a cancel counts: nothing is put in place, nothing is left.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_just_before_the_file_gets_its_name_leaves_the_old_one() {
    let d = dir("left-just-before");
    let (src, dest) = (d.join("usb/s"), d.join("data/s"));
    std::fs::create_dir_all(d.join("usb")).unwrap();
    std::fs::create_dir_all(d.join("data")).unwrap();
    std::fs::write(&src, bytes(5, 2 << 20)).unwrap();
    std::fs::write(&dest, b"the old one").unwrap();
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = server(&d, 0);
    srv.knob("verified_delay_ms", 700);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    let flags = gen::JF_SINGLE_FILE | gen::JF_OVERWRITE | gen::JF_MOVE;
    assert_eq!(start(&s, [91; 16], &src, &dest, flags).await, 0);
    for _ in 0..2000 {
        if status(&s, [91; 16]).await.bytes_durable == 2 << 20 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let end = cancel_and_ask(&s, [91; 16]).await;
    srv.knob("verified_delay_ms", 0);
    assert!(end.is_none(), "it went on: {end:?}");
    until("nothing of it is left", || {
        !part_of(&dest).exists() && job_dirs(&d) == 0
    })
    .await;
    assert_eq!(std::fs::read(&dest).unwrap(), b"the old one");
    assert_eq!(std::fs::read(&src).unwrap(), bytes(5, 2 << 20));
}

/// A finished copy stays finished: cancelling it later neither forgets it nor touches what it made.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_of_a_finished_copy_still_says_done() {
    let d = dir("left-finished");
    let (src, dest) = (d.join("usb/g"), d.join("data/g"));
    source(&src, 20, 0);
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = server(&d, 0);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    assert_eq!(start(&s, [92; 16], &src, &dest, 0).await, 0);
    assert_eq!(ended(&s, [92; 16]).await.state, Some(1));
    let end = cancel_and_ask(&s, [92; 16]).await;
    assert_eq!(end.expect("forgotten").state, Some(1));
    assert!(same_tree(&src, &dest));
}

/// The console's program ended in the middle of a copy (a crash, a power cut), and the user starts the copy again: a new
/// one, with an id of its own. The empty folder that held the first one's place is not somebody else's.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_copy_takes_over_from_one_that_was_cut_off() {
    let d = dir("left-cut-off");
    let (src, dest) = (d.join("usb/g"), d.join("data/g"));
    source(&src, 1500, 0);
    let (me, mine) = paired_client(&d.join("peers"));
    let mut srv = server(&d, 3000);
    let s = connect(&srv.addr(), me.clone(), mine.clone(), "rust", calm())
        .await
        .unwrap();
    assert_eq!(start(&s, [0x71; 16], &src, &dest, 0).await, 0);
    durable_files(&s, [0x71; 16], 200).await;
    s.close().await;
    srv.restart_data();
    assert!(
        dest.exists() && part_of(&dest).exists(),
        "it was not cut off in the middle"
    );
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    assert_eq!(start(&s, [0x72; 16], &src, &dest, 0).await, 0);
    let st = ended(&s, [0x72; 16]).await;
    assert_eq!(st.state, Some(1), "{:?}", st.current);
    assert!(same_tree(&src, &dest));
    assert!(!part_of(&dest).exists());
    assert_eq!(job_dirs(&d), 1, "the first copy's record is gone");
    // A folder that somebody really has there is still in the way, an empty one too.
    std::fs::create_dir_all(d.join("data/theirs")).unwrap();
    assert_eq!(
        start(&s, [0x73; 16], &src, &d.join("data/theirs"), 0).await,
        gen::ERR_EXISTS
    );
    assert_eq!(start(&s, [0x74; 16], &src, &dest, 0).await, gen::ERR_EXISTS);
    assert!(same_tree(&src, &dest));
}

/// An unfinished upload into a folder that was there leaves part files between the user's own. Its journal is the only
/// thing that knows them: whoever removes it removes them first, or leaves both.
#[tokio::test(flavor = "multi_thread")]
async fn part_files_never_outlive_their_journal() {
    if root_user() {
        return; // a folder without write permission does not stop root
    }
    use std::os::unix::fs::PermissionsExt;
    let d = dir("left-parts");
    let (src, dest) = (d.join("pc/g"), d.join("data/g"));
    source(&src, 3, 2);
    std::fs::create_dir_all(&dest).unwrap();
    std::fs::write(dest.join("mine.txt"), b"mine").unwrap();
    let (me, mine) = paired_client(&d.join("peers"));
    let mut srv = server(&d, 0);
    let upload = |addr: String, job: u8| {
        let (me, mine, src, dest) = (me.clone(), mine.clone(), src.clone(), dest.clone());
        async move {
            let s = connect(&addr, me, mine, "rust", calm()).await.unwrap();
            let source = ava1::source::LocalSource::new(src);
            let m = ava1::manifest::walk(&source, &|_: &str| false).unwrap();
            let mut o = ava1::send::SendOptions::upload(dest.to_str().unwrap());
            o.bandwidth_cap = Some(20 << 20);
            let (cancel, progress) = (o.cancel.clone(), o.progress.clone());
            tokio::spawn(async move {
                while progress
                    .bytes_durable
                    .load(std::sync::atomic::Ordering::Relaxed)
                    < BIG / 3
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                cancel.store(true, std::sync::atomic::Ordering::Relaxed);
            });
            let mut link = s.job([job; 16]);
            let r = ava1::send::send_job(&mut link, Arc::new(m), Arc::new(source), o).await;
            assert!(matches!(r, Err(ava1::send::SendError::Cancelled)), "{r:?}");
            s
        }
    };
    let parts = || {
        std::fs::read_dir(&dest)
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .ends_with(".ava-part")
            })
            .count()
    };
    let mode =
        |m: u32| std::fs::set_permissions(&dest, std::fs::Permissions::from_mode(m)).unwrap();
    // Discarded while the part files cannot be removed: it says so, and the next try finds them.
    let s = upload(srv.addr(), 0x75).await;
    assert!(parts() > 0);
    srv.restart_data();
    drop(s);
    let s = connect(&srv.addr(), me.clone(), mine.clone(), "rust", calm())
        .await
        .unwrap();
    mode(0o555);
    let (code, why) = rpc(&s, gen::METHOD_JOB_DISCARD, [0x75; 16]).await;
    mode(0o755);
    assert_eq!(code, gen::ERR_IO, "{}", String::from_utf8_lossy(&why));
    assert!(parts() > 0 && job_dirs(&d) == 1);
    assert_eq!(rpc(&s, gen::METHOD_JOB_DISCARD, [0x75; 16]).await.0, 0);
    assert_eq!((parts(), job_dirs(&d)), (0, 0));
    s.close().await;
    // Nobody came back to it: housekeeping removes both, too.
    let s = upload(srv.addr(), 0x76).await;
    assert!(parts() > 0);
    s.close().await;
    drop(srv);
    let jobs = d.join("jobs");
    mode(0o555);
    assert_eq!(jobs_gc(&jobs, 40 * 86400, 7 * 86400), 0);
    mode(0o755);
    assert!(parts() > 0 && job_dirs(&d) == 1);
    assert_eq!(jobs_gc(&jobs, 40 * 86400, 7 * 86400), 1);
    assert_eq!((parts(), job_dirs(&d)), (0, 0));
    assert_eq!(std::fs::read(dest.join("mine.txt")).unwrap(), b"mine");
}
