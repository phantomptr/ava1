#![cfg(unix)]
//! A job that is stopped and begun again at once on the same session, in every way an application can do it, and what the
//! C node does with sessions, runs and pairings of a device that comes back. Nothing of a run may reach the next one: not its
//! data, not its file list, not its last word.
mod common;
#[path = "common/jobs.rs"]
mod jobs;
#[path = "common/sending.rs"]
mod sending;

use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use ava1::conn::Frame;
use ava1::gen::{self, JobCancel, JobMap, JobOpen, JobOpenAck, ManifestEnd};
use ava1::keys::Identity;
use ava1::manifest::Manifest;
use ava1::peers::PeerStore;
use ava1::router::{Inbound, JobLink};
use ava1::send::{send_job, SendError, SendOptions};
use ava1::session::{connect, Session, Timing};
use ava1::wire::{FrameMessage, Message};
use ava1_chaos::{ChaosConfig, ChaosProxy};
use ava1_ctest::CServer;
use common::{dir, SECRET};
use jobs::{number, Rng};
use sending::*;

/// What the user does to the folder `src` of `numbered` files between two runs: the first one goes, one comes, and one is
/// written anew at its old size.
fn change(src: &Path, len: usize) {
    std::fs::remove_file(src.join("f00000")).unwrap();
    std::fs::write(src.join("f99999"), bytes_of(99_999, 1, len)).unwrap();
    std::fs::write(src.join("f00200"), bytes_of(200, 2, len)).unwrap();
    let later = std::time::SystemTime::now() + Duration::from_secs(5);
    let f = std::fs::File::options()
        .write(true)
        .open(src.join("f00200"))
        .unwrap();
    f.set_modified(later).unwrap();
}

// ---- the data of the run before ----------------------------------------------------------

/// The lanes belong to the session: what a stopped upload has handed to them still arrives when the next run has begun, and
/// it names its files by their numbers in the list of then. Each file behind one that had gone got its neighbour's bytes,
/// and the upload ended well.
#[tokio::test(flavor = "multi_thread")]
async fn an_upload_begun_again_puts_every_file_in_its_place() {
    let c = Console::start("runs-up");
    let (src, to) = (c.d.join("src"), c.d.join("dest"));
    numbered(&src, 400, 16 << 10);
    // Each connection has this much for itself: what is said on the control connection is ahead of the data.
    let slow = Some(4 << 20);
    let proxy = c
        .proxy(ChaosConfig {
            bytes_per_sec: slow,
            ..Default::default()
        })
        .await;
    let s = c.session_at(&proxy.addr.to_string()).await;
    let job = [0x11; 16];
    let o = SendOptions::upload(to.to_str().unwrap());
    let (pg, cancel) = (o.progress.clone(), o.cancel.clone());
    let mut link = s.job(job);
    let (r, ()) = tokio::join!(
        push(&mut link, &src, o),
        stop_once(cancel, "data arrives", || {
            pg.bytes_sent.load(Ordering::Relaxed) > 0
        })
    );
    assert!(matches!(r, Err(SendError::Cancelled)), "{r:?}");
    drop(link);
    change(&src, 16 << 10);

    let o = SendOptions::upload(to.to_str().unwrap());
    let pg = o.progress.clone();
    let mut link = s.job(job);
    let (r, ()) = tokio::join!(push(&mut link, &src, o), async {
        until("the second run has its map", || {
            pg.attempts.load(Ordering::Relaxed) > 0
        })
        .await;
        proxy.set_bytes_per_sec(None);
    });
    assert_eq!(r.unwrap().status, gen::STATUS_OK);
    let wrong = misplaced(&src, &to);
    assert!(
        wrong.is_empty(),
        "{} files are wrong: {:?}",
        wrong.len(),
        &wrong[..wrong.len().min(5)]
    );
}

/// The same for a download from the C node.
#[tokio::test(flavor = "multi_thread")]
async fn a_download_begun_again_puts_every_file_in_its_place() {
    let c = Console::start("runs-down");
    let (src, to) = (c.d.join("console"), c.d.join("got"));
    numbered(&src, 400, 16 << 10);
    let slow = Some(4 << 20);
    let proxy = c
        .proxy(ChaosConfig {
            bytes_per_sec: slow,
            ..Default::default()
        })
        .await;
    let s = c.session_at(&proxy.addr.to_string()).await;
    let job = [0x12; 16];
    let o = receive(&c.d);
    let (pg, cancel) = (o.progress.clone(), o.cancel.clone());
    let mut link = s.job(job);
    let (r, ()) = tokio::join!(
        fetch(&mut link, &src, &to, o),
        stop_once(cancel, "files arrive", || {
            pg.files_durable.load(Ordering::Relaxed) > 0
        })
    );
    assert!(matches!(r, Err(SendError::Cancelled)), "{r:?}");
    drop(link);
    change(&src, 16 << 10);

    let o = receive(&c.d);
    let pg = o.progress.clone();
    let mut link = s.job(job);
    let (r, ()) = tokio::join!(fetch(&mut link, &src, &to, o), async {
        until("the second run has its list", || {
            pg.files_total.load(Ordering::Relaxed) > 0
        })
        .await;
        proxy.set_bytes_per_sec(None);
    });
    assert_eq!(r.unwrap().files, 400);
    let wrong = misplaced(&src, &to);
    assert!(
        wrong.is_empty(),
        "{} files are wrong: {:?}",
        wrong.len(),
        &wrong[..wrong.len().min(5)]
    );
}

// ---- the file list of the run before -----------------------------------------------------

/// Stopped while its whole file list was on the way, a download that began again at once took that list for its own. The
/// node sent by the new one: each file got its neighbour's bytes, and the download ended well.
#[tokio::test(flavor = "multi_thread")]
async fn a_download_begun_again_takes_its_own_list() {
    let c = Console::start("runs-list");
    let (src, to) = (c.d.join("console"), c.d.join("got"));
    numbered(&src, 300, 4096);
    let proxy = c.proxy(ChaosConfig::default()).await;
    let s = c.session_at(&proxy.addr.to_string()).await;
    let job = [0x13; 16];
    c.srv.knob("walks", 0);
    c.srv.knob("walk_gap_ms", 40); // after every 64 files
    let o = receive(&c.d);
    let cancel = o.cancel.clone();
    let mut link = s.job(job);
    let (r, ()) = tokio::join!(fetch(&mut link, &src, &to, o), async {
        until("the node lists the folder", || c.srv.walks() == 1).await;
        proxy.blackhole(true); // from here on nothing arrives, on either side
        until("the node has opened the job", || {
            c.srv.job_attached(job) == 1
        })
        .await;
        tokio::time::sleep(Duration::from_millis(100)).await; // and sends the list
        cancel.store(true, Ordering::Relaxed);
    });
    assert!(matches!(r, Err(SendError::Cancelled)), "{r:?}");
    drop(link);
    change(&src, 4096);

    let mut link = s.job(job);
    let (r, ()) = tokio::join!(fetch(&mut link, &src, &to, receive(&c.d)), async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        proxy.blackhole(false);
    });
    assert_eq!(r.unwrap().files, 300);
    let wrong = misplaced(&src, &to);
    assert!(
        wrong.is_empty(),
        "{} files are wrong: {:?}",
        wrong.len(),
        &wrong[..wrong.len().min(5)]
    );
}

/// Stopped in the middle of a long list, a download could not begin again on its session: the new run read the rest of the
/// old list as its own and failed ("file ids are not consecutive"), and so did each one after it.
#[tokio::test(flavor = "multi_thread")]
async fn a_download_stopped_while_its_list_arrives_can_begin_again() {
    let c = Console::start("runs-tail");
    let (src, to) = (c.d.join("console"), c.d.join("got"));
    std::fs::create_dir_all(&src).unwrap();
    for i in 0..600 {
        std::fs::write(src.join(format!("f{i:05}{}", "n".repeat(200))), b"x").unwrap();
    }
    let proxy = c
        .proxy(ChaosConfig {
            bytes_per_sec: Some(300 << 10), // half a second for the list, which has three pages
            ..Default::default()
        })
        .await;
    let s = c.session_at(&proxy.addr.to_string()).await;
    let job = [0x14; 16];
    let o = receive(&c.d);
    let cancel = o.cancel.clone();
    let mut link = s.job(job);
    let (r, ()) = tokio::join!(fetch(&mut link, &src, &to, o), async {
        until("the node has opened the job", || {
            c.srv.job_attached(job) == 1
        })
        .await;
        tokio::time::sleep(Duration::from_millis(250)).await; // the first page has come
        cancel.store(true, Ordering::Relaxed);
    });
    assert!(matches!(r, Err(SendError::Cancelled)), "{r:?}");
    drop(link);

    let mut link = s.job(job);
    let (r, ()) = tokio::join!(fetch(&mut link, &src, &to, receive(&c.d)), async {
        proxy.set_bytes_per_sec(None);
    });
    assert_eq!(r.unwrap().files, 600);
}

// ---- the last word of the run before -----------------------------------------------------

/// An application gives a run up (it aborts the task, or just starts the next one) and begins the next at once. The goodbye
/// of the old run went out behind the new one's `JobOpen` and ended that: nobody answered the new run any more.
/// (One thread: the old run's task has its turn only when the new one's `JobOpen` is out.)
#[tokio::test]
async fn a_download_that_takes_over_is_not_ended_by_the_run_before() {
    let c = Console::start("runs-over");
    let src = c.d.join("console");
    numbered(&src, 200, 1000);
    let s = c.session().await;
    for (k, (abort, gap)) in [(false, 0), (true, 0), (false, 20), (true, 20)]
        .into_iter()
        .enumerate()
    {
        let (job, to) = ([0x20 + k as u8; 16], c.d.join(format!("got{k}")));
        c.srv.knob("walk_gap_ms", 0);
        c.srv.knob("read_gap_ms", 10); // the first run takes two seconds
        let (reads, mut link, o) = (c.srv.small_reads(), s.job(job), receive(&c.d));
        let (from, into) = (src.clone(), to.clone());
        let first = tokio::spawn(async move {
            let _ = fetch(&mut link, &from, &into, o).await;
        });
        until("the first run is at work", || c.srv.small_reads() > reads).await;
        c.srv.knob("walk_gap_ms", gap); // after every 64 files: the node is still listing them
        c.srv.knob("read_gap_ms", 0);
        if abort {
            first.abort();
        }
        let r = fetch(&mut s.job(job), &src, &to, receive(&c.d)).await;
        let what = format!("the first run aborted: {abort}, the listing slowed by {gap} ms");
        assert!(matches!(&r, Ok(r) if r.files == 200), "{what}: {r:?}");
    }
}

/// The same for an upload, begun anew while its first run waits for the node's map.
#[tokio::test]
async fn an_upload_that_takes_over_is_not_ended_by_the_run_before() {
    let c = Console::start("runs-over-up");
    let src = c.d.join("src");
    numbered(&src, 50, 1000);
    let s = c.session().await;
    for (k, abort) in [false, true].into_iter().enumerate() {
        let job = [0x28 + k as u8; 16];
        let to = c.d.join(format!("dest{k}")).to_str().unwrap().to_string();
        c.srv.set_map_delay_ms(300);
        let (mut link, from, o) = (s.job(job), src.clone(), SendOptions::upload(&to));
        let first = tokio::spawn(async move {
            let _ = push(&mut link, &from, o).await;
        });
        until("the node has the first run's job", || {
            c.srv.job_attached(job) == 1
        })
        .await;
        tokio::time::sleep(Duration::from_millis(50)).await; // and its list
        let (m, source) = listed(&src);
        if abort {
            first.abort();
        }
        c.srv.set_map_delay_ms(0);
        let mut link = s.job(job);
        let second = send_job(&mut link, m, source, SendOptions::upload(&to));
        let r = tokio::time::timeout(LIMIT, second)
            .await
            .expect("the upload stands still");
        assert!(
            matches!(&r, Ok(r) if r.status == gen::STATUS_OK && r.files == 50),
            "the first run aborted: {abort}: {r:?}"
        );
    }
}

/// `job.cancel` is answered before the node has let go of the job (its drive may take long to answer a read). The same
/// download begun again then was refused, "this job is still closing".
#[tokio::test(flavor = "multi_thread")]
async fn a_download_cancelled_on_the_node_can_begin_again_at_once() {
    let c = Console::start("runs-rpc");
    let (src, to) = (c.d.join("console"), c.d.join("got"));
    numbered(&src, 100, 1000);
    let s = c.session().await;
    let job = [0x2a; 16];
    c.srv.knob("read_gap_ms", 400);
    let (mut link, from, into, o) = (s.job(job), src.clone(), to.clone(), receive(&c.d));
    let first =
        tokio::spawn(async move { fetch(&mut link, &from, &into, o).await.map(|r| r.files) });
    until("the node reads", || c.srv.small_reads() > 0).await;
    let body = gen::JobRef { job_id: job }.to_bytes().unwrap();
    let r = s.rpc(gen::METHOD_JOB_CANCEL, &body).await.unwrap();
    assert_eq!(r.status, gen::STATUS_OK);
    let told = first.await.unwrap();
    assert!(
        matches!(&told, Err(SendError::Refused { status, .. }) if *status == gen::ERR_CANCELLED),
        "{told:?}"
    );
    c.srv.knob("read_gap_ms", 0);
    let r = fetch(&mut s.job(job), &src, &to, receive(&c.d)).await;
    assert_eq!(r.unwrap().files, 100);
}

// ---- a cancel while the node still opens the job -----------------------------------------

/// The download `job` of `src`, opened by hand: how many files its list has.
async fn files_listed(s: &Session, job: [u8; 16], src: &Path) -> u32 {
    let mut link = s.job(job);
    link.control.send(&open_of(job, src)).await.unwrap();
    let end: ManifestEnd = control_of(&mut link, ManifestEnd::TYPE)
        .await
        .decode()
        .unwrap();
    end.files
}

/// A folder's listing outlives its session, for the next one. But not the user's Stop: a download cancelled while the node
/// listed its folder left the listing to the next run, which did not see what had come since and ended well without it.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_after_a_stop_during_the_listing_sees_what_is_new() {
    let c = Console::start("runs-fresh");
    let src = c.d.join("console");
    numbered(&src, 300, 10);
    c.srv.knob("walk_gap_ms", 120); // before the first file and after every 64: 0.6 s
    c.srv.knob("walk_slow_ms", 100); // slow enough to be kept for the next session
    for (k, lost) in [false, true].into_iter().enumerate() {
        // `lost`: the link broke during the listing, and the user stops the session after it, which waits for that listing.
        let job = [0x30 + k as u8; 16];
        c.srv.knob("walks", 0);
        let proxy = c.proxy(ChaosConfig::default()).await;
        let mut s = c.session_at(&proxy.addr.to_string()).await;
        s.job(job).control.send(&open_of(job, &src)).await.unwrap();
        until("the node lists the folder", || c.srv.walks() == 1).await;
        if lost {
            proxy.kill_all();
            s = c.session().await;
            s.job(job).control.send(&open_of(job, &src)).await.unwrap();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        tokio::time::sleep(Duration::from_millis(150)).await; // it is past the first files
        s.job(job).control.send(&cancel_of(job)).await.unwrap();
        if !lost {
            s.close().await;
            s = c.session().await;
        }
        std::fs::write(src.join(format!("new{k}")), b"new").unwrap();
        let n = files_listed(&s, job, &src).await;
        assert_eq!(n, 301 + k as u32, "the link broke before: {lost}");
    }
}

/// The same for a run that the node itself ends as failed: here a block that arrives damaged every time.
#[tokio::test(flavor = "multi_thread")]
async fn a_run_after_a_failed_one_sees_what_is_new() {
    let c = Console::start("runs-failed");
    let src = c.d.join("console");
    numbered(&src, 300, 10);
    std::fs::write(src.join("a-big-one"), vec![7u8; 3 << 20]).unwrap(); // number 0 of the list
    c.srv.knob("walk_gap_ms", 20);
    c.srv.knob("walk_slow_ms", 50);
    let job = [0x33; 16];
    let s = c.session().await;
    let mut link = s.job(job);
    link.control.send(&open_of(job, &src)).await.unwrap();
    control_of(&mut link, ManifestEnd::TYPE).await;
    let map = JobMap {
        job_id: job,
        last: 1,
        ..Default::default()
    };
    link.control.send(&map).await.unwrap();
    for _ in 0..8 {
        let again = gen::FileRetry {
            job_id: job,
            file_id: 0,
            reason: gen::RETRY_VERIFY,
            offset: Some(0),
            len: Some(1 << 20),
        };
        link.control.send(&again).await.unwrap();
    }
    let end: JobCancel = control_of(&mut link, JobCancel::TYPE)
        .await
        .decode()
        .unwrap();
    assert_eq!(end.reason, gen::ERR_VERIFY);
    s.close().await;
    std::fs::write(src.join("new"), b"new").unwrap();
    assert_eq!(files_listed(&c.session().await, job, &src).await, 302);
}

/// The receiving program is killed and started again at once. For the node that looked like a broken link: it gave the new run the
/// list of the one before, and what was new in the folder was missing in a download that said "done".
#[tokio::test(flavor = "multi_thread")]
async fn a_program_that_was_started_again_sees_what_is_new() {
    let c = Console::start("runs-killed");
    let src = c.d.join("console");
    numbered(&src, 300, 10);
    c.srv.knob("walk_gap_ms", 120); // the folder takes 0.6 s to list: long enough to be kept for the next session
    c.srv.knob("walk_slow_ms", 100);
    let job = [0x34; 16];
    // (its run, whether it gets the list before its connection is gone, the files in that)
    for (n, (run, whole, files)) in [
        (0x0001_0000, true, 301),
        (0x0001_0001, true, 301), // the same program after a broken link goes on with the list it had
        (0x0002_0000, true, 303),
        (0x0003_0000, false, 0), // killed while the folder is listed
        (0x0004_0000, true, 305),
    ]
    .into_iter()
    .enumerate()
    {
        std::fs::write(src.join(format!("a-new-{n}")), b"new").unwrap();
        let proxy = c.proxy(ChaosConfig::default()).await;
        let s = c.session_at(&proxy.addr.to_string()).await;
        let mut link = s.job(job);
        let open = JobOpen {
            run: Some(run),
            ..open_of(job, &src)
        };
        link.control.send(&open).await.unwrap();
        if whole {
            let end = control_of(&mut link, ManifestEnd::TYPE).await;
            let end: ManifestEnd = end.decode().unwrap();
            assert_eq!(end.files, files, "run {run:#x}");
        } else {
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        proxy.kill_all();
        tokio::time::sleep(Duration::from_millis(200)).await; // the node has noticed
    }
}

/// The node's answer to a `JobOpen` may be late (it writes a line to its log first, on a drive that may be busy). The file
/// list overtook it; the receiver takes a list before the answer for an earlier run's, threw it away and waited for ever.
#[tokio::test(flavor = "multi_thread")]
async fn a_download_whose_answer_is_late_gets_its_list() {
    let c = Console::start("runs-answer");
    let (src, to) = (c.d.join("console"), c.d.join("got"));
    numbered(&src, 100, 1000);
    c.srv.knob("ack_delay_ms", 200);
    let s = c.session().await;
    let r = fetch(&mut s.job([0x34; 16]), &src, &to, receive(&c.d)).await;
    assert_eq!(r.unwrap().files, 100);
}

// ---- jobs whose device has gone ----------------------------------------------------------

/// The frames about a job that come on `link` until `last` holds for one.
async fn frames_until(link: &mut JobLink, mut last: impl FnMut(&Frame) -> bool) -> Vec<Frame> {
    let mut got = Vec::new();
    loop {
        let next = tokio::time::timeout(LIMIT, link.rx.recv());
        match next
            .await
            .expect("no such control frame")
            .expect("the link closed")
        {
            Inbound::Control(f) => {
                let over = last(&f);
                got.push(f);
                if over {
                    return got;
                }
            }
            Inbound::Closed(why) => panic!("the session ended: {why}"),
            _ => {}
        }
    }
}

fn upload_of(job: [u8; 16], to: &Path) -> JobOpen {
    JobOpen {
        job_id: job,
        kind: gen::JOB_UPLOAD,
        root: to.to_str().unwrap().into(),
        ..Default::default()
    }
}

/// Sends the list `m` of the upload `job`, as a sender does once its `JobOpen` was answered.
async fn send_list(link: &JobLink, m: &Manifest) {
    for p in m.pages(link.job_id) {
        link.control.send(&p).await.unwrap();
    }
    let end = ManifestEnd {
        job_id: link.job_id,
        files: m.files(),
        bytes: m.bytes(),
        manifest_hash: m.hash(),
        first_seq: None,
    };
    link.control.send(&end).await.unwrap();
}

/// A device whose link broke comes back while the node still writes what it had sent. The window that this frees was told
/// before the answer to its `JobOpen`, which names the whole window there is: the sender has to pass over what comes before
/// the answer, and its window stayed smaller by that. With a small one the upload stood still.
#[tokio::test(flavor = "multi_thread")]
async fn an_upload_taken_up_again_loses_nothing_of_its_window() {
    extern "C" {
        fn ava1_test_chunk_delay(ms: u32);
    }
    let c = Console::start("runs-window");
    let (src, to) = (c.d.join("src"), c.d.join("dest"));
    std::fs::create_dir_all(&src).unwrap();
    std::fs::write(src.join("big"), vec![5u8; 16 << 20]).unwrap();
    let (m, _) = listed(&src);
    let job = [0x41; 16];
    c.srv.knob("budget_free", 8 << 20); // all that the node has for uploads
    let s = c.session().await;
    let mut link = s.job(job);
    link.control.send(&upload_of(job, &to)).await.unwrap();
    let ack: JobOpenAck = control_of(&mut link, JobOpenAck::TYPE)
        .await
        .decode()
        .unwrap();
    assert_eq!((ack.status, ack.credit), (gen::STATUS_OK, 8 << 20));
    send_list(&link, &m).await;
    control_of(&mut link, JobMap::TYPE).await;
    let lane = link.opener().unwrap().open().await.unwrap();
    unsafe { ava1_test_chunk_delay(500) }; // the drive takes its time for each piece
    for (k, len) in [(0u64, 4 << 20), (1, 3 << 20)] {
        let chunk = gen::Chunk {
            job_id: job,
            file_id: 0,
            offset: k * (4 << 20),
            data: vec![5u8; len],
            cvs: None,
        };
        let tx = link.lane(lane).unwrap().tx;
        tx.send_raw(gen::Chunk::TYPE, 0, k as u32 + 1, chunk.to_bytes().unwrap())
            .await
            .unwrap();
        control_of(&mut link, gen::Received::TYPE).await;
    }
    drop(link);
    s.close().await;

    c.srv.knob("ack_delay_ms", 1000); // the answer is written down first, on that same drive
    let s = c.session().await;
    let mut link = s.job(job);
    link.control.send(&upload_of(job, &to)).await.unwrap();
    let (mut answered, mut window) = (false, 0);
    frames_until(&mut link, |f| {
        if f.ty == JobOpenAck::TYPE {
            answered = true;
            window = f.decode::<JobOpenAck>().unwrap().credit;
        } else if f.ty == gen::Credit::TYPE {
            assert!(answered, "a Credit before the answer to the JobOpen");
            window += f.decode::<gen::Credit>().unwrap().bytes;
        }
        window == 8 << 20
    })
    .await;
    unsafe { ava1_test_chunk_delay(0) };
}

/// What was cut off (the app was closed, the computer went to sleep) kept its share of the node for ten minutes: two uploads
/// all the memory there is for them, 32 downloads all the places for jobs, also when they were complete and only their last
/// word was lost. Every other job was refused as "busy", although nothing ran.
#[tokio::test(flavor = "multi_thread")]
async fn jobs_nobody_drives_do_not_keep_others_out() {
    let c = Console::start("runs-parked");
    let (src, got) = (c.d.join("src"), c.d.join("got"));
    numbered(&src, 5, 1000);
    let s = c.session().await;
    for n in 1..=32u8 {
        files_listed(&s, [n; 16], &src).await;
    }
    s.close().await;
    until("the node has noticed", || c.srv.job_attached([32; 16]) != 1).await;
    let s = c.session().await;
    let r = fetch(&mut s.job([33; 16]), &src, &got, receive(&c.d)).await;
    assert_eq!(r.unwrap().files, 5);

    for n in 41..=42u8 {
        let mut link = s.job([n; 16]);
        let to = c.d.join(format!("dest{n}"));
        link.control.send(&upload_of([n; 16], &to)).await.unwrap();
        let ack: JobOpenAck = control_of(&mut link, JobOpenAck::TYPE)
            .await
            .decode()
            .unwrap();
        assert_eq!(ack.status, gen::STATUS_OK, "{:?}", ack.message);
    }
    s.close().await;
    until("the node has noticed", || c.srv.job_attached([42; 16]) != 1).await;
    let s = c.session().await;
    let o = SendOptions::upload(c.d.join("dest43").to_str().unwrap());
    let r = push(&mut s.job([43; 16]), &src, o).await;
    assert_eq!(r.unwrap().status, gen::STATUS_OK);
}

/// An application that drops a download says nothing to an older node, and its session may last for days. The node held the
/// job's files and its place for as long.
#[tokio::test(flavor = "multi_thread")]
async fn a_download_whose_receiver_says_nothing_is_given_up() {
    let c = Console::start("runs-silent");
    let src = c.d.join("console");
    numbered(&src, 5, 1000);
    let s = c.session().await;
    for (job, before_the_map) in [([0x42; 16], true), ([0x43; 16], false)] {
        // An hour and ten minutes.
        c.srv
            .knob("silent_first_ms", if before_the_map { 300 } else { 60_000 });
        c.srv
            .knob("silent_ms", if before_the_map { 60_000 } else { 300 });
        let mut link = s.job(job);
        link.control.send(&open_of(job, &src)).await.unwrap();
        control_of(&mut link, ManifestEnd::TYPE).await;
        if !before_the_map {
            let map = JobMap {
                job_id: job,
                last: 1,
                ..Default::default()
            };
            link.control.send(&map).await.unwrap();
        }
        let end: JobCancel = control_of(&mut link, JobCancel::TYPE)
            .await
            .decode()
            .unwrap();
        assert_eq!(end.reason, gen::ERR_STALLED);
    }
}

// ---- sessions ----------------------------------------------------------------------------

/// The node has 16 sessions. The device that holds the last place loses its link and connects again: it was refused as "busy"
/// for its own old session until the node had found that dead, 12 seconds later.
#[tokio::test(flavor = "multi_thread")]
async fn a_device_takes_the_place_of_its_own_lost_session() {
    let d = dir("runs-places");
    let mut known = PeerStore::load(&d.join("peers")).unwrap();
    let ids: Vec<Arc<Identity>> = (0..16)
        .map(|_| Arc::new(Identity::generate().unwrap()))
        .collect();
    for id in &ids {
        known.add(id.public(), "a device").unwrap();
    }
    let mut mine = PeerStore::in_memory();
    mine.add(Identity::from_secret(SECRET).public(), "C test server")
        .unwrap();
    let mine = Arc::new(Mutex::new(mine));
    let opts = ava1_ctest::ffi::TestOpts {
        ping_ms: 200,
        dead_ms: 12_000,
        handshake_ms: 10_000,
        max_conns_per_ip: 64,
        ..Default::default()
    };
    let srv = CServer::start_with(SECRET, &d.join("peers"), opts);
    let (addr, t) = (srv.addr(), Timing::default());
    let mut held = Vec::new();
    for id in &ids {
        let s = connect(&addr, id.clone(), mine.clone(), "a device", t).await;
        held.push(s.unwrap());
    }
    let again = connect(&addr, ids[0].clone(), mine.clone(), "a device", t).await;
    assert!(again.is_ok(), "{:?}", again.err());
}

/// A server that is stopped and started again in its process (another port, other settings) was refused, "busy", for ten
/// seconds: a connection that had not said anything yet kept it, one that came in or one to a console that does not answer.
#[tokio::test(flavor = "multi_thread")]
async fn a_server_starts_again_while_connections_say_nothing() {
    let mut c = Console::start("runs-restart");
    let src = c.d.join("console");
    numbered(&src, 1, 10);
    let _port_check = tokio::net::TcpStream::connect(c.srv.addr()).await.unwrap();
    until("the node has the connection", || c.srv.conns() == 1).await;
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let s = c.session().await;
    let send = gen::C2cSend {
        job_id: [0x45; 16],
        host: "127.0.0.1".into(),
        port: silent.local_addr().unwrap().port(),
        key: [7; 32],
        token: [9; 16],
        src: src.to_str().unwrap().into(),
        dest: "/nowhere".into(),
        flags: 0,
    };
    let body = send.to_bytes().unwrap();
    let dials = tokio::spawn(async move { s.rpc(gen::METHOD_C2C_SEND, &body).await.is_ok() });
    let _called = silent.accept().await.unwrap();
    c.srv.restart_data(); // panics with the error of the start
    let _ = dials.await;
    c.session().await;
}

/// The user asks to be paired, closes the dialog and asks again within ten seconds. The node does not show the same request
/// twice, but the second session had another code: the one on the screen was refused as a wrong guess.
#[tokio::test(flavor = "multi_thread")]
async fn the_code_on_the_screen_is_good_for_the_second_try() {
    let d = dir("runs-code");
    let srv = CServer::start(SECRET, &d.join("peers"), 60, 200, 12_000, 10_000);
    let me = Arc::new(Identity::generate().unwrap());
    let peers = Arc::new(Mutex::new(PeerStore::in_memory()));
    let ask = || {
        let (me, peers) = (me.clone(), peers.clone());
        let addr = srv.addr();
        async move { connect(&addr, me, peers, "laptop", Timing::default()).await }
    };
    let first = ask().await.unwrap();
    until("the node shows a code", || srv.pair_requests().0 == 1).await;
    first.close().await;
    let mut second = ask().await.unwrap();
    assert!(second.pairing_pending());
    tokio::time::sleep(Duration::from_millis(200)).await; // a new code would be there by now
    let on_screen = srv.pair_requests().1;
    second.confirm_pairing(on_screen).await.unwrap();
}

// ---- at any moment -----------------------------------------------------------------------

/// Either node, as one round sees it: how it names the folder that the client sends to or fetches from, and where that is.
struct Place {
    addr: std::net::SocketAddr,
    me: Arc<Identity>,
    peers: Arc<Mutex<PeerStore>>,
    there: String,
    at: PathBuf,
}

/// What happens to the folder between two runs; `names` are its files. A file written anew gets a later date.
fn disturb(r: &mut Rng, src: &Path, names: &mut Vec<String>, clock: &mut u64) {
    for _ in 0..r.within(0, 4) {
        let k = r.within(0, names.len() as u64) as usize;
        match r.within(0, 3) {
            0 if names.len() > 5 => std::fs::remove_file(src.join(names.swap_remove(k))).unwrap(),
            1 => write_some(r, src, &names[k].clone(), clock),
            _ => {
                // Anywhere in the list: the files behind it get other numbers.
                let name = format!("d{}/n{clock}", r.within(0, 9));
                write_some(r, src, &name, clock);
                names.push(name);
            }
        }
    }
}

fn write_some(r: &mut Rng, src: &Path, name: &str, clock: &mut u64) {
    let len = match r.within(0, 20) {
        0 => 0,
        1 => 256 << 10,
        2..=4 => r.within(1 << 20, 3 << 20),
        5 => r.within(9 << 20, (9 << 20) + 9),
        _ => r.within(1, 6000),
    };
    let p = src.join(name);
    jobs::fill(&p, len as usize, r.next());
    *clock += 1;
    let f = std::fs::File::options().write(true).open(&p).unwrap();
    f.set_modified(std::time::UNIX_EPOCH + Duration::from_secs(1_700_000_000 + *clock))
        .unwrap();
}

/// One job in several runs, each ended in one of the ways an application has, over a link that may be slow and lose lanes,
/// while the folder changes; then one that is left alone. It has to end well, with what the folder holds by then.
async fn any_moment(seed: u64, d: &Path, p: &Place) -> Result<(), String> {
    let mut r = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    for _ in 0..5 {
        r.next();
    }
    let upload = r.one_in(2);
    let (src, to) = if upload {
        (d.join("mine"), p.at.clone())
    } else {
        (p.at.clone(), d.join("got"))
    };
    let (mut names, mut clock) = (Vec::new(), 0);
    for i in 0..r.within(5, 60) {
        let name = format!("d{}/f{i:03}", i % 5);
        write_some(&mut r, &src, &name, &mut clock);
        names.push(name);
    }
    let cfg = ChaosConfig {
        delay: Duration::from_millis(if r.one_in(2) { r.within(0, 5) } else { 0 }), // for each 16 KiB
        link_bytes_per_sec: r.one_in(2).then(|| r.within(10, 80) << 20),
        ..Default::default()
    };
    let proxy = Arc::new(ChaosProxy::start(p.addr, cfg).await.unwrap());
    let session = async || {
        let (me, peers) = (p.me.clone(), p.peers.clone());
        let t = Timing::default();
        let s = connect(&proxy.addr.to_string(), me, peers, "rust", t).await;
        Arc::new(s.unwrap())
    };
    let (ordered, persist) = (r.one_in(3), r.one_in(2));
    let mut job = [0x77; 16];
    job[..8].copy_from_slice(&seed.to_le_bytes());
    let (there, jobs, hashes) = (p.there.clone(), d.join("jobs"), d.join("hashes"));
    let run = |s: &Arc<Session>| {
        let (s, src, to, there) = (s.clone(), src.clone(), to.clone(), there.clone());
        let (jobs, hashes) = (jobs.clone(), persist.then(|| hashes.clone()));
        let cancel = Arc::<std::sync::atomic::AtomicBool>::default();
        let stop = cancel.clone();
        let task = async move {
            let mut link = s.job(job);
            if upload {
                let mut o = SendOptions::upload(&there);
                (o.cancel, o.persist) = (cancel, hashes);
                let (m, source) = listed(&src);
                let r = send_job(&mut link, m, source, o).await;
                return r.map(|r| r.status);
            }
            let mut o = receive(&jobs);
            (o.cancel, o.ordered) = (cancel, ordered);
            o.flags = if ordered { gen::JF_ORDERED } else { 0 };
            let sink = Arc::new(ava1::recv::LocalSink::new(to, false));
            let r = ava1::recv::download_job(&mut link, &there, o.flags, sink, o).await;
            r.map(|_| gen::STATUS_OK)
        };
        (tokio::spawn(task), stop)
    };
    let what = if upload { "upload" } else { "download" };
    let mut said = format!("{what}, {} files:", names.len());
    let (mut s, mut left) = (session().await, Vec::new());
    for _ in 0..r.within(1, 7) {
        let after = [3_000, 40_000, 500_000][r.within(0, 3) as usize];
        let after = Duration::from_micros(r.within(0, after));
        let (task, stop) = run(&s);
        tokio::time::sleep(after).await;
        if r.one_in(3) {
            proxy.kill_newest_lane();
        }
        let how =
            ["stopped", "dropped", "aborted", "left", "session gone"][r.within(0, 5) as usize];
        said += &format!(" {how} after {after:?},");
        match how {
            "stopped" => {
                stop.store(true, Ordering::Relaxed);
                let _ = task.await;
            }
            "dropped" => {
                task.abort();
                let _ = task.await;
            }
            "aborted" => task.abort(), // and nobody waits for it
            "left" => left.push((task, stop)),
            _ => {
                task.abort();
                s = session().await;
            }
        }
        disturb(&mut r, &src, &mut names, &mut clock);
    }
    let (t, mut answers) = (Instant::now(), Vec::new());
    loop {
        match tokio::time::timeout(LIMIT, run(&s).0).await {
            Err(_) => return Err(format!("{said} stands still; before: {answers:?}")),
            Ok(Ok(Ok(gen::STATUS_OK))) => break,
            Ok(Ok(Err(SendError::Disconnected(_)))) => s = session().await,
            Ok(r) => answers.push(format!("{r:?}")),
        }
        if t.elapsed() > LIMIT {
            return Err(format!("{said} no end: {answers:?}"));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    for (task, stop) in left {
        stop.store(true, Ordering::Relaxed);
        let _ = tokio::time::timeout(Duration::from_secs(5), task).await;
    }
    let wrong: Vec<&String> = names
        .iter()
        .filter(|n| std::fs::read(src.join(n)).ok() != std::fs::read(to.join(n)).ok())
        .collect();
    if wrong.is_empty() {
        return Ok(());
    }
    let some = &wrong[..wrong.len().min(4)];
    Err(format!(
        "{said} done, {} files wrong: {some:?}",
        wrong.len()
    ))
}

/// Uploads and downloads that are stopped, dropped, aborted, replaced or lose their session at any moment, and begun again at
/// once while their folder changes, with the C node and the Rust node in turn. It takes minutes to find anything: run it with
/// `SOAK_S=300 cargo test -p ava1-ctest --test audit_1036_runs -- --ignored --nocapture`; `SOAK_SEED` is the first round's
/// seed (each round adds one), and a round that fails prints its own.
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn runs_end_right_whenever_they_are_stopped() {
    let c = Console::start("runs-any");
    let (share, id) = (c.d.join("share"), Identity::generate().unwrap());
    std::fs::create_dir(&share).unwrap();
    let mut known = PeerStore::in_memory();
    known.add(c.me.public(), "rust").unwrap();
    c.peers.lock().unwrap().add(id.public(), "node").unwrap();
    let host = ava1::host::FolderHost {
        root: share.clone(),
        jobs_dir: c.d.join("their-jobs"),
    };
    let rpc: ava1::server::RpcHandler = Box::new(|_, _| ava1::session::RpcReply {
        status: gen::ERR_UNKNOWN_METHOD,
        body: Vec::new(),
    });
    let ctx = ava1::server::ServerCtx::new(id, "node", known, rpc).with_jobs(Arc::new(host));
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rust_node = l.local_addr().unwrap();
    tokio::spawn(ava1::server::serve(l, Arc::new(ctx)));
    let (t, mut seed) = (Instant::now(), number("SOAK_SEED", 1));
    let (limit, mut rounds, mut bad) = (number("SOAK_S", 60), 0, Vec::new());
    while t.elapsed() < Duration::from_secs(limit) {
        let (name, d) = (format!("r{seed}"), c.d.join(format!("round{seed}")));
        let at = share.join(&name);
        let (addr, there) = if seed % 2 == 0 {
            (rust_node, name.clone())
        } else {
            (c.srv.addr().parse().unwrap(), at.to_str().unwrap().into())
        };
        let p = Place {
            addr,
            me: c.me.clone(),
            peers: c.peers.clone(),
            there,
            at,
        };
        if let Err(e) = any_moment(seed, &d, &p).await {
            eprintln!("SOAK_SEED={seed}: {e}");
            bad.push(seed);
        }
        let _ = std::fs::remove_dir_all(&d);
        let _ = std::fs::remove_dir_all(&p.at);
        (seed, rounds) = (seed + 1, rounds + 1);
    }
    eprintln!("{rounds} rounds, failed: {bad:?}");
    assert!(bad.is_empty());
}
