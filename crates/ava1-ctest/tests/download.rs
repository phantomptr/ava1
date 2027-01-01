#![cfg(unix)]
//! Downloads, C sender (ava1_send.c) → Rust receiver (ava1::recv). The four core
//! tests — a folder, a single ordered file, a resume from the engine's journal, a
//! refusal — plus the empty-folder test, and the hardening tests: the C sender's window rules (SPEC.md §12.3–§12.4) driven step by step, a transient send
//! failure, failed writer starts, and the wire Resume's re-attach.
mod common;

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use ava1::gen::{
    self, Durable, JobCancel, JobDone, JobMap, JobOpen, JobOpenAck, ManifestEnd, Received, Resume,
};
use ava1::recv::{download_job, LocalSink, RecvOptions};
use ava1::router::{Inbound, JobLink};
use ava1::send::Progress;
use ava1::session::connect;
use ava1::wire::{FrameMessage, Message};
use ava1_ctest::{
    CSendWindow, CServer, C_E_CLOSED, C_E_IO, C_E_TOOLONG, SETTLE_EXIT, SETTLE_FATAL, SETTLE_GO_ON,
};
use common::*;

/// How long one download may take before the test fails it: a missing signal (a dead
/// job, a stalled sender) fails instead of hanging the round. Every real download here
/// finishes far below this.
const DL_DEADLINE: Duration = Duration::from_secs(300);

fn ro(jobs: &std::path::Path, ordered: bool) -> RecvOptions {
    RecvOptions {
        credit: 64 << 20,
        flags: 0, // `download_job` overwrites it with the flags argument
        jobs_dir: jobs.into(),
        ordered,
        progress: Arc::default(),
        cancel: Arc::default(),
        progress_deadline: None,
    }
}

async fn download(
    link: &mut ava1::router::JobLink,
    src: &str,
    flags: u32,
    sink: Arc<LocalSink>,
    o: RecvOptions,
) -> Result<ava1::recv::RecvReport, ava1::send::SendError> {
    tokio::time::timeout(DL_DEADLINE, download_job(link, src, flags, sink, o))
        .await
        .expect("the download did not finish within DL_DEADLINE")
}

#[tokio::test(flavor = "multi_thread")]
async fn a_folder_downloads_from_the_c_sender() {
    ava1_ctest::c_set_read_allowed(true);
    let d = dir("dl-folder");
    let src = d.join("console/game");
    write_tree(&src, 2000, |i| {
        if i % 400 == 0 {
            (6 << 20) + i
        } else {
            i % 3000
        }
    });
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = CServer::start_data(
        SECRET,
        &d.join("peers"),
        &d.join("jobs"),
        200,
        2000,
        2000,
        0,
    );
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    let mut link = s.job([0x61; 16]);
    let sink = Arc::new(LocalSink::new(d.join("got"), false));
    let r = download(
        &mut link,
        src.to_str().unwrap(),
        0,
        sink,
        ro(&d.join("ejobs"), false),
    )
    .await
    .unwrap();
    assert_eq!(r.files, 2000);
    assert!(same_tree(&src, &d.join("got")));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_single_file_downloads_in_order() {
    ava1_ctest::c_set_read_allowed(true);
    let d = dir("dl-single");
    let f = d.join("console/a.pkg");
    std::fs::create_dir_all(f.parent().unwrap()).unwrap();
    std::fs::write(
        &f,
        (0..(40 << 20) + 9)
            .map(|i| (i * 5) as u8)
            .collect::<Vec<u8>>(),
    )
    .unwrap();
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = CServer::start_data(
        SECRET,
        &d.join("peers"),
        &d.join("jobs"),
        200,
        2000,
        2000,
        0,
    );
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    let mut link = s.job([0x62; 16]);
    let sink = Arc::new(LocalSink::new(d.join("a.pkg"), true));
    download(
        &mut link,
        f.to_str().unwrap(),
        gen::JF_ORDERED,
        sink,
        ro(&d.join("ejobs"), true),
    )
    .await
    .unwrap();
    assert_eq!(
        std::fs::read(d.join("a.pkg")).unwrap(),
        std::fs::read(&f).unwrap()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_download_resumes_from_the_engine_journal() {
    ava1_ctest::c_set_read_allowed(true);
    let d = dir("dl-resume");
    let f = d.join("console/big.bin");
    std::fs::create_dir_all(f.parent().unwrap()).unwrap();
    // Big enough that the cancel below comes before its end, however fast the sender is.
    let mut big: Vec<u8> = (0..(1u32 << 20) + 7)
        .map(|i| (i.wrapping_mul(13) >> 3) as u8)
        .collect();
    big = big.repeat(512);
    big.truncate(512 << 20);
    std::fs::write(&f, &big).unwrap();
    drop(big);
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = CServer::start_data(
        SECRET,
        &d.join("peers"),
        &d.join("jobs"),
        200,
        2000,
        2000,
        0,
    );
    let progress = Arc::new(Progress::default());
    {
        let s = connect(&srv.addr(), me.clone(), mine.clone(), "rust", calm())
            .await
            .unwrap();
        let mut link = s.job([0x63; 16]);
        let sink = Arc::new(LocalSink::new(d.join("big.bin"), true));
        let mut o = ro(&d.join("ejobs"), false);
        o.progress = progress.clone();
        let pg = progress.clone();
        let cancel = o.cancel.clone();
        let poll = tokio::spawn(async move {
            let t = std::time::Instant::now();
            while pg.bytes_durable.load(Ordering::Relaxed) < 48 << 20 {
                assert!(
                    t.elapsed() < DL_DEADLINE,
                    "the first download never made 48 MiB durable"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            cancel.store(true, Ordering::Relaxed);
        });
        assert!(download(&mut link, f.to_str().unwrap(), 0, sink, o)
            .await
            .is_err());
        poll.await.unwrap();
    }
    let durable_before = progress.bytes_durable.load(Ordering::Relaxed);
    // Count what the C sender reads for the second run only: the first one's reader may still queue the
    // chunk it was reading when the cancel came.
    loop {
        srv.knob("chunk_bytes", 0);
        tokio::time::sleep(Duration::from_millis(500)).await;
        if srv.sent_chunk_bytes() == 0 {
            break;
        }
    }
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    let mut link = s.job([0x63; 16]);
    let sink = Arc::new(LocalSink::new(d.join("big.bin"), true));
    let o2 = ro(&d.join("ejobs"), false);
    let pg2 = o2.progress.clone();
    download(&mut link, f.to_str().unwrap(), 0, sink, o2)
        .await
        .unwrap();
    assert!(pg2.bytes_durable.load(Ordering::Relaxed) >= 512 << 20);
    // The C sender's durable-range skip did skip: the first run was cancelled only once
    // at least 48 MiB were durable, so the resumed run sends at most the other 464 MiB
    // (plus each Chunk's few bytes of framing). Without this, a sender that ignored the
    // map's ranges and re-sent all 512 MiB would pass (only a false skip was pinned, by
    // the byte compare below).
    let sent = srv.sent_chunk_bytes();
    assert!(durable_before >= 48 << 20, "{durable_before}");
    assert!(sent > 0, "the resumed run sent nothing");
    assert!(
        sent <= (464 << 20) + (64 << 10),
        "the resumed run re-sent durable bytes: {sent} sent"
    );
    assert_eq!(
        std::fs::read(d.join("big.bin")).unwrap(),
        std::fs::read(&f).unwrap()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn reading_outside_the_allowed_roots_is_refused() {
    ava1_ctest::c_set_read_allowed(true);
    let d = dir("dl-refuse");
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = CServer::start_data(
        SECRET,
        &d.join("peers"),
        &d.join("jobs"),
        200,
        2000,
        2000,
        0,
    );
    ava1_ctest::c_set_read_allowed(false);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    let mut link = s.job([0x64; 16]);
    let sink = Arc::new(LocalSink::new(d.join("x"), false));
    let e = download(&mut link, "/etc", 0, sink, ro(&d.join("ejobs"), false))
        .await
        .unwrap_err();
    ava1_ctest::c_set_read_allowed(true);
    assert!(matches!(e, ava1::send::SendError::Refused { status, .. } if status == gen::ERR_PATH));
}

/// R3: an empty directory is a real tree shape — no manifest page, just ManifestEnd.
#[tokio::test(flavor = "multi_thread")]
async fn an_empty_folder_downloads() {
    ava1_ctest::c_set_read_allowed(true);
    let d = dir("dl-empty");
    let src = d.join("console/game");
    std::fs::create_dir_all(&src).unwrap();
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = CServer::start_data(
        SECRET,
        &d.join("peers"),
        &d.join("jobs"),
        200,
        2000,
        2000,
        0,
    );
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    let mut link = s.job([0x65; 16]);
    let sink = Arc::new(LocalSink::new(d.join("got"), false));
    let r = download(
        &mut link,
        src.to_str().unwrap(),
        0,
        sink,
        ro(&d.join("ejobs"), false),
    )
    .await
    .unwrap();
    assert_eq!(r.files, 0);
    assert!(d.join("got").exists());
}

// ---- the C sender's window, step by step ---------------------------------------------

/// Finding 1 (SPEC.md §12.3): a frame the writer handed to the socket may have reached
/// the receiver, so its lane's death must not return its charge — the sender would spend
/// the same window twice and the receiver's ERR_CREDIT would fail a healthy job. The
/// pre-fix sender refunded every in-flight frame of the dead lane.
#[test]
fn a_lane_death_keeps_the_charge_of_a_frame_the_writer_sent() {
    let w = CSendWindow::new(100);
    w.lane(1, true);
    assert_eq!(w.put(60), 0);
    let seq = w.take(1).expect("the frame fits");
    assert_eq!(w.settle(seq, 0), SETTLE_GO_ON);
    w.lane(1, false);
    let st = w.state();
    assert_eq!(st.credit, 40, "a lane death released a sent frame's charge");
    assert_eq!(
        (st.ready, st.inflight),
        (1, 0),
        "the frame is requeued for a re-send"
    );
    w.lane(2, true);
    assert_eq!(
        w.take(2),
        None,
        "the dead lane's bytes would be spent twice"
    );
    w.received(seq); // it had arrived after all: the receiver charged it...
    assert_eq!(w.state().credit, 40, "a late Received changes nothing here");
    w.credit(60); // ...and returns the bytes after its apply
    assert_eq!(w.state().credit, 100);
    assert!(w.take(2).is_some());
}

/// What was lost with its lane was never counted by the receiver, so no Credit comes for it. Its charge comes
/// back after a while, once, and goes again should the frame have arrived after all.
#[test]
fn a_frame_lost_with_its_lane_gives_its_window_back_once() {
    let w = CSendWindow::new(100);
    w.lane(1, true);
    assert_eq!((w.put(60), w.put(30)), (0, 0));
    let (a, b) = (w.take(1).unwrap(), w.take(1).unwrap());
    assert_eq!(w.settle(a, 0), SETTLE_GO_ON);
    w.lane(1, false); // frame b is still inside the send
    assert_eq!(w.settle(b, 0), SETTLE_EXIT);
    assert_eq!(
        (w.lost(10_000), w.state().credit),
        (0, 10),
        "it may still come"
    );
    w.received(a); // frame a had arrived: its bytes come back with the receiver's Credit
    assert_eq!((w.lost(21_000), w.state().credit), (30, 40));
    assert_eq!((w.lost(21_000), w.state().credit), (0, 40), "only once");
    w.credit(60);
    assert_eq!(w.state().credit, 100);
    w.received(b); // after all: the receiver counted it, and its Credit is still to come
    assert_eq!(w.state().credit, 70);
    w.received(b);
    assert_eq!(w.state().credit, 70, "only once");
}

/// Finding 1, the frame mid-send: a lane that dies while its writer is inside the send
/// leaves that frame to the writer — requeued at once, another lane could send it and its
/// Received free the buffer the writer still reads. The writer settles it: a send that
/// completed keeps the charge (the frame may be on the wire)...
#[test]
fn a_frame_mid_send_when_its_lane_dies_is_the_writers_and_keeps_its_charge_if_sent() {
    let w = CSendWindow::new(100);
    w.lane(1, true);
    assert_eq!(w.put(60), 0);
    let seq = w.take(1).unwrap();
    w.lane(1, false); // the writer is inside ava1_server_send
    assert_eq!(w.state().ready, 0, "a frame still being sent was requeued");
    assert_eq!(w.settle(seq, 0), SETTLE_EXIT, "the writer's lane is gone");
    let st = w.state();
    assert_eq!(
        st.credit, 40,
        "a frame that left on the dead lane was released"
    );
    assert_eq!((st.ready, st.inflight), (1, 0));
}

/// ...and a send that failed never delivered a frame (a failed send writes nothing, or
/// breaks the connection mid-frame), so that charge provably comes back.
#[test]
fn a_frame_mid_send_when_its_lane_dies_is_released_if_the_send_failed() {
    let w = CSendWindow::new(100);
    w.lane(1, true);
    assert_eq!(w.put(60), 0);
    let seq = w.take(1).unwrap();
    w.lane(1, false);
    assert_eq!(w.state().ready, 0, "a frame still being sent was requeued");
    assert_eq!(w.settle(seq, C_E_CLOSED), SETTLE_EXIT);
    let st = w.state();
    assert_eq!(st.credit, 100, "a frame that never left kept its charge");
    assert_eq!((st.ready, st.inflight), (1, 0));
}

/// Finding 1: frames of many dead lanes, all confirmed late, leave the window exactly at
/// its grant. Pre-fix each lane death refunded its frames into a 256-slot ring that a
/// late Received re-charged from: past 256 refunds the ring was overwritten, the late
/// Received re-charged nothing, and the window overcounted (an over-send only the
/// receiver's ERR_CREDIT caught).
#[test]
fn many_dead_lanes_confirmed_late_leave_the_window_at_its_grant() {
    let w = CSendWindow::new(3000);
    let mut seqs = Vec::new();
    for round in 0..300u32 {
        let lane = (round % 8 + 1) as u16;
        w.lane(lane, true);
        assert_eq!(w.put(10), 0);
        let seq = w.take(lane).unwrap();
        assert_eq!(w.settle(seq, 0), SETTLE_GO_ON);
        w.lane(lane, false); // the frame may be on the wire: its charge is held
        seqs.push(seq);
    }
    assert_eq!(
        w.state().credit,
        0,
        "a dead lane's sent frames were released"
    );
    for seq in seqs {
        w.received(seq); // every one had arrived after all
    }
    w.credit(3000); // the receiver applied them all and returned the bytes
    assert_eq!(w.state().credit, 3000, "the window drifted from its grant");
}

/// Finding 2: a send error on a live lane (no lane-change follows a non-connection
/// error) must not kill the lane for good: the frame never left, so its charge comes back,
/// it is requeued, and the writer goes on. Pre-fix the writer exited with the frame
/// charged and in flight forever — a hang until the engine's deadline.
#[test]
fn a_transient_send_error_releases_the_frame_and_keeps_the_writer() {
    let w = CSendWindow::new(100);
    w.lane(1, true);
    assert_eq!(w.put(60), 0);
    let seq = w.take(1).unwrap();
    assert_eq!(
        w.settle(seq, C_E_IO),
        SETTLE_GO_ON,
        "the writer quit its live lane"
    );
    let st = w.state();
    assert_eq!(st.credit, 100, "a frame that never left kept its charge");
    assert_eq!(
        (st.ready, st.inflight),
        (1, 0),
        "the frame was not requeued"
    );
    let again = w.take(1).expect("the lane sends again");
    assert_ne!(again, seq, "a re-send takes a new seq");
    assert_eq!(w.settle(again, 0), SETTLE_GO_ON);
}

/// A frame the connection can never carry ends the job instead of retrying forever.
#[test]
fn a_frame_too_long_to_send_ends_the_job() {
    let w = CSendWindow::new(100);
    w.lane(1, true);
    assert_eq!(w.put(60), 0);
    let seq = w.take(1).unwrap();
    assert_eq!(w.settle(seq, C_E_TOOLONG), SETTLE_FATAL);
}

/// A Received that overtakes the writer's return from the send (the receiver is fast)
/// must not free the frame under the writer: the writer settles and frees it.
#[test]
fn a_received_during_the_send_leaves_the_frame_to_the_writer() {
    let w = CSendWindow::new(100);
    w.lane(1, true);
    assert_eq!(w.put(60), 0);
    let seq = w.take(1).unwrap();
    w.received(seq);
    assert_eq!(w.state().inflight, 0, "the frame is accounted as received");
    assert_eq!(
        w.settle(seq, 0),
        SETTLE_GO_ON,
        "the writer's frame was freed under it"
    );
    let st = w.state();
    assert_eq!(
        (st.credit, st.ready),
        (40, 0),
        "the charge stays until the Credit"
    );
}

/// Minor 5: Credit.bytes is peer-controlled; a plain += wraps and shrinks the window. S4: and a
/// window past 64 MiB is not used (frames in flight stay in memory until their Received).
#[test]
fn peer_credit_overflow_saturates_at_the_window_cap_instead_of_wrapping() {
    let w = CSendWindow::new(u64::MAX / 2);
    w.credit(u64::MAX);
    assert_eq!(w.state().credit, 64 << 20);
    drop(w); // one window at a time (it holds the C sender's test state)
    let w = CSendWindow::new(0);
    w.credit(40 << 20);
    w.credit(40 << 20);
    assert_eq!(w.state().credit, 64 << 20);
}

/// Minor 6: a front frame larger than the credit no longer blocks a frame behind it
/// that fits (the head-of-line credit stall); the front stays queued.
#[test]
fn a_writer_skips_a_front_frame_that_does_not_fit_and_takes_one_behind_it() {
    let w = CSendWindow::new(50);
    w.lane(1, true);
    assert_eq!(w.put(60), 0);
    assert_eq!(w.put(40), 0);
    let seq = w
        .take(1)
        .expect("the fitting frame behind the front was not taken");
    let st = w.state();
    assert_eq!((st.credit, st.ready, st.queued), (10, 1, 60));
    assert_eq!(w.settle(seq, 0), SETTLE_GO_ON);
    assert_eq!(w.take(1), None, "nothing fits: nothing is taken");
}

/// Minor 7: once the job is ending the reader's frames go, never onto the queue — the
/// read-ahead bound held only until `stopping` was set.
#[test]
fn the_reader_stops_queueing_once_the_job_is_ending() {
    let w = CSendWindow::new(0);
    w.stopping();
    for _ in 0..4 {
        assert_ne!(
            w.put(16 << 20),
            0,
            "the put was accepted after the job ended"
        );
    }
    let st = w.state();
    assert_eq!((st.ready, st.queued), (0, 0));
}

// ---- the C sender's window: end to end -----------------------------------------------

/// The deadline for these end-to-end downloads: each finishes in seconds; a
/// lane the sender abandoned hangs until this fires.
const FIX_DEADLINE: Duration = Duration::from_secs(60);

async fn fix_download(srv_knob: &[(&str, u32)], tag: &str, job: u8) {
    ava1_ctest::c_set_read_allowed(true);
    let d = dir(tag);
    let f = d.join("console/f.bin");
    std::fs::create_dir_all(f.parent().unwrap()).unwrap();
    std::fs::write(
        &f,
        (0..(24 << 20) + 5)
            .map(|i| (i * 11 + i / 977) as u8)
            .collect::<Vec<u8>>(),
    )
    .unwrap();
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = CServer::start_data(
        SECRET,
        &d.join("peers"),
        &d.join("jobs"),
        200,
        2000,
        2000,
        0,
    );
    for (k, v) in srv_knob {
        srv.knob(k, *v);
    }
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    let mut link = s.job([job; 16]);
    let sink = Arc::new(LocalSink::new(d.join("got.bin"), true));
    tokio::time::timeout(
        FIX_DEADLINE,
        download_job(
            &mut link,
            f.to_str().unwrap(),
            0,
            sink,
            ro(&d.join("ejobs"), false),
        ),
    )
    .await
    .expect("the download hung")
    .unwrap();
    assert_eq!(
        std::fs::read(d.join("got.bin")).unwrap(),
        std::fs::read(&f).unwrap()
    );
}

/// Finding 2 end to end: every lane's first send fails without writing (a transient
/// error that closes no connection, so no lane-change follows). Pre-fix each writer
/// exited with its frame charged and in flight forever, and the download hung.
#[tokio::test(flavor = "multi_thread")]
async fn a_download_survives_transient_send_failures() {
    fix_download(&[("send_fail", 8)], "dl-sendfail", 0x66).await;
}

/// Minor 8 end to end: writer starts that fail are retried on the next tick. Pre-fix
/// the lane was marked running with no writer, so with every start failing nothing was
/// ever sent.
#[tokio::test(flavor = "multi_thread")]
async fn a_download_survives_writer_starts_that_fail() {
    fix_download(&[("writer_start_fail", 24)], "dl-wstartfail", 0x67).await;
}

/// The job ends while the reader, its first pass done, is between its look at the stop flag and its wait
/// for a FileRetry. Pre-fix it missed that wakeup and slept for good, and so did whoever joined it: the
/// next open of the job (with every other download open behind it) and the node's stop, as here.
#[test]
fn a_download_that_ends_while_its_reader_is_about_to_wait_is_freed() {
    let (tx, rx) = std::sync::mpsc::channel();
    let t = std::thread::spawn(move || {
        tokio::runtime::Runtime::new()
            .unwrap()
            .block_on(fix_download(&[("retry_gap_ms", 4000)], "dl-gap", 0x68)); // stops the node at its end
        let _ = tx.send(());
    });
    if rx.recv_timeout(FIX_DEADLINE) == Err(std::sync::mpsc::RecvTimeoutError::Timeout) {
        panic!("the node did not stop: the download's reader sleeps");
    }
    t.join().unwrap();
}

/// A client goes away while its open still reads a folder (12 s here), and the device's next session opens another
/// folder under the same job id: that one is not held up by the listing nobody waits for.
#[tokio::test(flavor = "multi_thread")]
async fn an_open_whose_client_has_gone_does_not_hold_its_job_id() {
    ava1_ctest::c_set_read_allowed(true);
    let d = dir("dl-gone");
    write_tree(&d.join("console/big"), 1300, |_| 1);
    std::fs::write(d.join("console/f.bin"), b"small").unwrap();
    let (me, mine) = paired_client(&d.join("peers"));
    let (peers, jobs) = (d.join("peers"), d.join("jobs"));
    let srv = CServer::start_data(SECRET, &peers, &jobs, 200, 2000, 2000, 0);
    srv.knob("walk_gap_ms", 600);
    let open = |root: &str| JobOpen {
        job_id: [0x69; 16],
        kind: gen::JOB_DOWNLOAD,
        root: d.join(root).to_str().unwrap().into(),
        credit: Some(4 << 20),
        ..Default::default()
    };
    let a = connect(&srv.addr(), me.clone(), mine.clone(), "rust", calm())
        .await
        .unwrap();
    a.job([0x69; 16])
        .control
        .send(&open("console/big"))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    a.close().await;
    let b = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    let mut link = b.job([0x69; 16]);
    let t = std::time::Instant::now();
    // A single file: its own open reads no folder.
    link.control.send(&open("console/f.bin")).await.unwrap();
    let ack: JobOpenAck = next_control_of(&mut link, JobOpenAck::TYPE)
        .await
        .decode()
        .unwrap();
    assert_eq!(ack.status, gen::STATUS_OK, "{:?}", ack.message);
    assert!(
        t.elapsed() < Duration::from_secs(5),
        "it waited for the other one"
    );
}

async fn next_control_of(link: &mut JobLink, ty: u8) -> ava1::conn::Frame {
    loop {
        match tokio::time::timeout(Duration::from_secs(10), link.rx.recv())
            .await
            .expect("no control frame within 10 s")
            .expect("the link closed")
        {
            Inbound::Control(f) if f.ty == ty => return f,
            _ => {}
        }
    }
}

/// Finding 3: a wire Resume re-attaches the sender job to a new session whose lanes came
/// up before the attach (so no lane-change ever reached the job). Pre-fix no writer
/// started for them and nothing was ever sent.
#[tokio::test(flavor = "multi_thread")]
async fn a_wire_resume_starts_writers_for_the_lanes_already_up() {
    tokio::time::timeout(Duration::from_secs(90), async {
        ava1_ctest::c_set_read_allowed(true);
        let d = dir("dl-wire-resume");
        let f = d.join("console/f.bin");
        std::fs::create_dir_all(f.parent().unwrap()).unwrap();
        std::fs::write(&f, vec![0x5au8; 8 << 20]).unwrap();
        let (me, mine) = paired_client(&d.join("peers"));
        let srv = CServer::start_data(
            SECRET,
            &d.join("peers"),
            &d.join("jobs"),
            200,
            2000,
            2000,
            0,
        );
        let job = [0x68u8; 16];
        let hash;
        {
            // Session A opens the download and answers the map, with no lane: the
            // reader queues frames that nothing sends yet.
            let s = connect(&srv.addr(), me.clone(), mine.clone(), "rust", calm())
                .await
                .unwrap();
            let mut link = s.job(job);
            link.control
                .send(&JobOpen {
                    job_id: job,
                    kind: gen::JOB_DOWNLOAD,
                    root: f.to_str().unwrap().into(),
                    credit: Some(64 << 20),
                    ..Default::default()
                })
                .await
                .unwrap();
            let ack: JobOpenAck = next_control_of(&mut link, JobOpenAck::TYPE)
                .await
                .decode()
                .unwrap();
            assert_eq!(ack.status, 0);
            let end: ManifestEnd = next_control_of(&mut link, ManifestEnd::TYPE)
                .await
                .decode()
                .unwrap();
            hash = end.manifest_hash;
            link.control
                .send(&JobMap {
                    job_id: job,
                    status: 0,
                    last: 1,
                    ..Default::default()
                })
                .await
                .unwrap();
            tokio::time::sleep(Duration::from_millis(300)).await;
            s.close().await;
        }
        let t = std::time::Instant::now();
        while srv.job_attached(job) != 0 {
            assert!(t.elapsed() < Duration::from_secs(5), "never parked");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // Session B: the lane first, then the Resume.
        let s = connect(&srv.addr(), me, mine, "rust", calm())
            .await
            .unwrap();
        let mut link = s.job(job);
        let lane = link.opener().unwrap().open().await.unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await; // the lane-up reached no job
        link.control
            .send(&Resume {
                job_id: job,
                manifest_hash: hash,
            })
            .await
            .unwrap();
        let got = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match link.rx.recv().await {
                    Some(Inbound::Lane { lane: l, .. }) => return l,
                    Some(_) => {}
                    None => panic!("the link closed"),
                }
            }
        })
        .await
        .expect("no lane frame after the Resume: the lane's writer never started");
        assert_eq!(got, lane);
        let _ = link
            .control
            .send(&JobCancel {
                job_id: job,
                reason: 0,
            })
            .await;
    })
    .await
    .expect("the test hung");
}

/// Performance regression (T28): 2,000 tiny files downloaded from the C sender must not
/// crawl. On the console this ran at 140-300 files/s against the retired protocol's 2,150+; the root cause was the
/// receiver flushing the drive cache once per file (F_FULLFSYNC on macOS).
#[tokio::test(flavor = "multi_thread")]
async fn two_thousand_tiny_files_download_fast() {
    ava1_ctest::c_set_read_allowed(true);
    let d = dir("dl-perf");
    let src = d.join("console/tiny");
    write_tree(&src, 2000, |i| 1024 + (i * 977) % (63 * 1024));
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = CServer::start_data(
        SECRET,
        &d.join("peers"),
        &d.join("jobs"),
        200,
        2000,
        2000,
        0,
    );
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    let mut link = s.job([0x63; 16]);
    let sink = Arc::new(LocalSink::new(d.join("got"), false));
    let t = std::time::Instant::now();
    let r = download(
        &mut link,
        src.to_str().unwrap(),
        0,
        sink,
        ro(&d.join("ejobs"), false),
    )
    .await
    .unwrap();
    let secs = t.elapsed().as_secs_f64();
    let rate = r.files as f64 / secs;
    eprintln!(
        "tiny download: {} files in {secs:.2}s = {rate:.0} files/s",
        r.files
    );
    assert_eq!(r.files, 2000);
    assert!(same_tree(&src, &d.join("got")));
    // Coverage instrumentation (cargo-llvm-cov sets CARGO_LLVM_COV) slows every call several
    // times over; the floor guards the real build, so it is skipped there.
    // Shared CI runners (CI=true) have slow disks: 860 files/s measured on ubuntu-24.04 with the
    // same code that does ~2,500 here. There the floor only catches a stall.
    let floor = if std::env::var_os("CI").is_some() {
        FLOOR_FILES_PER_S / 4.0
    } else {
        FLOOR_FILES_PER_S
    };
    if std::env::var_os("CARGO_LLVM_COV").is_none() {
        assert!(rate >= floor, "{rate:.0} files/s < {floor}");
    }
}

/// Measured on a Mac (loopback): the debug build (what `cargo test` runs; blake3 and the
/// AEAD are unoptimised) does ~1,400 files/s, `--release` ~4,500-5,000. The history this
/// floor guards: the per-file full-drive flush measured 56; after the batched sync, 430 debug
/// and ~2,500-3,000 release (serial per-file writes, a 250 ms wait before the final sync);
/// the parallel bundle writes and the immediate final sync took it to today's numbers. The
/// floors sit at ~70% of healthy, above everything the earlier pipeline reached. Raised from 700 to 1,000
/// (debug) with the pack log work: 2,000 files measured 2,270-2,930 files/s on loopback, with
/// the log on or off, while this test ran alone; the whole binary's other tests run beside it.
/// Under the sanitizers (AVA1_CTEST_SANITIZE) the C runs 5-7x slower (measured 195
/// files/s): the floor there only catches a stall, not a regression of the pipeline.
const FLOOR_FILES_PER_S: f64 = if cfg!(ava1_ctest_sanitize) {
    50.0
} else if cfg!(debug_assertions) {
    1000.0
} else {
    3500.0
};

/// Large-file commit bench: many multi-group files downloaded from the C sender, so
/// every file takes the large path and pays its own `set_len`/fsync/rename commit. Prints the time
/// and rate; the assertion is correctness only (a wall-clock floor would be machine-dependent).
#[tokio::test(flavor = "multi_thread")]
async fn many_large_files_download_bench() {
    ava1_ctest::c_set_read_allowed(true);
    let d = dir("dl-large-many");
    let src = d.join("console/big");
    let n = 64usize;
    write_tree(&src, n, |i| (3 << 20) + i);
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = CServer::start_data(
        SECRET,
        &d.join("peers"),
        &d.join("jobs"),
        200,
        2000,
        2000,
        0,
    );
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    let mut link = s.job([0x64; 16]);
    let sink = Arc::new(LocalSink::new(d.join("got"), false));
    let t = std::time::Instant::now();
    let r = download(
        &mut link,
        src.to_str().unwrap(),
        0,
        sink,
        ro(&d.join("ejobs"), false),
    )
    .await
    .unwrap();
    let secs = t.elapsed().as_secs_f64();
    eprintln!(
        "large download: {} files x ~3 MiB in {secs:.2}s = {:.0} files/s",
        r.files,
        r.files as f64 / secs
    );
    assert_eq!(r.files as usize, n);
    assert!(same_tree(&src, &d.join("got")));
}

/// A receiver repeating FileRetry cannot grow the sender's list without bound: a file already
/// waiting is queued once, and once the reader has taken it, it may be asked for again.
#[test]
fn a_repeated_file_retry_is_queued_once() {
    let w = CSendWindow::new(100);
    for _ in 0..10_000 {
        assert_eq!(w.file_retry(3, 8), 0);
    }
    assert_eq!(w.file_retry(5, 8), 0);
    assert_eq!(w.retries(false), 2);
    assert_eq!(w.retries(true), 2, "the reader takes both");
    assert_eq!(w.retries(false), 0);
    assert_eq!(w.file_retry(3, 8), 0, "asked again after its re-read");
    assert_eq!(w.retries(false), 1);
    assert_eq!(
        w.file_retry(8, 8),
        1,
        "a file id past the manifest closes the session"
    );
}

/// A JobMap after the final page (`last = 1`) must not change what the sender reads: the
/// reader thread already reads the durable ranges without the job lock, so a late map that
/// grew (reallocated) a file's range set raced it. The late map is ignored; every byte the
/// first map did not cover is sent.
#[tokio::test(flavor = "multi_thread")]
async fn a_job_map_after_the_last_page_changes_nothing() {
    tokio::time::timeout(Duration::from_secs(90), async {
        ava1_ctest::c_set_read_allowed(true);
        let d = dir("dl-late-map");
        let src = d.join("console/tree");
        std::fs::create_dir_all(&src).unwrap();
        // a.bin holds the reader past its 32 MiB read-ahead while no lane drains it.
        std::fs::write(src.join("a.bin"), vec![0x11u8; 48 << 20]).unwrap();
        std::fs::write(src.join("b.bin"), vec![0x22u8; 8 << 20]).unwrap();
        let (me, mine) = paired_client(&d.join("peers"));
        let srv = CServer::start_data(
            SECRET,
            &d.join("peers"),
            &d.join("jobs"),
            200,
            2000,
            2000,
            0,
        );
        let job = [0x6bu8; 16];
        let s = connect(&srv.addr(), me, mine, "rust", calm())
            .await
            .unwrap();
        let mut link = s.job(job);
        srv.knob("chunk_bytes", 0);
        link.control
            .send(&JobOpen {
                job_id: job,
                kind: gen::JOB_DOWNLOAD,
                root: src.to_str().unwrap().into(),
                credit: Some(128 << 20),
                ..Default::default()
            })
            .await
            .unwrap();
        let ack: JobOpenAck = next_control_of(&mut link, JobOpenAck::TYPE)
            .await
            .decode()
            .unwrap();
        assert_eq!(ack.status, 0);
        next_control_of(&mut link, ManifestEnd::TYPE).await;
        link.control
            .send(&JobMap {
                job_id: job,
                status: 0,
                last: 1,
                ..Default::default()
            })
            .await
            .unwrap();
        // The reader waits inside a.bin.
        tokio::time::sleep(Duration::from_millis(300)).await;
        // A second final map claiming every file durable, in disjoint 1 MiB pieces (the
        // range set grows past its first allocation).
        let mut partial = Vec::new();
        for id in 0..3u32 {
            for k in (0..48u64).step_by(2) {
                partial.push(gen::FileRange {
                    file_id: id,
                    offset: k << 20,
                    len: 1 << 20,
                });
            }
        }
        link.control
            .send(&JobMap {
                job_id: job,
                status: 0,
                last: 1,
                partial,
                ..Default::default()
            })
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        let _lane = link.opener().unwrap().open().await.unwrap();
        let want = 56u64 << 20;
        let t = std::time::Instant::now();
        while srv.sent_chunk_bytes() < want && t.elapsed() < Duration::from_secs(20) {
            while let Ok(Some(_)) =
                tokio::time::timeout(Duration::from_millis(50), link.rx.recv()).await
            {}
        }
        // Chunk messages are counted whole (a few header bytes each over the data).
        let sent = srv.sent_chunk_bytes();
        assert!(
            sent >= want,
            "the late map changed what was read: {sent} < {want}"
        );
        let _ = link
            .control
            .send(&JobCancel {
                job_id: job,
                reason: 0,
            })
            .await;
    })
    .await
    .expect("the test hung");
}

/// S4: the opener's map names files and bytes of the manifest the C sender sent, and nothing
/// else. Pre-fix a run past the manifest was skipped silently and any number of pages of disjoint
/// ranges was stored as it came (memory without bound); now such a map ends the job.
#[tokio::test(flavor = "multi_thread")]
async fn a_map_past_the_manifest_ends_the_download() {
    tokio::time::timeout(Duration::from_secs(90), async {
        ava1_ctest::c_set_read_allowed(true);
        let d = dir("dl-bad-map");
        let src = d.join("console/tree");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::write(src.join("a.bin"), vec![0x11u8; (2 << 20) + 5]).unwrap(); // 3 groups
        let (me, mine) = paired_client(&d.join("peers"));
        let srv = CServer::start_data(
            SECRET,
            &d.join("peers"),
            &d.join("jobs"),
            200,
            2000,
            2000,
            0,
        );
        let s = connect(&srv.addr(), me, mine, "rust", calm())
            .await
            .unwrap();
        let range = |offset, len| gen::FileRange {
            file_id: 0,
            offset,
            len,
        };
        let bad: Vec<Vec<JobMap>> = vec![
            vec![JobMap {
                done: vec![gen::FileRun { first: 0, count: 2 }],
                ..Default::default()
            }],
            vec![JobMap {
                partial: vec![range(1 << 20, 2 << 20)],
                ..Default::default()
            }],
            // four disjoint ranges of a three-group file, over two pages
            vec![
                JobMap {
                    partial: vec![range(0, 1), range(10, 1)],
                    ..Default::default()
                },
                JobMap {
                    partial: vec![range(20, 1), range(30, 1)],
                    ..Default::default()
                },
            ],
        ];
        for (i, pages) in bad.into_iter().enumerate() {
            let job = [0x70 + i as u8; 16];
            let mut link = s.job(job);
            link.control
                .send(&JobOpen {
                    job_id: job,
                    kind: gen::JOB_DOWNLOAD,
                    root: src.to_str().unwrap().into(),
                    credit: Some(64 << 20),
                    ..Default::default()
                })
                .await
                .unwrap();
            let ack: JobOpenAck = next_control_of(&mut link, JobOpenAck::TYPE)
                .await
                .decode()
                .unwrap();
            assert_eq!(ack.status, 0);
            next_control_of(&mut link, ManifestEnd::TYPE).await;
            let n = pages.len();
            for (k, mut p) in pages.into_iter().enumerate() {
                p.job_id = job;
                p.last = u8::from(k + 1 == n);
                link.control.send(&p).await.unwrap();
            }
            let done: gen::JobDone = next_control_of(&mut link, gen::JobDone::TYPE)
                .await
                .decode()
                .unwrap();
            assert_eq!(
                done.status,
                gen::ERR_PROTOCOL,
                "case {i}: {:?}",
                done.message
            );
        }
    })
    .await
    .expect("the test hung");
}

/// A merge download writes a file `x` through `x.ava-part` beside it, so a source tree holding both
/// `x` and `x.ava-part` would have the two share a file (the corruption of `x`). The Rust receiver
/// refuses such a manifest with ERR_PATH, before its journal and stored manifest are written.
#[tokio::test(flavor = "multi_thread")]
async fn a_merge_download_of_a_tree_naming_a_files_part_name_is_refused_and_writes_nothing() {
    ava1_ctest::c_set_read_allowed(true);
    let d = dir("dl-part-clash");
    let src = d.join("console/tree");
    std::fs::create_dir_all(&src).unwrap();
    std::fs::write(src.join("x"), vec![0x11u8; (2 << 20) + 5]).unwrap();
    std::fs::write(src.join("x.ava-part"), b"mine").unwrap();
    let got = d.join("got");
    std::fs::create_dir_all(&got).unwrap(); // a merge into an existing folder
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = CServer::start_data(
        SECRET,
        &d.join("peers"),
        &d.join("jobs"),
        200,
        2000,
        2000,
        0,
    );
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    let job = [0x6e; 16];
    let mut link = s.job(job);
    let sink = Arc::new(LocalSink::new(got.clone(), false));
    let r = download(
        &mut link,
        src.to_str().unwrap(),
        0,
        sink,
        ro(&d.join("ejobs"), false),
    )
    .await;
    assert!(
        matches!(&r, Err(ava1::send::SendError::Refused { status, .. }) if *status == gen::ERR_PATH),
        "{r:?}"
    );
    let jdir = ava1::journal::job_dir(&d.join("ejobs"), &job);
    assert!(!jdir.join("manifest").exists(), "the manifest was stored");
    assert!(!jdir.join("journal").exists(), "the journal was written");
    assert!(
        std::fs::read_dir(&got).unwrap().next().is_none(),
        "something was written"
    );
}

/// A read policy is a prefix check on the path it is given, so a source with a `..` component
/// (or a relative one) could name a folder the policy never allowed. Downloads and
/// console-to-console sends take the upload's rule: an absolute path with no `.`, `..` or empty
/// component (SPEC.md §11.2), refused with ERR_PATH.
#[tokio::test(flavor = "multi_thread")]
async fn a_download_or_c2c_source_with_a_dotdot_or_relative_path_is_refused() {
    ava1_ctest::c_set_read_allowed(true);
    let d = dir("dl-dotdot");
    std::fs::create_dir_all(d.join("a")).unwrap();
    std::fs::write(d.join("a/f"), b"x").unwrap();
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = CServer::start_data(
        SECRET,
        &d.join("peers"),
        &d.join("jobs"),
        200,
        2000,
        2000,
        0,
    );
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    let base = d.to_str().unwrap();
    let bad = [
        format!("{base}/a/../a"),
        format!("{base}/./a"),
        format!("{base}//a"),
        format!("{base}/a/"),
        "a".to_string(),
    ];
    for (i, src) in bad.iter().enumerate() {
        let mut link = s.job([0x70 + i as u8; 16]);
        let sink = Arc::new(LocalSink::new(d.join(format!("got{i}")), false));
        let e = download(&mut link, src, 0, sink, ro(&d.join("ejobs"), false))
            .await
            .unwrap_err();
        assert!(
            matches!(e, ava1::send::SendError::Refused { status, .. } if status == gen::ERR_PATH),
            "{src}: {e:?}"
        );
        let body = gen::C2cSend {
            job_id: [0x80 + i as u8; 16],
            host: "127.0.0.1".into(),
            port: 1,
            key: [0; 32],
            token: [0; 16],
            src: src.clone(),
            dest: "/x".into(),
            flags: 0,
        };
        let r = s
            .rpc(gen::METHOD_C2C_SEND, &body.to_bytes().unwrap())
            .await
            .unwrap();
        assert_eq!(r.status, gen::ERR_PATH, "c2c {src}");
    }
}

/// SPEC.md §12.10: the link is cut every 700 ms, and to read the file once takes the console twice as long. What a
/// session has sent is not read again by the next one, so each gets on, and the download ends. Also when the console
/// forgets all of it on the way (it was restarted): then the sessions share the reading, each goes on where the last
/// one stopped.
#[tokio::test(flavor = "multi_thread")]
async fn a_download_over_a_link_that_is_cut_all_the_time_ends() {
    ava1_ctest::c_set_read_allowed(true);
    let d = dir("dl-cut");
    let f = d.join("console/big.bin");
    std::fs::create_dir_all(f.parent().unwrap()).unwrap();
    let size = (96usize << 20) + 7;
    let data: Vec<u8> = (0..size).map(|i| ((i >> 20) ^ i) as u8).collect();
    std::fs::write(&f, &data).unwrap();
    let (me, mine) = paired_client(&d.join("peers"));
    let (p, j) = (d.join("peers"), d.join("jobs"));
    let srv = CServer::start_data(SECRET, &p, &j, 200, 2000, 2000, 0);
    // Under a sanitizer everything takes longer; the session stays half of what reading the file takes.
    let slow = if cfg!(ava1_ctest_sanitize) { 5 } else { 1 };
    srv.knob("read_gap_ms", 60 * slow); // after every piece the reader reads
    srv.knob("read_bytes", 0);
    let (mut sessions, mut before, mut forgotten) = (0, 0, false);
    let report = loop {
        sessions += 1;
        assert!(sessions <= 100, "no end: {before} bytes after 100 sessions");
        let s = connect(&srv.addr(), me.clone(), mine.clone(), "rust", calm())
            .await
            .unwrap();
        let mut link = s.job([0x71; 16]);
        let o = ro(&d.join("ejobs"), false);
        let pg = o.progress.clone();
        let sink = Arc::new(LocalSink::new(d.join("big.bin"), true));
        let one = download_job(&mut link, f.to_str().unwrap(), 0, sink, o);
        match tokio::time::timeout(Duration::from_millis(700 * u64::from(slow)), one).await {
            Ok(Ok(r)) => break r,
            Ok(Err(e)) => eprintln!("session {sessions}: {e}"), // the one before is still closing
            Err(_) => {}
        }
        let now = pg.bytes_durable.load(Ordering::Relaxed);
        eprintln!(
            "session {sessions}: durable {} MiB, sent so far {} KiB, read {} MiB",
            now >> 20,
            srv.sent_chunk_bytes() >> 10,
            srv.sent_read_bytes() >> 20
        );
        before = before.max(now);
        s.close().await;
        if !forgotten && now >= 64 << 20 {
            // To read this much again takes longer than a session lasts.
            tokio::time::sleep(Duration::from_millis(500)).await; // its reader has ended
            srv.knob("forget_hashes", 1);
            forgotten = true;
        }
    };
    let read = srv.sent_read_bytes();
    srv.knob("read_gap_ms", 0);
    eprintln!("{sessions} sessions, {} MiB read", read >> 20);
    assert!(forgotten);
    assert_eq!(report.files, 1);
    assert_eq!(std::fs::read(d.join("big.bin")).unwrap(), data);
}

/// The same file, taken up once: only what is missing is read. With nothing kept (the console was restarted) all of
/// it is. When somebody wrote to the unfinished file, or put another one in its place, that is found and the block is sent
/// again: what this run remembers of it counts only for a file nobody else touched.
#[tokio::test(flavor = "multi_thread")]
async fn a_download_taken_up_again_reads_only_what_is_missing() {
    ava1_ctest::c_set_read_allowed(true);
    for tag in ["kept", "forgotten", "edited", "replaced"] {
        let forget = tag == "forgotten";
        let d = dir(&format!("dl-again-{tag}"));
        let f = d.join("console/big.bin");
        std::fs::create_dir_all(f.parent().unwrap()).unwrap();
        let size = 128usize << 20;
        let data: Vec<u8> = (0..size).map(|i| ((i >> 19) ^ i) as u8).collect();
        std::fs::write(&f, &data).unwrap();
        let (me, mine) = paired_client(&d.join("peers"));
        let (p, j) = (d.join("peers"), d.join("jobs"));
        let srv = CServer::start_data(SECRET, &p, &j, 200, 2000, 2000, 0);
        srv.knob("read_gap_ms", 25);
        {
            let s = connect(&srv.addr(), me.clone(), mine.clone(), "rust", calm())
                .await
                .unwrap();
            let mut link = s.job([0x72; 16]);
            let o = ro(&d.join("ejobs"), false);
            let (pg, cancel) = (o.progress.clone(), o.cancel.clone());
            let stop = tokio::spawn(async move {
                while pg.bytes_durable.load(Ordering::Relaxed) < 64 << 20 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                cancel.store(true, Ordering::Relaxed);
            });
            let sink = Arc::new(LocalSink::new(d.join("big.bin"), true));
            let r = download(&mut link, f.to_str().unwrap(), 0, sink, o).await;
            assert!(r.is_err(), "it ended before it was stopped");
            stop.await.unwrap();
        }
        tokio::time::sleep(Duration::from_millis(700)).await; // its reader has ended
        srv.knob("read_gap_ms", 0);
        if forget {
            srv.knob("forget_hashes", 1);
        }
        let part = d.join("big.bin.ava-part");
        let mut held = std::fs::read(&part).unwrap();
        if tag == "edited" {
            use std::os::unix::fs::FileExt;
            let w = std::fs::OpenOptions::new().write(true).open(&part).unwrap();
            let was = w.metadata().unwrap().modified().unwrap();
            w.write_all_at(&[!held[5 << 20]], 5 << 20).unwrap();
            w.set_modified(was).unwrap(); // the time of last change still tells
        } else if tag == "replaced" {
            held[7 << 20] ^= 0xff;
            std::fs::remove_file(&part).unwrap();
            std::fs::write(&part, &held).unwrap();
        }
        drop(held);
        srv.knob("read_bytes", 0);
        let s = connect(&srv.addr(), me, mine, "rust", calm())
            .await
            .unwrap();
        let mut link = s.job([0x72; 16]);
        let sink = Arc::new(LocalSink::new(d.join("big.bin"), true));
        let o = ro(&d.join("ejobs"), false);
        download(&mut link, f.to_str().unwrap(), 0, sink, o)
            .await
            .unwrap();
        let read = srv.sent_read_bytes();
        assert_eq!(std::fs::read(d.join("big.bin")).unwrap(), data);
        match tag {
            "forgotten" => assert_eq!(read, size as u64, "all of it is needed"),
            // The block that is not what came, and what was missing.
            "edited" | "replaced" => assert!(
                (1 << 20..=65 << 20).contains(&read),
                "{tag}: {read} bytes read"
            ),
            _ => assert!(read <= 64 << 20, "{read} bytes read, at most 64 MiB missed"),
        }
    }
}

/// SPEC.md §12.10: to list the folder takes the console 1.5 s, and no connection lasts longer than 0.9 s. The listing
/// goes on without one, and the sessions after it use it again, so the download ends.
#[tokio::test(flavor = "multi_thread")]
async fn a_folder_that_takes_longer_to_list_than_a_connection_lasts_downloads() {
    ava1_ctest::c_set_read_allowed(true);
    let d = dir("dl-list");
    let src = d.join("console/big");
    write_tree(&src, 1900, |i| 3000 + i);
    let (me, mine) = paired_client(&d.join("peers"));
    let (p, j) = (d.join("peers"), d.join("jobs"));
    let srv = CServer::start_data(SECRET, &p, &j, 200, 2000, 2000, 0);
    let slow = if cfg!(ava1_ctest_sanitize) { 4 } else { 1 };
    srv.knob("walk_gap_ms", 50 * slow); // every 64 entries, about 30 times
    srv.knob("walks", 0);
    let mut sessions = 0;
    loop {
        sessions += 1;
        assert!(sessions <= 60, "no end after 60 sessions");
        let s = connect(&srv.addr(), me.clone(), mine.clone(), "rust", calm())
            .await
            .unwrap();
        let mut link = s.job([0x73; 16]);
        let sink = Arc::new(LocalSink::new(d.join("got"), false));
        let o = ro(&d.join("ejobs"), false);
        let one = download_job(&mut link, src.to_str().unwrap(), 0, sink, o);
        let cut = Duration::from_millis(900 * u64::from(slow));
        let r = tokio::time::timeout(cut, one).await;
        s.close().await;
        match r {
            Ok(Ok(_)) => break,
            Ok(Err(e)) => eprintln!("session {sessions}: {e}"),
            Err(_) => {}
        }
    }
    eprintln!("{sessions} sessions, {} listings", srv.walks());
    assert!(sessions > 1, "one connection was enough");
    // Again only when a cut came after everything had arrived, right before the end.
    assert!(srv.walks() <= 3, "it was listed {} times", srv.walks());
    assert!(same_tree(&src, &d.join("got")));
}

/// SPEC.md §12.10: tiny files that all fit in one bundle, from a drive that needs 2 s to read them, over a link that is
/// cut every 0.9 s. Seen by NS2Upload on a Switch 2: nothing ever arrived.
#[tokio::test(flavor = "multi_thread")]
async fn tiny_files_from_a_slow_drive_get_through_a_link_that_is_cut_all_the_time() {
    ava1_ctest::c_set_read_allowed(true);
    let d = dir("dl-tiny-cut");
    let src = d.join("console/tiny");
    write_tree(&src, 700, |_| 50);
    let (me, mine) = paired_client(&d.join("peers"));
    let (p, j) = (d.join("peers"), d.join("jobs"));
    let srv = CServer::start_data(SECRET, &p, &j, 200, 2000, 2000, 0);
    let slow = if cfg!(ava1_ctest_sanitize) { 4 } else { 1 };
    srv.knob("read_gap_ms", 3 * slow); // after every file
    let mut sessions = 0;
    loop {
        sessions += 1;
        assert!(sessions <= 60, "no end after 60 sessions");
        let s = connect(&srv.addr(), me.clone(), mine.clone(), "rust", calm())
            .await
            .unwrap();
        let mut link = s.job([0x7a; 16]);
        let sink = Arc::new(LocalSink::new(d.join("got"), false));
        let o = ro(&d.join("ejobs"), false);
        let one = download_job(&mut link, src.to_str().unwrap(), 0, sink, o);
        let cut = Duration::from_millis(900 * u64::from(slow));
        let r = tokio::time::timeout(cut, one).await;
        s.close().await;
        if matches!(r, Ok(Ok(_))) {
            break;
        }
    }
    eprintln!("{sessions} sessions");
    assert!(sessions > 1, "one connection was enough");
    assert!(same_tree(&src, &d.join("got")));
}

/// Both lanes die while the console still lists the folder, and the control connection lives on. Seen by Emutron: the
/// download went by the lanes it had when the listing came, none, joined no new one and stood still.
#[tokio::test(flavor = "multi_thread")]
async fn lanes_that_die_while_the_folder_is_listed_are_joined_again() {
    ava1_ctest::c_set_read_allowed(true);
    let d = dir("dl-lanes-list");
    let src = d.join("console/f");
    write_tree(&src, 640, |i| 2000 + i);
    let (me, mine) = paired_client(&d.join("peers"));
    let (p, j) = (d.join("peers"), d.join("jobs"));
    let srv = CServer::start_data(SECRET, &p, &j, 200, 2000, 2000, 0);
    srv.knob("walk_gap_ms", 150); // 11 times: 1.6 s
    let proxy = ava1_chaos::ChaosProxy::start(srv.addr().parse().unwrap(), Default::default())
        .await
        .unwrap();
    let s = connect(&proxy.addr.to_string(), me, mine, "rust", calm())
        .await
        .unwrap();
    let mut link = s.job([0x7b; 16]);
    let watch = s.job([0x7c; 16]); // sees the session's lanes
    let sink = Arc::new(LocalSink::new(d.join("got"), false));
    let o = ro(&d.join("ejobs"), false);
    let run = download_job(&mut link, src.to_str().unwrap(), 0, sink, o);
    let cut = async {
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(watch.lanes().len(), 2, "the lanes are not up yet");
        proxy.kill_newest_lane();
        proxy.kill_newest_lane();
        tokio::time::sleep(Duration::from_millis(400)).await;
        assert!(watch.lanes().is_empty(), "a lane lives on");
    };
    let limit = tokio::time::timeout(Duration::from_secs(20), run);
    let (r, ()) = tokio::join!(limit, cut);
    r.expect("it stands still").unwrap();
    assert!(same_tree(&src, &d.join("got")));
}

/// A listing serves only to go on after a lost connection (SPEC.md §12.10). NS2Upload, on a Switch 2: a backup that
/// had ended, a file added, the same backup at once: it ended well, without the file.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_run_of_a_download_sees_what_is_new_in_the_folder() {
    ava1_ctest::c_set_read_allowed(true);
    let d = dir("dl-list-new");
    let src = d.join("console/f");
    write_tree(&src, 300, |_| 10);
    let (me, mine) = paired_client(&d.join("peers"));
    let (p, j) = (d.join("peers"), d.join("jobs"));
    let srv = CServer::start_data(SECRET, &p, &j, 200, 2000, 2000, 0);
    srv.knob("walk_gap_ms", 40);
    srv.knob("walk_slow_ms", 100); // so this one, 0.2 s, is worth keeping
    let connect_ = || async {
        connect(&srv.addr(), me.clone(), mine.clone(), "rust", calm())
            .await
            .unwrap()
    };
    let got = d.join("got");
    let run = |s: Arc<ava1::session::Session>, src: std::path::PathBuf| {
        let (got, ejobs) = (got.clone(), d.join("ejobs"));
        async move {
            let mut link = s.job([0x74; 16]);
            let sink = Arc::new(LocalSink::new(got, false));
            let o = ro(&ejobs, false);
            download(&mut link, src.to_str().unwrap(), 0, sink, o)
                .await
                .unwrap();
        }
    };
    // Done, then again at once: over the same session, and over a new one.
    let s = Arc::new(connect_().await);
    run(s.clone(), src.clone()).await;
    assert!(same_tree(&src, &got));
    std::fs::write(src.join("d00/new"), b"new").unwrap();
    run(s.clone(), src.clone()).await;
    assert!(
        same_tree(&src, &got),
        "same session: the new file is missing"
    );
    std::fs::write(src.join("d00/newer"), b"newer").unwrap();
    std::fs::write(src.join("d00/new"), b"written anew").unwrap();
    drop(s);
    let s = Arc::new(connect_().await);
    run(s, src.clone()).await;
    assert!(same_tree(&src, &got), "new session: something is missing");
}

/// What becomes of a job's listing, seen by the hash of the manifest the console sends: a job is opened, `then` happens
/// on its session, a file is added, and the job is opened again, on a new session unless the first goes on.
#[tokio::test(flavor = "multi_thread")]
async fn a_listing_serves_only_after_a_lost_connection() {
    ava1_ctest::c_set_read_allowed(true);
    let d = dir("dl-list-kept");
    let src = d.join("console/f");
    write_tree(&src, 300, |_| 10);
    let (me, mine) = paired_client(&d.join("peers"));
    let (p, j) = (d.join("peers"), d.join("jobs"));
    let srv = CServer::start_data(SECRET, &p, &j, 200, 2000, 2000, 0);
    srv.knob("walk_gap_ms", 40);
    srv.knob("walk_slow_ms", 100);
    srv.knob("walk_again_ms", 4000);
    let open = |s: &ava1::session::Session, job: [u8; 16]| {
        let mut link = s.job(job);
        let root = src.to_str().unwrap().to_string();
        async move {
            let q = JobOpen {
                job_id: job,
                kind: gen::JOB_DOWNLOAD,
                root,
                credit: Some(4 << 20),
                ..Default::default()
            };
            link.control.send(&q).await.unwrap();
            let end = next_control_of(&mut link, ManifestEnd::TYPE).await;
            (end.decode::<ManifestEnd>().unwrap().manifest_hash, link)
        }
    };
    // (what happens, the listing is used again)
    let cases = [
        ("cut", true),
        ("cut, long ago", false),
        ("done", false),
        ("cancelled", false),
        ("everything is there for good, then cut", false),
        ("the session goes on", false),
        ("another job", false),
        ("everything arrived, then cut", true),
        ("everything arrived, then cut, a while ago", false),
        ("cut, a while ago", true),
    ];
    for (k, (what, again)) in cases.into_iter().enumerate() {
        let job = [0x80 + k as u8; 16];
        let s = connect(&srv.addr(), me.clone(), mine.clone(), "rust", calm())
            .await
            .unwrap();
        let takes_all = matches!(k, 4 | 7 | 8);
        if takes_all {
            let link = s.job(job);
            link.opener().unwrap().open().await.unwrap();
        }
        let (before, mut link) = open(&s, job).await;
        let map = JobMap {
            job_id: job,
            last: 1,
            ..Default::default()
        };
        match k {
            2 => {
                let done = JobDone {
                    job_id: job,
                    ..Default::default()
                };
                link.control.send(&done).await.unwrap();
            }
            3 => {
                let c = JobCancel {
                    job_id: job,
                    reason: gen::ERR_CANCELLED,
                };
                link.control.send(&c).await.unwrap();
            }
            _ if takes_all => {
                link.control.send(&map).await.unwrap();
                let end = tokio::time::Instant::now() + Duration::from_millis(1000);
                while let Ok(Some(f)) = tokio::time::timeout_at(end, link.rx.recv()).await {
                    if let Inbound::Lane { lane, frame } = f {
                        let r = Received {
                            job_id: job,
                            lane,
                            seq: frame.channel,
                        };
                        link.control.send(&r).await.unwrap();
                    }
                }
                if k == 4 {
                    let all = Durable {
                        job_id: job,
                        files: vec![gen::FileRun {
                            first: 0,
                            count: 10_000,
                        }],
                        ..Default::default()
                    };
                    link.control.send(&all).await.unwrap();
                }
            }
            _ => {}
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        drop(link);
        let mut held = Some(s);
        if k != 5 {
            held.take().unwrap().close().await;
        }
        tokio::time::sleep(Duration::from_millis(match k {
            1 => 4600,
            8 | 9 => 2600,
            _ => 200,
        }))
        .await;
        std::fs::write(src.join(format!("new{k}")), b"new").unwrap();
        // (A new session of the device would end the old one.)
        let s2 = match held {
            Some(s) => s,
            None => connect(&srv.addr(), me.clone(), mine.clone(), "rust", calm())
                .await
                .unwrap(),
        };
        let (now, _link) = open(&s2, if k == 6 { [0x90; 16] } else { job }).await;
        assert_eq!(now == before, again, "{what}");
        s2.close().await;
    }
}
