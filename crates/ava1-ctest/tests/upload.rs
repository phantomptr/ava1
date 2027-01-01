#![cfg(unix)]
//! End-to-end uploads, Rust sender → C receiver, under
//! faults — lane death, payload restart/resume, slow disk under a flood of tiny files,
//! and a source that changes while the payload is down.
mod common;

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use ava1::send::Progress;
use ava1_chaos::{ChaosConfig, ChaosProxy};
use ava1_ctest::CServer;
use common::*;

const MIB: u64 = 1 << 20;

extern "C" {
    fn ava1_budget_take(want: u64, min: u64) -> u64;
    fn ava1_budget_give(n: u64);
}

/// Polls `f` every 10 ms until it holds. A timeout is a missing signal: the test fails
/// with the upload's counters (acked, durable and their gap) instead of hanging the round.
async fn wait_for(what: &str, ms: u64, pg: &Progress, mut f: impl FnMut() -> bool) {
    let t = std::time::Instant::now();
    while !f() {
        let sent = pg.bytes_sent.load(Ordering::Relaxed);
        let durable = pg.bytes_durable.load(Ordering::Relaxed);
        assert!(
            t.elapsed() < Duration::from_millis(ms),
            "timed out after {ms} ms waiting for {what}: sent={sent} durable={durable} \
             gap={} lanes={} resent={}",
            sent.saturating_sub(durable),
            pg.lanes.load(Ordering::Relaxed),
            pg.resent_bytes.load(Ordering::Relaxed),
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_folder_of_mixed_sizes_arrives_staged_and_whole() {
    let d = dir("e2e-folder");
    let src = d.join("src");
    write_tree(&src, 3000, |i| {
        if i % 500 == 0 {
            (5 * MIB) as usize + i
        } else {
            i % 4000
        }
    });
    let peers = d.join("peers");
    let (me, mine) = paired_client(&peers);
    let srv = CServer::start_data(SECRET, &peers, &d.join("jobs"), 200, 2000, 2000, 0);
    let root = d.join("dest");
    let (r, sessions) = upload(
        &srv.addr(),
        me,
        mine,
        &src,
        root.to_str().unwrap(),
        [1; 16],
        |_| {},
    )
    .await;
    assert_eq!((r.status, sessions), (0, 1));
    assert!(same_tree(&src, &root));
    assert!(!d.join("dest.ava-part").exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_single_large_file_uses_several_lanes() {
    let d = dir("e2e-single");
    let f = d.join("big.bin");
    std::fs::write(
        &f,
        (0..(96 * MIB) as usize + 5)
            .map(|i| (i * 7) as u8)
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let peers = d.join("peers");
    let (me, mine) = paired_client(&peers);
    let srv = CServer::start_data(SECRET, &peers, &d.join("jobs"), 200, 2000, 2000, 0);
    let dest = d.join("out/big.bin");
    let (r, _) = upload(
        &srv.addr(),
        me,
        mine,
        &f,
        dest.to_str().unwrap(),
        [2; 16],
        |_| {},
    )
    .await;
    assert_eq!(r.status, 0);
    assert!(r.max_lanes >= 2);
    assert_eq!(std::fs::read(&dest).unwrap(), std::fs::read(&f).unwrap());
}

#[tokio::test(flavor = "multi_thread")]
async fn lane_killed_mid_chunk_requeues_and_completes() {
    let d = dir("e2e-lanekill");
    let f = d.join("big.bin");
    std::fs::write(
        &f,
        (0..(128 * MIB) as usize)
            .map(|i| (i * 3) as u8)
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let peers = d.join("peers");
    let (me, mine) = paired_client(&peers);
    let srv = CServer::start_data(SECRET, &peers, &d.join("jobs"), 200, 2000, 2000, 0);
    let px = Arc::new(
        ChaosProxy::start(
            srv.addr().parse().unwrap(),
            ChaosConfig {
                bytes_per_sec: Some(40 * MIB),
                ..Default::default()
            },
        )
        .await
        .unwrap(),
    );
    let progress = Arc::new(Progress::default());
    let (pg, pg2) = (progress.clone(), progress.clone());
    let px2 = px.clone();
    let killer = tokio::spawn(async move {
        // Up to 8 kills, stopping once a requeued frame was resent: a kill can land on a lane
        // with nothing in flight (the newest lane idle, as under the sanitizers), which proves
        // nothing either way.
        for _ in 0..8 {
            if pg2.resent_bytes.load(Ordering::Relaxed) > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(700)).await;
            // R2: only kill while a lane is open, so the kill lands on a lane, not on
            // control (which would cost the session).
            wait_for("a lane open before a kill", 5_000, &pg2, || {
                pg2.lanes.load(Ordering::Relaxed) > 0
            })
            .await;
            px2.kill_newest_lane();
        }
    });
    let dest = d.join("out.bin");
    let (r, sessions) = upload(
        &px.addr.to_string(),
        me,
        mine,
        &f,
        dest.to_str().unwrap(),
        [3; 16],
        move |o| o.progress = pg.clone(),
    )
    .await;
    killer.await.unwrap();
    assert_eq!(r.status, 0);
    assert_eq!(
        sessions,
        1,
        "a lane kill cost the session: lanes={} sent={} durable={} resent={}",
        progress.lanes.load(Ordering::Relaxed),
        progress.bytes_sent.load(Ordering::Relaxed),
        progress.bytes_durable.load(Ordering::Relaxed),
        progress.resent_bytes.load(Ordering::Relaxed),
    );
    assert!(
        progress.resent_bytes.load(Ordering::Relaxed) > 0,
        "the dead lanes' frames were requeued"
    );
    assert_eq!(std::fs::read(&dest).unwrap(), std::fs::read(&f).unwrap());
}

/// What a dying lane had on the wire is lost, and the receiver never returns its credit. Many such deaths
/// used up the whole window: nothing could be sent, and the job stood still for ten minutes.
#[tokio::test(flavor = "multi_thread")]
async fn lanes_that_die_with_data_on_the_wire_do_not_use_up_the_window() {
    let d = dir("e2e-lostcredit");
    let f = d.join("big.bin");
    let size = 160 * MIB;
    let bytes: Vec<u8> = (0..size as usize).map(|i| (i * 13) as u8).collect();
    std::fs::write(&f, &bytes).unwrap();
    let peers = d.join("peers");
    let (me, mine) = paired_client(&peers);
    let srv = CServer::start_data(SECRET, &peers, &d.join("jobs"), 200, 2000, 2000, 0);
    // Other jobs hold most of the node's 96 MiB, so this one gets its smallest window: a few deaths are enough.
    let taken = unsafe { ava1_budget_take(88 * MIB, 88 * MIB) };
    assert_eq!(taken, 88 * MIB);
    let slow = ChaosConfig {
        bytes_per_sec: Some(40 * MIB),
        ..Default::default()
    };
    let px = Arc::new(
        ChaosProxy::start(srv.addr().parse().unwrap(), slow)
            .await
            .unwrap(),
    );
    let progress = Arc::new(Progress::default());
    let (pg, pg2, px2) = (progress.clone(), progress.clone(), px.clone());
    let killer = tokio::spawn(async move {
        for _ in 0..12 {
            tokio::time::sleep(Duration::from_millis(500)).await;
            if pg2.lanes.load(Ordering::Relaxed) > 0 {
                px2.kill_newest_lane();
            }
        }
        px2.set_bytes_per_sec(None); // from here on the network is fine
    });
    let dest = d.join("out.bin");
    let (addr, dest_s) = (px.addr.to_string(), dest.to_str().unwrap().to_string());
    let mut up = tokio::spawn(async move {
        upload(&addr, me, mine, &f, &dest_s, [8; 16], move |o| {
            o.progress = pg.clone()
        })
        .await
    });
    killer.await.unwrap();
    let r = tokio::time::timeout(Duration::from_secs(90), &mut up).await;
    unsafe { ava1_budget_give(taken) };
    let Ok(r) = r else {
        up.abort();
        panic!(
            "stood still: sent={} durable={} resent={} lanes={}",
            progress.bytes_sent.load(Ordering::Relaxed),
            progress.bytes_durable.load(Ordering::Relaxed),
            progress.resent_bytes.load(Ordering::Relaxed),
            progress.lanes.load(Ordering::Relaxed),
        );
    };
    let (r, sessions) = r.unwrap();
    assert_eq!((r.status, sessions), (0, 1));
    assert!(r.resent > 0, "no frame was lost: the test proves nothing");
    assert!(std::fs::read(&dest).unwrap() == bytes);
}

#[tokio::test(flavor = "multi_thread")]
async fn resume_after_server_restart_resends_no_durable_byte() {
    let d = dir("e2e-restart");
    let f = d.join("big.bin");
    let size = 256 * MIB;
    std::fs::write(
        &f,
        (0..size as usize)
            .map(|i| (i * 11) as u8)
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let peers = d.join("peers");
    let (me, mine) = paired_client(&peers);
    let mut srv = CServer::start_data(SECRET, &peers, &d.join("jobs"), 200, 2000, 2000, 0);
    let addr = srv.addr();
    let progress = Arc::new(Progress::default());
    let (pg, pg2) = (progress.clone(), progress.clone());
    let dest = d.join("out.bin");
    let dest_s = dest.to_str().unwrap().to_string();
    let up = tokio::spawn(async move {
        upload(&addr, me, mine, &f, &dest_s, [4; 16], move |o| {
            o.progress = pg.clone()
        })
        .await
    });
    // The kill must land behind the durable mark: some bytes have to be acked but not yet
    // durable when the payload dies, or Review Focus 3's bound has nothing to pin. In
    // Docker the sender paces with the receiver's apply, so that gap is transient (it
    // oscillates with the chunk in flight); waiting for it makes the state the test
    // examines deterministic. Expiry is a failure with the counters, never a skip.
    let mut kill = None;
    wait_for(
        "half the file durable with acked-not-durable bytes in flight",
        30_000,
        &pg2,
        || {
            let sent = pg2.bytes_sent.load(Ordering::Relaxed);
            let durable = pg2.bytes_durable.load(Ordering::Relaxed);
            if durable >= size / 2 && sent.saturating_sub(durable) > 0 {
                kill = Some((sent, durable));
            }
            kill.is_some()
        },
    )
    .await;
    let (sent_at_kill, durable_at_kill) = kill.unwrap();
    let acked_not_durable = sent_at_kill.saturating_sub(durable_at_kill);
    // R1's non-vacuity guards: the kill really landed behind the durable mark (some
    // bytes were acked but not yet durable) and ahead of the end of the file.
    assert!(
        acked_not_durable > 0,
        "acked ({sent_at_kill}) met durable ({durable_at_kill}) at the kill"
    );
    assert!(
        acked_not_durable < size / 2,
        "acked-not-durable at the kill: {acked_not_durable}"
    );
    srv.restart_data(); // the payload dies and comes back; memory gone, journal kept
    let (r, sessions) = up.await.unwrap();
    assert_eq!(r.status, 0);
    assert!(sessions >= 2);
    let resent = progress.resent_bytes.load(Ordering::Relaxed);
    // R1 (kept as an additional check): `resent_bytes` counts only frames whose `resend`
    // flag was set, and that flag is set only when a dead lane's frames are requeued. The
    // resumed session reads its frames fresh from the source (resend=false), so this is ~0
    // after a payload restart no matter what session 2 sends — it cannot carry the claim
    // on its own. The honest oracle is R2 below.
    assert!(
        resent <= acked_not_durable + 8 * MIB,
        "resent {resent}, acked-not-durable at kill {acked_not_durable}"
    );
    assert!(durable_at_kill >= size / 2);
    // R2: the honest oracle for session 2. `bytes_sent` counts acked payload bytes, so
    // `acked_end - acked_at_kill` is exactly what the resumed session delivered. The job
    // may legitimately still owe everything that was not durable at the kill (the sender
    // resumes at the durable frontier and reads the rest fresh), plus 8 MiB of slack for
    // the frame at the frontier and the snapshot race — nothing more. A sender that
    // ignored the journal and re-sent every durable byte would ack ~size in session 2;
    // the bound is strictly below size (durable_at_kill >= size/2), so that re-send fails
    // it.
    let acked_end = progress.bytes_sent.load(Ordering::Relaxed);
    let session2_acked = acked_end - sent_at_kill;
    let owed = size - durable_at_kill;
    let bound = owed + 8 * MIB;
    assert!(
        bound < size,
        "R2 bound {bound} must stay strictly below the file size {size}, or a full re-send \
         would pass it (durable at kill {durable_at_kill})"
    );
    assert!(
        session2_acked <= bound,
        "session 2 acked {session2_acked} > owed {owed} + 8 MiB slack: the sender re-sent \
         durable bytes (acked at kill {sent_at_kill}, acked at end {acked_end})"
    );
    assert_eq!(std::fs::read(&dest).unwrap().len() as u64, size);
}

#[tokio::test(flavor = "multi_thread")]
async fn tiny_flood_on_a_slow_disk_keeps_the_session_alive() {
    let d = dir("e2e-flood");
    let src = d.join("src");
    write_tree(&src, 20_000, |_| 1024);
    // Every fsync takes 2 ms: apply is far slower than the network.
    let peers = d.join("peers");
    let (me, mine) = paired_client(&peers);
    let srv = CServer::start_data(SECRET, &peers, &d.join("jobs"), 200, 2000, 2000, 2000);
    let root = d.join("dest");
    let (r, sessions) = upload(
        &srv.addr(),
        me,
        mine,
        &src,
        root.to_str().unwrap(),
        [5; 16],
        |_| {},
    )
    .await;
    assert_eq!(r.status, 0);
    assert_eq!(sessions, 1, "liveness never failed while apply was slow");
    assert!(same_tree(&src, &root));
}

#[tokio::test(flavor = "multi_thread")]
async fn changed_source_restarts_the_file_never_splices() {
    let d = dir("e2e-changed");
    let src = d.join("src");
    std::fs::create_dir_all(&src).unwrap();
    let f = src.join("v.bin");
    std::fs::write(&f, vec![0xAA; (64 * MIB) as usize]).unwrap();
    let peers = d.join("peers");
    let (me, mine) = paired_client(&peers);
    let mut srv = CServer::start_data(SECRET, &peers, &d.join("jobs"), 200, 2000, 2000, 0);
    let addr = srv.addr();
    let progress = Arc::new(Progress::default());
    let (pg, pg2) = (progress.clone(), progress.clone());
    let root = d.join("dest");
    let (src2, root_s) = (src.clone(), root.to_str().unwrap().to_string());
    let (me2, mine2) = (me.clone(), mine.clone());
    let up = tokio::spawn(async move {
        upload(&addr, me2, mine2, &src2, &root_s, [6; 16], move |o| {
            o.progress = pg.clone()
        })
        .await
    });
    wait_for("16 MiB durable", 30_000, &pg2, || {
        pg2.bytes_durable.load(Ordering::Relaxed) >= 16 * MIB
    })
    .await;
    // The file changes (new bytes, new mtime) while the payload is down.
    srv.stop_data_only();
    std::fs::write(&f, vec![0xBB; (64 * MIB) as usize]).unwrap();
    let t = std::time::SystemTime::now() + Duration::from_secs(5);
    std::fs::File::options()
        .write(true)
        .open(&f)
        .unwrap()
        .set_modified(t)
        .unwrap();
    srv.start_data_again();
    let (r, _) = up.await.unwrap();
    assert_eq!(r.status, 0);
    let out = std::fs::read(root.join("v.bin")).unwrap();
    assert!(
        out.iter().all(|b| *b == 0xBB),
        "old and new bytes were spliced"
    );
}

/// A job.cancel on the console while an upload runs must end the sender: the console tells the
/// attached session (a JobDone carrying ERR_CANCELLED), it does not just go quiet.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_on_the_console_ends_the_attached_sender() {
    cancelled_on_the_console("e2e-console-cancel", 0, 400).await;
}

/// The same while the console is still opening the upload, which takes time on a slow drive: no session has the job yet,
/// and its sender would begin it again.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancel_while_the_console_opens_the_upload_ends_the_sender() {
    cancelled_on_the_console("e2e-cancel-opening", 700, 300).await;
}

async fn cancelled_on_the_console(tag: &str, opening_ms: u32, cancel_after: u64) {
    use ava1::gen::{self, JobRef};
    use ava1::send::{send_job, SendError, SendOptions};
    use ava1::session::connect;
    use ava1::source::LocalSource;
    use ava1::wire::Message;

    let d = dir(tag);
    let src = d.join("src");
    write_tree(&src, 600, |i| 2000 + i);
    let peers = d.join("peers");
    let (me, mine) = paired_client(&peers);
    // The console syncs slowly, so the cancel lands mid-way.
    let srv = CServer::start_data(SECRET, &peers, &d.join("jobs"), 200, 2000, 2000, 3000);
    srv.knob("attach_delay_ms", opening_ms);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    let job = [0x5C; 16];
    let source = LocalSource::new(src.clone());
    let m = ava1::manifest::walk(&source, &|_: &str| false).unwrap();
    let mut link = s.job(job);
    let root = d.join("dest");
    let sending = send_job(
        &mut link,
        Arc::new(m),
        Arc::new(source),
        SendOptions::upload(root.to_str().unwrap()),
    );
    let cancel = async {
        tokio::time::sleep(Duration::from_millis(cancel_after)).await;
        let r = s
            .rpc(
                gen::METHOD_JOB_CANCEL,
                &JobRef { job_id: job }.to_bytes().unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(r.status, gen::STATUS_OK);
    };
    let (end, ()) = tokio::join!(
        async {
            tokio::time::timeout(Duration::from_secs(20), sending)
                .await
                .expect("the sender was never told the job ended")
        },
        cancel
    );
    match end {
        Ok(r) => assert_eq!(r.status, gen::ERR_CANCELLED, "{:?}", r.message),
        Err(SendError::Refused { status, .. }) => assert_eq!(status, gen::ERR_CANCELLED),
        Err(e) => panic!("{e}"),
    }
}
