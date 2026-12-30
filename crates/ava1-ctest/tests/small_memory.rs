#![cfg(unix)]
//! The data layer's settings for a host with little memory (`send_window`, `send_ahead`, `send_chunk`, `ended_ms`),
//! and an open that takes longer than `park_ms`.
mod common;

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use ava1::gen::{self, JobOpen, JobOpenAck, Received};
use ava1::recv::{download_job, LocalSink, RecvOptions};
use ava1::router::{Inbound, JobLink};
use ava1::session::{connect, Session};
use ava1::wire::FrameMessage;
use ava1_ctest::CServer;
use common::*;

const MIB: u32 = 1 << 20;

extern "C" {
    fn ava1_job_count() -> u32;
}

async fn node(d: &Path) -> (CServer, Session) {
    ava1_ctest::c_set_read_allowed(true);
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = CServer::start_data(
        SECRET,
        &d.join("peers"),
        &d.join("jobs"),
        200,
        5000,
        5000,
        0,
    );
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    (srv, s)
}

fn open(job: [u8; 16], root: &Path) -> JobOpen {
    JobOpen {
        job_id: job,
        kind: gen::JOB_DOWNLOAD,
        root: root.to_str().unwrap().into(),
        credit: Some(64 << 20),
        ..Default::default()
    }
}

async fn ack(link: &mut JobLink) -> JobOpenAck {
    loop {
        let next = tokio::time::timeout(Duration::from_secs(20), link.rx.recv());
        match next.await.expect("no ack in 20 s").expect("closed") {
            Inbound::Control(f) if f.ty == JobOpenAck::TYPE => return f.decode().unwrap(),
            _ => {}
        }
    }
}

fn options(d: &Path) -> RecvOptions {
    RecvOptions {
        credit: 64 << 20,
        flags: 0,
        jobs_dir: d.join("ejobs"),
        ordered: false,
        progress: Arc::default(),
        cancel: Arc::default(),
        progress_deadline: None,
    }
}

async fn download(s: &Session, d: &Path, job: [u8; 16], src: &Path, dest: &Path, single: bool) {
    let mut link = s.job(job);
    let sink = Arc::new(LocalSink::new(dest.to_path_buf(), single));
    let run = download_job(&mut link, src.to_str().unwrap(), 0, sink, options(d));
    tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .expect("the download hung")
        .unwrap();
}

/// Lane bytes the node sends to a receiver that grants 64 MiB, confirms that every frame came, and never gives any
/// of the window back; and the largest frame.
async fn sent_without_credit(s: &Session, job: [u8; 16], root: &Path) -> (usize, usize) {
    let mut link = s.job(job);
    if link.lanes().is_empty() {
        link.opener().unwrap().open().await.unwrap();
    }
    link.control.send(&open(job, root)).await.unwrap();
    assert_eq!(ack(&mut link).await.status, gen::STATUS_OK);
    link.control
        .send(&gen::JobMap {
            job_id: job,
            status: gen::STATUS_OK,
            last: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    let (mut all, mut largest) = (0, 0);
    let quiet = Duration::from_secs(2); // of data: control frames go on
    let mut last = Instant::now();
    while let Ok(Some(f)) =
        tokio::time::timeout(quiet.saturating_sub(last.elapsed()), link.rx.recv()).await
    {
        if let Inbound::Lane { lane, frame } = f {
            last = Instant::now();
            all += frame.body.len();
            largest = largest.max(frame.body.len());
            link.control
                .send(&Received {
                    job_id: job,
                    lane,
                    seq: frame.channel,
                })
                .await
                .unwrap();
        }
    }
    (all, largest)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_download_keeps_to_its_memory_settings() {
    let d = dir("small-window");
    let src = d.join("console/f.bin");
    std::fs::create_dir_all(src.parent().unwrap()).unwrap();
    let bytes: Vec<u8> = (0..24 * MIB + 5)
        .map(|i| (i * 11 + i / 977) as u8)
        .collect();
    std::fs::write(&src, &bytes).unwrap();
    let (srv, s) = node(&d).await;
    let chunk = 2 * MIB as usize;

    let (all, largest) = sent_without_credit(&s, [0x71; 16], &src).await;
    assert!(all > bytes.len(), "by default all of it: {all}");
    assert!(largest > chunk && largest < 5 << 20, "{largest}");

    // Room for the 8 small chunks a session begins with (SPEC.md §12.10) and one of the size asked for.
    srv.knob("send_window", 12 * MIB);
    srv.knob("send_ahead", MIB);
    srv.knob("send_chunk", 2 * MIB + 7); // whole MiB
    let (all, largest) = sent_without_credit(&s, [0x72; 16], &src).await;
    assert!(all > 8 << 20 && all <= 12 << 20, "{all}");
    // Its message (34 bytes) and what its two blocks hash to (SPEC.md §13.6).
    assert_eq!(largest, chunk + 34 + 10 + 2 * 32);

    // Smaller than any frame: one frame's worth, so the download still goes through.
    srv.knob("send_window", 1);
    srv.knob("send_ahead", 1);
    srv.knob("send_chunk", 1);
    download(&s, &d, [0x73; 16], &src, &d.join("got.bin"), true).await;
    assert!(std::fs::read(d.join("got.bin")).unwrap() == bytes);
    // Small files travel in bundles of about 1 MiB, more than the chunk; the largest one is 1 byte under the cutoff.
    let tree = d.join("console/tree");
    write_tree(
        &tree,
        60,
        |i| if i % 9 == 0 { (256 << 10) - 1 } else { 9000 },
    );
    download(&s, &d, [0x74; 16], &tree, &d.join("tree"), false).await;
    assert!(same_tree(&tree, &d.join("tree")));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_ended_download_leaves_the_table_after_ended_ms() {
    let d = dir("small-ended");
    std::fs::write(d.join("f.bin"), b"small").unwrap();
    let (srv, s) = node(&d).await;
    for (ended, job) in [(0, 0x75), (200, 0x76)] {
        srv.knob("ended_ms", ended);
        download(&s, &d, [job; 16], &d.join("f.bin"), &d.join("got"), true).await;
        std::fs::remove_file(d.join("got")).unwrap();
        let t = Instant::now();
        while unsafe { ava1_job_count() } > 0 && t.elapsed() < Duration::from_secs(4) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let left = unsafe { ava1_job_count() };
        assert_eq!(
            left > 0,
            ended == 0,
            "ended_ms {ended}: {left} jobs after {:?}",
            t.elapsed()
        );
    }
}

/// The open reads its folder for about 4 s, and a parked job is freed after 0.3 s. Pre-fix the job was taken away
/// while it was opening ("the job could not be attached").
#[tokio::test(flavor = "multi_thread")]
async fn an_open_that_takes_longer_than_the_park_age_succeeds() {
    let d = dir("small-park");
    write_tree(&d.join("big"), 300, |_| 1);
    let (srv, s) = node(&d).await;
    srv.knob("park_ms", 300);
    srv.knob("walk_gap_ms", 700);
    let mut link = s.job([0x77; 16]);
    link.control
        .send(&open([0x77; 16], &d.join("big")))
        .await
        .unwrap();
    let t = Instant::now();
    let a = ack(&mut link).await;
    assert_eq!((a.status, a.message), (gen::STATUS_OK, None));
    assert!(
        t.elapsed() > Duration::from_millis(3000),
        "the open was not slow"
    );
    drop(link);
    s.close().await; // parked now: the clock runs
    let t = Instant::now();
    while unsafe { ava1_job_count() } > 0 {
        assert!(t.elapsed() < Duration::from_secs(5), "never freed");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
