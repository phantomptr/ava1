//! Regressions of the 1.0.19 audit of the Rust crate: jobs that reported wrong data as received, and jobs that
//! waited for a peer that had already said why it stopped.
mod common;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use ava1::conn::Frame;
use ava1::gen::{self, JobCancel, JobMap, JobOpen, JobOpenAck, ManifestEnd};
use ava1::host::FolderHost;
use ava1::manifest::{self, Entry, Manifest};
use ava1::recv::{download_job, LocalSink, RecvOptions, Sink};
use ava1::router::{Inbound, JobHost, JobLink};
use ava1::send::{send_job, SendError, SendOptions, SendReport};
use ava1::session::{connect, Session};
use ava1::source::LocalSource;
use ava1::wire::FrameMessage;
use ava1_chaos::{ChaosConfig, ChaosProxy};

const LIMIT: Duration = Duration::from_secs(90);

fn opts(jobs: &std::path::Path) -> RecvOptions {
    RecvOptions {
        credit: 64 << 20,
        flags: 0,
        jobs_dir: jobs.into(),
        ordered: false,
        progress: Arc::default(),
        cancel: Arc::default(),
        progress_deadline: None,
    }
}

/// A folder host over `<d>/share` and a session to it.
async fn hosted(d: &std::path::Path) -> Session {
    std::fs::create_dir_all(d.join("share")).unwrap();
    with_host(Arc::new(FolderHost {
        root: d.join("share"),
        jobs_dir: d.join("hjobs"),
    }))
    .await
}

async fn with_host(host: Arc<dyn JobHost>) -> Session {
    let t = common::transfer();
    let (addr, _ctx, id, peers) = common::paired_ctx(|c| c.with_jobs(host).with_timing(t)).await;
    connect(&addr.to_string(), id, peers, "client", t)
        .await
        .unwrap()
}

async fn upload(
    s: &Session,
    job: u8,
    from: &std::path::Path,
    to: &str,
    cap: Option<u64>,
) -> Result<SendReport, SendError> {
    let src = LocalSource::new(from.into());
    let m = Arc::new(manifest::walk(&src, &|_: &str| false).unwrap());
    let mut o = SendOptions::upload(to);
    o.bandwidth_cap = cap;
    let mut link = s.job([job; 16]);
    let run = send_job(&mut link, m, Arc::new(src), o);
    tokio::time::timeout(LIMIT, run).await.expect("hung")
}

async fn control(link: &mut JobLink, ty: u8) -> Frame {
    loop {
        let next = tokio::time::timeout(Duration::from_secs(30), link.rx.recv()).await;
        match next.expect("no such frame in 30 s").expect("closed") {
            Inbound::Control(f) if f.ty == ty => return f,
            _ => {}
        }
    }
}

fn file(path: &str) -> Entry {
    Entry {
        kind: gen::ENTRY_FILE,
        mode: 0o644,
        size: 1,
        mtime: 1,
        path: path.into(),
        root: None,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_job_to_the_same_destination_is_busy() {
    let d = common::temp_dir("two-jobs");
    for (dir, byte) in [("a", 1u8), ("b", 2)] {
        std::fs::create_dir_all(d.join(dir)).unwrap();
        std::fs::write(d.join(dir).join("f"), vec![byte; 6 << 20]).unwrap();
    }
    let s = hosted(&d).await;
    let a = d.join("a");
    let (first, second) = tokio::join!(upload(&s, 1, &a, "in", Some(3 << 20)), async {
        tokio::time::sleep(Duration::from_millis(700)).await;
        // The same folder, and one inside it.
        let same = upload(&s, 2, &d.join("b"), "in", None).await;
        let below = upload(&s, 3, &d.join("b"), "in/sub", None).await;
        [same, below]
    });
    assert_eq!(first.unwrap().status, 0);
    for r in second {
        let refused =
            matches!(&r, Err(SendError::Refused { status, .. }) if *status == gen::ERR_BUSY);
        assert!(refused, "{r:?}");
    }
    assert_eq!(
        std::fs::read(d.join("share/in/f")).unwrap(),
        vec![1u8; 6 << 20]
    );
    // Free again once the first has ended.
    assert_eq!(
        upload(&s, 4, &d.join("b"), "in", None)
            .await
            .unwrap()
            .status,
        0
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_single_file_download_of_a_folder_is_refused() {
    let d = common::temp_dir("single-folder");
    std::fs::create_dir_all(d.join("share/out")).unwrap();
    std::fs::write(d.join("share/out/a"), b"a").unwrap();
    std::fs::write(d.join("share/out/b"), b"b").unwrap();
    let s = hosted(&d).await;
    let mut link = s.job([5; 16]);
    let sink = Arc::new(LocalSink::new(d.join("got"), true));
    let r = download_job(
        &mut link,
        "out",
        gen::JF_SINGLE_FILE,
        sink,
        opts(&d.join("jobs")),
    )
    .await;
    let refused =
        matches!(&r, Err(SendError::Refused { status, .. }) if *status == gen::ERR_PROTOCOL);
    assert!(refused, "{r:?}");
    assert!(!d.join("got").exists());
}

#[test]
fn names_a_drive_takes_for_one_are_refused_there() {
    let d = common::temp_dir("fold");
    std::fs::write(d.join("probe"), b"").unwrap();
    let folds = d.join("PROBE").exists();
    let m = Manifest {
        entries: vec![file("Foo"), file("foo")],
    };
    let r = LocalSink::new(d.join("got"), false).prepare(&m);
    assert_eq!(r.is_err(), folds, "{r:?}");
    let left = std::fs::read_dir(d.join("got.ava-part")).unwrap().count();
    assert_eq!(left, 0, "the probe is removed");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn a_receiver_that_cannot_write_says_so_at_once() {
    use std::os::unix::fs::PermissionsExt;
    let d = common::temp_dir("ro-dest");
    std::fs::create_dir_all(d.join("src")).unwrap();
    std::fs::write(d.join("src/f"), b"data").unwrap();
    let s = hosted(&d).await;
    let share = d.join("share");
    std::fs::set_permissions(&share, std::fs::Permissions::from_mode(0o555)).unwrap();
    if std::fs::write(share.join("x"), b"").is_ok() {
        return; // root writes anywhere
    }
    let t = Instant::now();
    let r = upload(&s, 6, &d.join("src"), "in", None).await;
    std::fs::set_permissions(&share, std::fs::Permissions::from_mode(0o755)).unwrap();
    let status = match r {
        Ok(r) => r.status,
        Err(SendError::Refused { status, .. }) => status,
        Err(e) => panic!("{e}"),
    };
    assert_eq!(status, gen::ERR_IO);
    assert!(t.elapsed() < Duration::from_secs(30), "{:?}", t.elapsed());
}

#[tokio::test(flavor = "multi_thread")]
async fn an_opener_that_cancels_before_its_map_frees_the_job() {
    let d = common::temp_dir("early-cancel");
    std::fs::create_dir_all(d.join("share/out")).unwrap();
    std::fs::write(d.join("share/out/a"), b"a").unwrap();
    let s = hosted(&d).await;
    let job = [7; 16];
    for _ in 0..2 {
        let mut link = s.job(job);
        let open = JobOpen {
            job_id: job,
            kind: gen::JOB_DOWNLOAD,
            root: "out".into(),
            credit: Some(16 << 20),
            ..Default::default()
        };
        // The second round finds the id free (its run may take a moment to end).
        let t = Instant::now();
        loop {
            link.control.send(&open).await.unwrap();
            let ack: JobOpenAck = control(&mut link, JobOpenAck::TYPE).await.decode().unwrap();
            if ack.status == gen::STATUS_OK {
                break;
            }
            assert!(t.elapsed() < Duration::from_secs(10), "{ack:?}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        control(&mut link, ManifestEnd::TYPE).await;
        let reason = gen::ERR_CANCELLED;
        let cancel = JobCancel {
            job_id: job,
            reason,
        };
        link.control.send(&cancel).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_download_goes_on_after_all_its_lanes_died() {
    let d = common::temp_dir("lanes-die");
    std::fs::create_dir_all(d.join("share")).unwrap();
    let data: Vec<u8> = (0..24u32 << 20).map(|i| (i * 7 + i / 911) as u8).collect();
    std::fs::write(d.join("share/f"), &data).unwrap();
    let host = Arc::new(FolderHost {
        root: d.join("share"),
        jobs_dir: d.join("hjobs"),
    });
    let t = common::transfer();
    let (addr, _ctx, id, peers) = common::paired_ctx(|c| c.with_jobs(host).with_timing(t)).await;
    let slow = ChaosConfig {
        bytes_per_sec: Some(4 << 20),
        ..ChaosConfig::default()
    };
    let proxy = ChaosProxy::start(addr, slow).await.unwrap();
    let s = connect(&proxy.addr.to_string(), id, peers, "client", t)
        .await
        .unwrap();
    let mut link = s.job([8; 16]);
    let sink = Arc::new(LocalSink::new(d.join("got"), true));
    let o = opts(&d.join("jobs"));
    let run = download_job(&mut link, "f", gen::JF_SINGLE_FILE, sink, o);
    let killed = std::sync::atomic::AtomicBool::new(false);
    let cut = async {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        proxy.kill_newest_lane();
        proxy.kill_newest_lane();
        killed.store(true, Ordering::SeqCst);
        proxy.set_bytes_per_sec(None);
        std::future::pending::<()>().await
    };
    let r = tokio::select! {
        r = tokio::time::timeout(LIMIT, run) => r.expect("the download never recovered"),
        () = cut => unreachable!(),
    };
    r.unwrap();
    assert!(killed.into_inner(), "it ended before its lanes were cut");
    assert!(std::fs::read(d.join("got")).unwrap() == data);
}

#[tokio::test(flavor = "multi_thread")]
async fn lanes_that_died_give_their_ids_back() {
    let t = common::transfer();
    let (addr, _ctx, me, peers) = common::paired_with(t).await;
    let proxy = ChaosProxy::start(addr, ChaosConfig::default())
        .await
        .unwrap();
    let s = connect(&proxy.addr.to_string(), me, peers, "c", t)
        .await
        .unwrap();
    let link = s.job([9; 16]);
    let op = link.opener().unwrap().clone();
    for i in 0..10 {
        op.open().await.unwrap_or_else(|e| panic!("lane {i}: {e}"));
        proxy.kill_newest_lane();
        let gone = common::wait_for(Duration::from_secs(10), || link.lanes().is_empty()).await;
        gone.expect("the killed lane is noticed");
    }
}

/// Takes everything it is sent and counts it.
struct Counter(Arc<AtomicU64>);

impl JobHost for Counter {
    fn accept(&self, mut link: JobLink, first: Frame, _peer: [u8; 32]) {
        let n = self.0.clone();
        tokio::spawn(async move {
            let job_id = first.decode::<JobOpen>().unwrap().job_id;
            let ack = JobOpenAck {
                job_id,
                credit: 256 << 20,
                ..Default::default()
            };
            link.control.send(&ack).await.unwrap();
            control(&mut link, ManifestEnd::TYPE).await;
            let map = JobMap {
                job_id,
                last: 1,
                ..Default::default()
            };
            link.control.send(&map).await.unwrap();
            while let Some(ev) = link.rx.recv().await {
                if let Inbound::Lane { lane, frame } = ev {
                    n.fetch_add(frame.body.len() as u64, Ordering::SeqCst);
                    let got = gen::Received {
                        job_id,
                        lane,
                        seq: frame.channel,
                    };
                    let _ = link.control.send(&got).await;
                }
            }
        });
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_upload_stops_sending() {
    let d = common::temp_dir("dropped");
    std::fs::create_dir_all(d.join("src")).unwrap();
    std::fs::write(d.join("src/f"), vec![3u8; 96 << 20]).unwrap();
    let n = Arc::new(AtomicU64::new(0));
    let s = with_host(Arc::new(Counter(n.clone()))).await;
    {
        let src = d.join("src");
        let run = upload(&s, 10, &src, "in", Some(8 << 20));
        let _ = tokio::time::timeout(Duration::from_secs(2), run).await;
    }
    tokio::time::sleep(Duration::from_millis(1500)).await; // a frame per lane may be on its way
    let then = n.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(
        n.load(Ordering::SeqCst),
        then,
        "sending goes on after the drop"
    );
}

#[cfg(unix)]
#[test]
fn a_pipe_in_a_folder_is_not_a_file_to_send() {
    let d = common::temp_dir("pipe");
    std::fs::write(d.join("f"), b"x").unwrap();
    let made = std::process::Command::new("mkfifo")
        .arg(d.join("p"))
        .status();
    assert!(made.unwrap().success());
    let m = manifest::walk(&LocalSource::new(d.to_path_buf()), &|_: &str| false).unwrap();
    let names: Vec<_> = m.entries.iter().map(|e| e.path.as_str()).collect();
    assert_eq!(names, ["f"]);
}
