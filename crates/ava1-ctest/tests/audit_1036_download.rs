#![cfg(unix)]
//! Downloads from the C node that went wrong before 1.0.36: one of a file with an odd date and, by hand, one in a
//! fixed order that loses a connection. (Those that are stopped and begun again are in `audit_1036_runs.rs`.)
mod common;

use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant, UNIX_EPOCH};

use ava1::gen;
use ava1::recv::{download_job, LocalSink, RecvOptions, RecvReport};
use ava1::send::SendError;
use ava1::session::{connect, Session, Timing};
use ava1_ctest::CServer;
use common::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpSocket};

const MIB: u64 = 1 << 20;
/// For a download that must end.
const LIMIT: Duration = Duration::from_secs(120);

fn options(d: &Path, credit: u64, flags: u32) -> RecvOptions {
    RecvOptions {
        credit,
        flags,
        jobs_dir: d.join("ejobs"),
        ordered: flags & gen::JF_ORDERED != 0,
        progress: Arc::default(),
        cancel: Arc::default(),
        progress_deadline: None,
    }
}

/// Downloads `src` to `got` below `d`, always as the same job.
async fn download(
    s: &Session,
    src: &Path,
    d: &Path,
    o: RecvOptions,
) -> Result<RecvReport, SendError> {
    ava1_ctest::c_set_read_allowed(true);
    let single = o.flags & gen::JF_SINGLE_FILE != 0;
    let sink = Arc::new(LocalSink::new(d.join("got"), single));
    let (mut link, flags) = (s.job([0x36; 16]), o.flags);
    let run = download_job(&mut link, src.to_str().unwrap(), flags, sink, o);
    let r = tokio::time::timeout(LIMIT, run).await;
    r.expect("the download did not end")
}

/// A file on the console is dated before 1970 (by a tool that writes the date 0 of Windows, or a clock that was never
/// set). That ended the receiver's thread, and the folder could not be downloaded at all.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_dated_before_1970_downloads_with_its_date() {
    let d = dir("before-1970");
    let src = d.join("console/saves");
    std::fs::create_dir_all(&src).unwrap();
    std::fs::write(src.join("a.sav"), b"one").unwrap();
    std::fs::write(src.join("b.sav"), b"two").unwrap();
    let old = UNIX_EPOCH - Duration::from_secs(3600);
    let f = std::fs::File::options().write(true).open(src.join("b.sav"));
    f.unwrap().set_modified(old).unwrap();
    let (me, mine) = paired_client(&d.join("peers"));
    let (p, j) = (d.join("peers"), d.join("jobs"));
    let srv = CServer::start_data(SECRET, &p, &j, 200, 2000, 2000, 0);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    download(&s, &src, &d, options(&d, 64 * MIB, 0))
        .await
        .unwrap();
    assert!(same_tree(&src, &d.join("got")));
    let got = std::fs::metadata(d.join("got/b.sav")).unwrap();
    assert_eq!(got.modified().unwrap(), old);
}

/// Passes connections on to `to`. The third one (the session has one of its own, then come the two for data) stops
/// after `after` bytes from there, without a word to either side: a connection that dies silently.
async fn goes_silent(to: SocketAddr, after: u64) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let here = listener.local_addr().unwrap();
    tokio::spawn(async move {
        for n in 0..u32::MAX {
            let (near, _) = listener.accept().await.unwrap();
            tokio::spawn(async move {
                // No more than what the console's own socket holds is to be lost with it.
                let far = TcpSocket::new_v4().unwrap();
                far.set_recv_buffer_size(64 << 10).unwrap();
                let Ok(far) = far.connect(to).await else {
                    return;
                };
                let (mut near_r, mut near_w) = near.into_split();
                let (mut far_r, mut far_w) = far.into_split();
                let down = async {
                    let (mut buf, mut passed) = (vec![0; 64 << 10], 0);
                    loop {
                        let k = far_r.read(&mut buf).await.unwrap_or(0);
                        passed += k as u64;
                        if n == 2 && passed > after {
                            std::future::pending::<()>().await;
                        }
                        if k == 0 || near_w.write_all(&buf[..k]).await.is_err() {
                            break;
                        }
                    }
                };
                tokio::select! {
                    _ = tokio::io::copy(&mut near_r, &mut far_w) => {}
                    () = down => {}
                }
            });
        }
    });
    here
}

/// One of the two data connections of a download in a fixed order (into an archive) goes silent, with everything as
/// shipped: it is found dead after 12 s. Until then the receiver keeps what comes over the other one. It ended the
/// download when that was too much; and then there was no room for what had to be sent again, until the console wrote
/// off what was lost, after 20 s.
///
/// Half a minute, so by hand: `cargo test -p ava1-ctest --test audit_1036_download -- --ignored`. The window is
/// `AVA1_SILENT_WINDOW` MiB (default 64), and the file eight times as long. (With a smaller one it can take the 20 s:
/// more may be lost than the receiver makes room for.)
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn a_download_in_order_goes_on_soon_after_a_connection_went_silent() {
    let window = std::env::var("AVA1_SILENT_WINDOW").map_or(64, |v| v.parse().unwrap());
    let d = dir("goes-silent");
    let src = d.join("console/game.pkg");
    std::fs::create_dir_all(src.parent().unwrap()).unwrap();
    // (Zeros: its contents do not matter here.)
    let f = std::fs::File::create(&src).unwrap();
    f.set_len(8 * window * MIB).unwrap();
    let (me, mine) = paired_client(&d.join("peers"));
    let (p, j) = (d.join("peers"), d.join("jobs"));
    let srv = CServer::start_data(SECRET, &p, &j, 2000, 12_000, 10_000, 0);
    let addr = goes_silent(srv.addr().parse().unwrap(), 4 * MIB).await;
    let s = connect(&addr.to_string(), me, mine, "rust", Timing::default())
        .await
        .unwrap();
    let o = options(&d, window * MIB, gen::JF_SINGLE_FILE | gen::JF_ORDERED);
    let progress = o.progress.clone();
    let run = download(&s, &src, &d, o);
    tokio::pin!(run);
    let (mut had, mut since, mut pause) = (0, Instant::now(), Duration::ZERO);
    let r = loop {
        tokio::select! {
            r = &mut run => break r,
            () = tokio::time::sleep(Duration::from_millis(50)) => {}
        }
        let now = progress.bytes_durable.load(Ordering::Relaxed);
        if now != had {
            pause = pause.max(since.elapsed());
            (had, since) = (now, Instant::now());
        }
    };
    r.unwrap();
    assert!(pause < Duration::from_secs(16), "no byte for {pause:?}");
}
