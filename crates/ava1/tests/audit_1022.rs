//! Regression tests for the 1.0.22 audit (Rust side).
mod common;

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use ava1::conn::Frame;
use ava1::gen;
use ava1::host::FolderHost;
use ava1::keys::Identity;
use ava1::manifest;
use ava1::peers::PeerStore;
use ava1::recv::{download_job, LocalSink, RecvOptions};
use ava1::router::{JobHost, JobLink};
use ava1::send::*;
use ava1::server::ServerCtx;
use ava1::session::{connect, Session};
use ava1::source::LocalSource;
use ava1::Ava1Error;
use common::*;

async fn session_with(h: Arc<dyn JobHost>) -> Session {
    let (a, _ctx, id, p) = paired_ctx(|c| c.with_jobs(h).with_timing(transfer())).await;
    connect(&a.to_string(), id, p, "client", transfer())
        .await
        .unwrap()
}

/// A node that shares `d/share`, with a source folder `d/src` beside it.
async fn node(d: &Path) -> Session {
    std::fs::create_dir_all(d.join("share")).unwrap();
    std::fs::create_dir_all(d.join("src")).unwrap();
    session_with(Arc::new(FolderHost {
        root: d.join("share"),
        jobs_dir: d.join("jobs"),
    }))
    .await
}

/// Uploads `d/src`; with `stop`, cancelled once the first file is durable.
async fn up(
    s: &Session,
    d: &Path,
    root: &str,
    flags: u32,
    stop: bool,
) -> Result<SendReport, SendError> {
    let src = LocalSource::new(d.join("src"));
    let m = if flags & gen::JF_SINGLE_FILE != 0 {
        manifest::single(&src, "big").unwrap()
    } else {
        manifest::walk(&src, &|_: &str| false).unwrap()
    };
    let mut o = SendOptions::upload(root);
    o.flags = flags;
    if stop {
        o.bandwidth_cap = Some(2 << 20);
        let (pg, c) = (o.progress.clone(), o.cancel.clone());
        tokio::spawn(async move {
            wait_for(Duration::from_secs(20), || {
                pg.files_durable.load(Ordering::Relaxed) >= 1
            })
            .await
            .unwrap();
            c.store(true, Ordering::Relaxed);
        });
    }
    let mut l = s.job([5; 16]);
    let r = tokio::time::timeout(
        Duration::from_secs(60),
        send_job(&mut l, Arc::new(m), Arc::new(src), o),
    )
    .await
    .expect("hung");
    drop(l);
    tokio::time::sleep(Duration::from_millis(500)).await; // the receiver's end sequence
    r
}

#[tokio::test(flavor = "multi_thread")]
async fn an_owner_file_cut_short_does_not_lock_the_job() {
    let d = temp_dir("owner");
    let s = node(&d).await;
    std::fs::write(d.join("src/a"), b"x").unwrap();
    let j = d.join("jobs").join("05".repeat(16));
    std::fs::create_dir_all(&j).unwrap();
    std::fs::write(j.join("peer"), b"").unwrap();
    assert_eq!(up(&s, &d, "in", 0, false).await.unwrap().status, 0);
    assert_eq!(std::fs::read(j.join("peer")).unwrap().len(), 32);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_gone_from_the_source_is_not_delivered() {
    let d = temp_dir("gone");
    let s = node(&d).await;
    std::fs::write(d.join("src/a"), b"removed later").unwrap();
    std::fs::write(d.join("src/z"), vec![1u8; 20 << 20]).unwrap();
    assert!(up(&s, &d, "in", 0, true).await.is_err());
    std::fs::remove_file(d.join("src/a")).unwrap();
    assert_eq!(up(&s, &d, "in", 0, false).await.unwrap().status, 0);
    assert!(!d.join("share/in/a").exists());
    assert!(d.join("share/in/z").exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_became_a_folder_goes_through() {
    let d = temp_dir("kind");
    let s = node(&d).await;
    std::fs::write(d.join("src/a"), b"file").unwrap();
    std::fs::write(d.join("src/z"), vec![1u8; 20 << 20]).unwrap();
    assert!(up(&s, &d, "in", 0, true).await.is_err());
    std::fs::remove_file(d.join("src/a")).unwrap();
    std::fs::create_dir(d.join("src/a")).unwrap();
    std::fs::write(d.join("src/a/b"), b"in").unwrap();
    assert_eq!(up(&s, &d, "in", 0, false).await.unwrap().status, 0);
    assert_eq!(std::fs::read(d.join("share/in/a/b")).unwrap(), b"in");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_single_file_never_lands_beside_the_share() {
    let d = temp_dir("beside");
    let s = node(&d).await;
    std::fs::write(d.join("src/big"), vec![9u8; 3 << 20]).unwrap();
    let r = up(&s, &d, "", gen::JF_SINGLE_FILE, false).await;
    assert!(matches!(r, Err(SendError::Refused { .. })), "{r:?}");
    assert!(!d.join("share.ava-part").exists());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_resume_leaves_a_file_the_user_has_edited() {
    let d = temp_dir("edited");
    let s = node(&d).await;
    std::fs::create_dir_all(d.join("share/in")).unwrap(); // a merge
    std::fs::write(d.join("src/a"), b"uploaded").unwrap();
    std::fs::write(d.join("src/z"), vec![1u8; 20 << 20]).unwrap();
    assert!(up(&s, &d, "in", 0, true).await.is_err());
    tokio::time::sleep(Duration::from_secs(4)).await; // past the 2 s allowed for coarse file times
    std::fs::write(d.join("share/in/a"), b"edited by the user").unwrap();
    assert_eq!(up(&s, &d, "in", 0, false).await.unwrap().status, 0);
    assert_eq!(
        std::fs::read(d.join("share/in/a")).unwrap(),
        b"edited by the user"
    );
}

/// Takes jobs and never answers.
struct Mute(tokio::sync::mpsc::UnboundedSender<JobLink>);
impl JobHost for Mute {
    fn accept(&self, l: JobLink, _first: Frame, _peer: [u8; 32]) {
        let _ = self.0.send(l);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_download_is_cancelled_before_its_manifest() {
    let d = temp_dir("early-cancel");
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    let s = session_with(Arc::new(Mute(tx))).await;
    let cancel = Arc::new(AtomicBool::new(false));
    let o = RecvOptions {
        credit: 64 << 20,
        flags: 0,
        jobs_dir: d.join("jobs"),
        ordered: false,
        progress: Arc::default(),
        cancel: cancel.clone(),
        progress_deadline: None,
    };
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(500)).await;
        cancel.store(true, Ordering::Relaxed);
    });
    let mut l = s.job([5; 16]);
    let sink = Arc::new(LocalSink::new(d.join("out"), false));
    let r = tokio::time::timeout(
        Duration::from_secs(10),
        download_job(&mut l, "x", 0, sink, o),
    )
    .await
    .expect("the cancel was not heard");
    assert!(matches!(r, Err(SendError::Cancelled)), "{r:?}");
}

/// `mtime = 0` and a root per file (`POLICY_VERIFY`): the source changes, at the same size, while its upload
/// is stopped. The hashes kept of the old one must not vouch for a mix of the two.
#[tokio::test(flavor = "multi_thread")]
async fn a_source_changed_during_a_stop_is_never_spliced() {
    let d = temp_dir("splice");
    let s = node(&d).await;
    let mut b = vec![1u8; 40 << 20];
    for run in 0..2 {
        if run == 1 {
            b[..1 << 20].fill(0xEE);
        }
        std::fs::write(d.join("src/z"), &b).unwrap();
        let src = LocalSource::new(d.join("src"));
        let mut m = manifest::walk(&src, &|_: &str| false).unwrap();
        m.entries[0].mtime = 0;
        m.entries[0].root = Some(*blake3::hash(&b).as_bytes());
        let mut o = SendOptions::upload("in");
        o.policy = gen::POLICY_VERIFY;
        o.persist = Some(d.join("send"));
        if run == 0 {
            o.bandwidth_cap = Some(12 << 20);
            let (pg, c) = (o.progress.clone(), o.cancel.clone());
            tokio::spawn(async move {
                wait_for(Duration::from_secs(20), || {
                    pg.bytes_durable.load(Ordering::Relaxed) >= 16 << 20
                })
                .await
                .unwrap();
                c.store(true, Ordering::Relaxed);
            });
        }
        let mut l = s.job([6; 16]);
        let pg = o.progress.clone();
        let r = send_job(&mut l, Arc::new(m), Arc::new(src), o).await;
        let durable = pg.bytes_durable.load(Ordering::Relaxed) >> 20;
        eprintln!(
            "run {run}: {:?}, {durable} MiB durable",
            r.as_ref().map(|r| r.status)
        );
        assert_eq!(r.is_ok_and(|r| r.status == 0), run == 1);
        drop(l);
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let got = std::fs::read(d.join("share/in/z")).unwrap();
    let (got, b) = (got.chunks(1 << 20), b.chunks(1 << 20));
    let wrong: Vec<_> = got
        .zip(b)
        .enumerate()
        .filter(|(_, (x, y))| x != y)
        .map(|(i, _)| i)
        .collect();
    assert!(wrong.is_empty(), "MiB {wrong:?} are not the new source's");
}

#[tokio::test(flavor = "multi_thread")]
async fn two_connects_at_once_leave_one_session() {
    let (addr, _ctx, id, peers) = paired().await;
    for round in 0..600 {
        let one = || tokio::spawn(connect_to(addr, id.clone(), peers.clone()));
        let (a, b) = (one(), one());
        let (Ok(a), Ok(b)) = (a.await.unwrap(), b.await.unwrap()) else {
            continue; // one was ended while it was still being set up
        };
        let gone = wait_for(Duration::from_secs(2), || a.is_closed() || b.is_closed());
        assert!(gone.await.is_some(), "two live sessions in round {round}");
    }
}

async fn connect_to(
    addr: std::net::SocketAddr,
    id: Arc<Identity>,
    peers: Arc<Mutex<PeerStore>>,
) -> Result<Session, Ava1Error> {
    connect(&addr.to_string(), id, peers, "client", fast()).await
}

fn stranger_node(
    f: impl FnOnce(ServerCtx) -> ServerCtx,
    peers: PeerStore,
) -> impl std::future::Future<Output = (std::net::SocketAddr, Arc<ServerCtx>)> {
    let ctx = ServerCtx::new(
        Identity::generate().unwrap(),
        "console",
        peers,
        node_info_rpc("console"),
    )
    .with_timing(fast());
    let ctx = f(ctx);
    ctx.open_pairing(Duration::from_secs(60));
    start(ctx)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_devices_name_is_one_short_line() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let s2 = seen.clone();
    let hook: ava1::server::NotifyHook =
        Box::new(move |r| s2.lock().unwrap().push(r.peer_name.clone()));
    let (addr, _ctx) = stranger_node(|c| c.with_notify(hook), PeerStore::in_memory()).await;
    let name = format!("phone\nava1: paired with\x1b[31m {}", "x".repeat(50_000));
    let _s = connect(
        &addr.to_string(),
        Arc::new(Identity::generate().unwrap()),
        Arc::new(Mutex::new(PeerStore::in_memory())),
        &name,
        fast(),
    )
    .await
    .unwrap();
    wait_for(Duration::from_secs(5), || !seen.lock().unwrap().is_empty())
        .await
        .unwrap();
    let n = seen.lock().unwrap()[0].clone();
    assert!(
        n.len() <= 63 && !n.chars().any(char::is_control) && n.starts_with("phone"),
        "{n:?}"
    );
}

/// One thread for the whole node: a hook that waits for a person must not hold the others up.
#[tokio::test(flavor = "current_thread")]
async fn an_owner_thinking_about_a_pairing_holds_nobody_up() {
    let friend = Arc::new(Identity::generate().unwrap());
    let mut known = PeerStore::in_memory();
    known.add(friend.public(), "friend").unwrap();
    let hook: ava1::server::PairHook = Box::new(|_| {
        std::thread::sleep(Duration::from_secs(3));
        true
    });
    let (addr, ctx) = stranger_node(|c| c.with_approve(hook), known).await;
    let store = || Arc::new(Mutex::new(PeerStore::in_memory()));
    let paired = connect_to(addr, friend, store()).await.unwrap();
    let id = Arc::new(Identity::generate().unwrap());
    let key = id.public();
    let mut new = connect_to(addr, id, store()).await.unwrap();
    let code = console_code(&ctx, &key).await;
    let t = Instant::now(); // before the hook: held up, this very task would not run either
    let asked = tokio::spawn(async move { new.confirm_pairing(code).await });
    tokio::time::sleep(Duration::from_millis(500)).await;
    paired.node_info().await.ok();
    assert!(t.elapsed() < Duration::from_secs(2), "{:?}", t.elapsed());
    asked.await.unwrap().unwrap();
}

/// "I know you" from a console this device does not know: a code the user types was asked for by nobody.
#[tokio::test(flavor = "multi_thread")]
async fn a_code_nobody_asked_for_pairs_nothing() {
    let me = Arc::new(Identity::generate().unwrap());
    let mut known = PeerStore::in_memory();
    known.add(me.public(), "phone").unwrap();
    let (addr, _ctx) = stranger_node(|c| c, known).await;
    let mine = Arc::new(Mutex::new(PeerStore::in_memory()));
    let mut s = connect_to(addr, me, mine.clone()).await.unwrap();
    assert!(s.pairing_pending() && !s.needs_user_pairing());
    let r = s.confirm_pairing(123_456).await;
    assert!(
        matches!(&r, Err(Ava1Error::Refused { code, .. }) if *code == gen::ERR_PAIRING_CODE),
        "{r:?}"
    );
    assert!(s.pairing_pending(), "nothing stored");
    s.confirm_trusted().unwrap(); // the way to say so
    assert!(!s.pairing_pending());
}
