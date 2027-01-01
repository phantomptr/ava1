//! What the tests of the senders share: the C node with a client it knows, one job in one call, files whose bytes say which
//! they are, and waiting for what can be seen instead of for a time.
#![allow(dead_code)]
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use ava1::conn::Frame;
use ava1::gen::{self, JobCancel, JobOpen};
use ava1::keys::Identity;
use ava1::manifest::{self, Manifest};
use ava1::peers::PeerStore;
use ava1::recv::{download_job, LocalSink, RecvOptions, RecvReport};
use ava1::router::{Inbound, JobLink};
use ava1::send::{send_job, SendError, SendOptions, SendReport};
use ava1::session::{connect, Session, Timing};
use ava1::source::LocalSource;
use ava1_chaos::{ChaosConfig, ChaosProxy};
use ava1_ctest::{CServer, LogOpts, TempDir};

use super::common::{dir, paired_client, SECRET};

/// Far more than anything here takes: what stands still fails its test instead of holding up the others.
pub const LIMIT: Duration = Duration::from_secs(40);

/// The C node, which gives a silent peer as long as it usually does, and a client that it knows. All their files are below `d`.
pub struct Console {
    pub srv: CServer,
    pub d: TempDir,
    pub me: Arc<Identity>,
    pub peers: Arc<Mutex<PeerStore>>,
}

impl Console {
    pub fn start(tag: &str) -> Self {
        Self::start_with(tag, LogOpts::default())
    }

    /// `log`: how the node makes small files durable.
    pub fn start_with(tag: &str, log: LogOpts) -> Self {
        ava1_ctest::c_set_read_allowed(true);
        let d = dir(tag);
        let (me, peers) = paired_client(&d.join("peers"));
        let (p, jobs) = (d.join("peers"), d.join("jobs"));
        let srv = CServer::start_data_opts(SECRET, &p, &jobs, 200, 12_000, 10_000, 0, 0, log);
        Self { srv, d, me, peers }
    }

    pub async fn session(&self) -> Session {
        self.session_at(&self.srv.addr()).await
    }

    pub async fn session_at(&self, addr: &str) -> Session {
        let (me, peers) = (self.me.clone(), self.peers.clone());
        connect(addr, me, peers, "rust", Timing::default())
            .await
            .unwrap()
    }

    /// A link to the node that can be slowed down, held up and cut.
    pub async fn proxy(&self, cfg: ChaosConfig) -> ChaosProxy {
        ChaosProxy::start(self.srv.addr().parse().unwrap(), cfg)
            .await
            .unwrap()
    }
}

/// Waits until `seen` holds.
pub async fn until(what: &str, mut seen: impl FnMut() -> bool) {
    let t = Instant::now();
    while !seen() {
        assert!(t.elapsed() < LIMIT, "not within {LIMIT:?}: {what}");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// The user's Stop, pressed as soon as `seen` holds.
pub async fn stop_once(cancel: Arc<AtomicBool>, what: &str, seen: impl FnMut() -> bool) {
    until(what, seen).await;
    cancel.store(true, Ordering::Relaxed);
}

/// The options of a download; what is known of its job is kept below `d`.
pub fn receive(d: &Path) -> RecvOptions {
    RecvOptions {
        credit: 64 << 20,
        flags: 0,
        jobs_dir: d.join("my-jobs"),
        ordered: false,
        progress: Arc::default(),
        cancel: Arc::default(),
        progress_deadline: None,
    }
}

/// Downloads `from` (a folder or a file of the node) to `to`.
pub async fn fetch(
    link: &mut JobLink,
    from: &Path,
    to: &Path,
    o: RecvOptions,
) -> Result<RecvReport, SendError> {
    let sink = Arc::new(LocalSink::new(to.into(), from.is_file()));
    let job = download_job(link, from.to_str().unwrap(), o.flags, sink, o);
    tokio::time::timeout(LIMIT, job)
        .await
        .expect("the download stands still")
}

/// What `src` holds now, for an upload.
pub fn listed(src: &Path) -> (Arc<Manifest>, Arc<LocalSource>) {
    let source = LocalSource::new(src.into());
    let m = manifest::walk(&source, &|_: &str| false).unwrap();
    (Arc::new(m), Arc::new(source))
}

/// Uploads the folder `src` as it is now.
pub async fn push(link: &mut JobLink, src: &Path, o: SendOptions) -> Result<SendReport, SendError> {
    let (m, source) = listed(src);
    tokio::time::timeout(LIMIT, send_job(link, m, source, o))
        .await
        .expect("the upload stands still")
}

/// `len` bytes (at least 8) that say which file they are of, and which version of it.
pub fn bytes_of(file: u32, version: u32, len: usize) -> Vec<u8> {
    let mut b = vec![(file % 251) as u8 ^ version as u8; len];
    b[..4].copy_from_slice(&file.to_le_bytes());
    b[4..8].copy_from_slice(&version.to_le_bytes());
    b
}

/// The files `f00000`, `f00001`, ... in the folder `d`.
pub fn numbered(d: &Path, files: u32, len: usize) {
    std::fs::create_dir_all(d).unwrap();
    for i in 0..files {
        std::fs::write(d.join(format!("f{i:05}")), bytes_of(i, 1, len)).unwrap();
    }
}

/// The files of the folder `want` (made of `bytes_of`) that are missing in `is`, or hold something else there.
pub fn misplaced(want: &Path, is: &Path) -> Vec<String> {
    let mut out = Vec::new();
    for e in std::fs::read_dir(want).unwrap() {
        let name = e.unwrap().file_name().into_string().unwrap();
        let number = |b: &[u8], at: usize| u32::from_le_bytes(b[at..at + 4].try_into().unwrap());
        match std::fs::read(is.join(&name)) {
            Ok(b) if b == std::fs::read(want.join(&name)).unwrap() => {}
            Ok(b) if b.len() < 8 => out.push(format!("{name} has {} bytes", b.len())),
            Ok(b) => out.push(format!(
                "{name} holds version {} of f{:05}",
                number(&b, 4),
                number(&b, 0)
            )),
            Err(e) => out.push(format!("{name}: {e}")),
        }
    }
    out.sort();
    out
}

/// The next control frame of type `ty`; others are passed over.
pub async fn control_of(link: &mut JobLink, ty: u8) -> Frame {
    loop {
        let next = tokio::time::timeout(LIMIT, link.rx.recv());
        match next
            .await
            .expect("no such control frame")
            .expect("the link closed")
        {
            Inbound::Control(f) if f.ty == ty => return f,
            Inbound::Closed(why) => panic!("the session ended: {why}"),
            _ => {}
        }
    }
}

/// The `JobOpen` of a download, for what is done by hand.
pub fn open_of(job: [u8; 16], root: &Path) -> JobOpen {
    JobOpen {
        job_id: job,
        kind: gen::JOB_DOWNLOAD,
        root: root.to_str().unwrap().into(),
        credit: Some(64 << 20),
        ..Default::default()
    }
}

/// The word by which a user stops a job.
pub fn cancel_of(job: [u8; 16]) -> JobCancel {
    JobCancel {
        job_id: job,
        reason: gen::ERR_CANCELLED,
    }
}
