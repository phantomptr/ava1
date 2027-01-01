#![cfg(unix)]
//! From one node to another (SPEC.md §18): the C node sends, a Rust node (`FolderHost`) receives, and the application that
//! asked for it only looks on.
mod common;
#[path = "common/jobs.rs"]
mod jobs;
#[path = "common/sending.rs"]
mod sending;

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use ava1::gen::{self, C2cSend, Status};
use ava1::keys::Identity;
use ava1::peers::PeerStore;
use ava1::server::{self, ServerCtx};
use ava1::session::{RpcReply, Session};
use ava1::wire::Message;
use ava1_chaos::{ChaosConfig, ChaosProxy};
use common::SECRET;
use jobs::{differences, rpc_ref, tree};
use sending::*;

/// The sending C node, the application's session with it, and the receiving node behind a link that can break. What that one
/// receives is below `share` in the C node's folder.
struct Pair {
    app: Arc<Session>,
    proxy: ChaosProxy,
    key: [u8; 32],
    c: Console,
}

impl Pair {
    async fn start(tag: &str, cfg: ChaosConfig) -> Self {
        let c = Console::start(tag);
        let other = Identity::generate().unwrap();
        let key = other.public();
        let mut knows = PeerStore::in_memory();
        let sender = Identity::from_secret(SECRET).public();
        knows.add(sender, "the C node").unwrap();
        let rpc: server::RpcHandler = Box::new(|_, _| RpcReply {
            status: gen::ERR_UNKNOWN_METHOD,
            body: Vec::new(),
        });
        std::fs::create_dir(c.d.join("share")).unwrap();
        let host = ava1::host::FolderHost {
            root: c.d.join("share"),
            jobs_dir: c.d.join("their-jobs"),
        };
        let ctx = ServerCtx::new(other, "the other node", knows, rpc).with_jobs(Arc::new(host));
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = ChaosProxy::start(l.local_addr().unwrap(), cfg)
            .await
            .unwrap();
        tokio::spawn(server::serve(l, Arc::new(ctx)));
        let app = Arc::new(c.session().await);
        Self { app, proxy, key, c }
    }

    /// `c2c.send` of `src` to `dest` in the other node's share: its answer, which comes when the folder is listed.
    async fn send(&self, job: [u8; 16], src: &Path, dest: &str) -> RpcReply {
        let q = C2cSend {
            job_id: job,
            host: "127.0.0.1".into(),
            port: self.proxy.addr.port(),
            key: self.key,
            token: [1; 16],
            src: src.to_str().unwrap().into(),
            dest: dest.into(),
            flags: 0,
        };
        let body = q.to_bytes().unwrap();
        self.app
            .rpc_within(gen::METHOD_C2C_SEND, &body, LIMIT)
            .await
            .unwrap()
    }

    async fn status(&self, job: [u8; 16]) -> Status {
        let (st, body) = rpc_ref(&self.app, gen::METHOD_JOB_STATUS, job)
            .await
            .unwrap();
        assert_eq!(st, gen::STATUS_OK, "job.status");
        Status::decode(&body).unwrap()
    }

    async fn until_data_arrives(&self, job: [u8; 16]) {
        let t = Instant::now();
        while self.status(job).await.bytes_received == 0 {
            assert!(t.elapsed() < LIMIT, "no data arrives");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    async fn ends_well(&self, job: [u8; 16]) {
        let t = Instant::now();
        loop {
            let st = self.status(job).await;
            match st.state {
                Some(0) => assert!(t.elapsed() < LIMIT, "it stands still: {st:?}"),
                Some(1) => return,
                _ => panic!("{st:?}"),
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn assert_same(&self, src: &Path, dest: &str) {
        let wrong = differences(&tree(src), &tree(&self.c.d.join("share").join(dest)));
        assert!(wrong.is_empty(), "{wrong:?}");
    }
}

fn answer(r: &RpcReply) -> (u16, String) {
    (r.status, String::from_utf8_lossy(&r.body).into_owned())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_folder_a_file_and_an_empty_folder_go_from_node_to_node() {
    let p = Pair::start("c2c-kinds", ChaosConfig::default()).await;
    let src = p.c.d.join("console");
    numbered(&src.join("sub"), 100, 3000);
    std::fs::write(src.join("none"), b"").unwrap();
    std::fs::write(src.join("big"), bytes_of(7, 1, 9 << 20)).unwrap();
    let empty = p.c.d.join("empty");
    std::fs::create_dir(&empty).unwrap();
    for (k, (from, dest)) in [
        (&src, "folder"),
        (&src.join("big"), "one"),
        (&empty, "empty"),
    ]
    .into_iter()
    .enumerate()
    {
        let job = [0x60 + k as u8; 16];
        let r = p.send(job, from, dest).await;
        assert_eq!(r.status, gen::STATUS_OK, "{dest}: {:?}", answer(&r));
        p.ends_well(job).await;
    }
    p.assert_same(&src, "folder");
    let share = p.c.d.join("share");
    assert!(std::fs::read(share.join("one")).unwrap() == std::fs::read(src.join("big")).unwrap());
    assert!(share.join("empty").is_dir());
}

/// The sending node opened its data lanes once. When they broke and the control connection lived, nobody opened them again:
/// the transfer stood at 0 B/s until the receiver gave up.
#[tokio::test(flavor = "multi_thread")]
async fn a_send_goes_on_when_its_lanes_break() {
    let slow = ChaosConfig {
        bytes_per_sec: Some(2 << 20),
        ..Default::default()
    };
    let p = Pair::start("c2c-lanes", slow).await;
    let src = p.c.d.join("console");
    std::fs::create_dir(&src).unwrap();
    std::fs::write(src.join("big"), bytes_of(7, 1, 24 << 20)).unwrap();
    let job = [0x64; 16];
    let r = p.send(job, &src, "dest").await;
    assert_eq!(r.status, gen::STATUS_OK, "{:?}", answer(&r));
    p.until_data_arrives(job).await;
    for _ in 0..4 {
        p.proxy.kill_newest_lane();
    }
    p.proxy.set_bytes_per_sec(None);
    p.ends_well(job).await;
    p.assert_same(&src, "dest");
}

/// While the source is listed, minutes for a big folder, there is no job yet. `job.cancel` found none and was forgotten, and
/// then the send began.
#[tokio::test(flavor = "multi_thread")]
async fn a_send_cancelled_while_its_source_is_listed_does_not_begin() {
    let p = Pair::start("c2c-cancel", ChaosConfig::default()).await;
    let src = p.c.d.join("console");
    numbered(&src, 300, 10);
    p.c.srv.knob("walks", 0);
    p.c.srv.knob("walk_gap_ms", 100); // five times
    let job = [0x65; 16];
    let (r, ()) = tokio::join!(p.send(job, &src, "dest"), async {
        until("the node lists the folder", || p.c.srv.walks() == 1).await;
        let (st, _) = rpc_ref(&p.app, gen::METHOD_JOB_CANCEL, job).await.unwrap();
        assert_eq!(st, gen::STATUS_OK, "job.cancel");
    });
    assert_eq!(r.status, gen::ERR_CANCELLED, "{:?}", answer(&r));
    assert!(!p.c.d.join("share/dest").exists());
}

/// The same send asked for again replaces the one that runs. It was refused, "still closing", until that one had ended.
#[tokio::test(flavor = "multi_thread")]
async fn a_send_begun_again_replaces_the_one_that_runs() {
    let slow = ChaosConfig {
        bytes_per_sec: Some(4 << 20),
        ..Default::default()
    };
    let p = Pair::start("c2c-again", slow).await;
    let src = p.c.d.join("console");
    std::fs::create_dir(&src).unwrap();
    std::fs::write(src.join("big"), bytes_of(7, 1, 24 << 20)).unwrap();
    let job = [0x66; 16];
    for _ in 0..3 {
        let r = p.send(job, &src, "dest").await;
        assert_eq!(r.status, gen::STATUS_OK, "{:?}", answer(&r));
        p.until_data_arrives(job).await;
    }
    p.proxy.set_bytes_per_sec(None);
    p.ends_well(job).await;
    p.assert_same(&src, "dest");
}
