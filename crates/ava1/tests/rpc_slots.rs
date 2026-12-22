//! SPEC.md §7.4: a call's slot is free before its reply is sent.
mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use ava1::gen;
use ava1::session::{connect, Timing};
use common::*;

#[tokio::test(flavor = "multi_thread")]
async fn a_call_made_after_a_reply_is_never_the_ninth() {
    let (s_id, c_id) = (
        ava1::keys::Identity::generate().unwrap(),
        Arc::new(ava1::keys::Identity::generate().unwrap()),
    );
    let mut sp = ava1::peers::PeerStore::in_memory();
    sp.add(c_id.public(), "client").unwrap();
    let mut cp = ava1::peers::PeerStore::in_memory();
    cp.add(s_id.public(), "server").unwrap();
    let ctx = ava1::server::ServerCtx::new(s_id, "node", sp, node_info_rpc("node"));
    let (addr, _ctx) = start(ctx).await;
    let s = Arc::new(
        connect(
            &addr.to_string(),
            c_id,
            Arc::new(std::sync::Mutex::new(cp)),
            "laptop",
            Timing::default(),
        )
        .await
        .unwrap(),
    );
    // Eight callers, each with one call at a time.
    let until = Instant::now() + Duration::from_secs(3);
    let mut callers = Vec::new();
    for _ in 0..8 {
        let s = s.clone();
        callers.push(tokio::spawn(async move {
            let (mut calls, mut busy) = (0u32, 0u32);
            while Instant::now() < until {
                let r = s.rpc(gen::METHOD_NODE_INFO, &[]).await.unwrap();
                calls += 1;
                busy += u32::from(r.status == gen::ERR_BUSY);
            }
            (calls, busy)
        }));
    }
    let (mut calls, mut busy) = (0, 0);
    for c in callers {
        let (n, b) = c.await.unwrap();
        calls += n;
        busy += b;
    }
    assert_eq!(busy, 0, "of {calls} calls");
}
