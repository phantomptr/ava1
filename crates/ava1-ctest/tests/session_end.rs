//! Why the C server ended a connection: every end of a connection that sent a byte is handed
//! to `on_end` with a reason (`ava1_end_t`), so an embedder can log why a session or a lane
//! closed. Each test makes the server end a connection one way and looks for its record.
#![cfg(unix)]
mod common;

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use ava1::conn::{FrameReader, FrameWriter};
use ava1::gen;
use ava1::keys::Identity;
use ava1::peers::PeerStore;
use ava1::session::connect;
use ava1::wire::FrameMessage;
use ava1_chaos::{ChaosConfig, ChaosProxy};
use ava1_ctest::*;
use common::{dir, fast, paired_client, SECRET};
use tokio::io::AsyncWriteExt;

/// The first record that has all of `parts`, waiting up to 4 s for it.
async fn wait_end(srv: &CServer, parts: &[&str]) -> String {
    let t = Instant::now();
    loop {
        let ends = srv.ends();
        if let Some(l) = ends.iter().find(|l| parts.iter().all(|p| l.contains(p))) {
            return l.clone();
        }
        assert!(
            t.elapsed() < Duration::from_secs(4),
            "no end record with {parts:?}; got {ends:#?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

type RawW = FrameWriter<tokio::net::tcp::OwnedWriteHalf>;
type RawR = FrameReader<tokio::net::tcp::OwnedReadHalf>;

/// A paired client driven by hand: handshake only, small receive buffer, no heartbeats.
async fn raw_session(addr: &str, me: &Identity) -> (RawR, RawW) {
    raw_session_with(addr, me, false).await
}

/// `raw_session`; `reset`: SO_LINGER 0, so closing it sends a RST instead of a FIN (what a
/// forwarder that gives up on a connection does).
async fn raw_session_with(addr: &str, me: &Identity, reset: bool) -> (RawR, RawW) {
    let sock = tokio::net::TcpSocket::new_v4().unwrap();
    sock.set_recv_buffer_size(4096).unwrap();
    if reset {
        // Deprecated because a nonzero linger blocks the dropping thread; zero never waits.
        #[allow(deprecated)]
        sock.set_linger(Some(Duration::ZERO)).unwrap();
    }
    let stream = sock.connect(addr.parse().unwrap()).await.unwrap();
    let (rh, wh) = stream.into_split();
    let (mut r, mut w) = (FrameReader::new(rh), FrameWriter::new(wh));
    let est = ava1::handshake::client(&mut r, &mut w, me, "raw", |_| true, 0)
        .await
        .unwrap();
    assert!(est.pairing.is_none());
    (r, w)
}

#[test]
fn a_record_is_one_line_with_every_field_and_no_forged_text() {
    let l = c_end_format(3, 54, "Connection reset by peer");
    assert_eq!(
        l,
        "sid=ab00000000000001 lane=3 reason=peer-reset err=54 ip=127.0.0.1 age_ms=1500 \
         idle_ms=20 peer=\"pc ?x??\" detail=\"Connection reset by peer\""
    );
    // A quote or a newline in the detail cannot end the field or start a second record.
    let l = c_end_format(12, 0, "a \"b\"\nreason=peer-bye");
    assert!(l.ends_with("detail=\"a ?b??reason=peer-bye\""), "{l}");
    assert!(!l.contains('\n'));
}

#[test]
fn every_reason_has_its_own_name() {
    let names: Vec<String> = (0..27).map(c_end_reason_name).collect();
    assert_eq!(names[0], "unknown");
    let mut uniq = names.clone();
    uniq.sort();
    uniq.dedup();
    assert_eq!(uniq.len(), names.len(), "{names:?}");
    assert!(names[1..].iter().all(|n| n != "unknown"));
    assert_eq!(c_end_reason_name(27), "unknown");
    assert_eq!(c_end_reason_name(-1), "unknown");
    assert_eq!(names[3], "peer-reset");
    assert_eq!(names[9], "send-stall");
    assert_eq!(names[21], "session-replaced");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_goodbye_ends_the_session_and_its_lanes_follow() {
    let d = dir("end-bye");
    let (me, peers) = paired_client(&d.join("peers"));
    let srv = CServer::start(SECRET, &d.join("peers"), 0, 100, 500, 500);
    srv.clear_ends();
    let s = connect(&srv.addr(), me, peers, "laptop", fast())
        .await
        .unwrap();
    let lane = s.open_lane().await.unwrap();
    // The record names the session by the id the client was given: the first 8 bytes in hex.
    let sid: String = s.session_id()[..8]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    s.close().await;
    let l = wait_end(&srv, &["lane=0 ", "reason=peer-bye"]).await;
    assert!(l.starts_with(&format!("sid={sid} ")), "{l}");
    assert!(l.contains("peer=\"laptop\""), "{l}");
    assert!(l.contains("ip=127.0.0.1"), "{l}");
    // The lane's own connection is still open on this side: the server ends it because its
    // session is gone, and says so.
    let sid = &l[..l.find(' ').unwrap()];
    wait_end(&srv, &[sid, "lane=1 ", "reason=session-ended"]).await;
    drop(lane);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_silent_peer_ends_by_idle_timeout() {
    let d = dir("end-idle");
    let (me, peers) = paired_client(&d.join("peers"));
    let srv = CServer::start(SECRET, &d.join("peers"), 0, 100, 500, 500);
    srv.clear_ends();
    let proxy = ChaosProxy::start(srv.addr().parse().unwrap(), ChaosConfig::default())
        .await
        .unwrap();
    let s = connect(&proxy.addr.to_string(), me, peers, "laptop", fast())
        .await
        .unwrap();
    let _lane = s.open_lane().await.unwrap();
    srv.clear_ends();
    proxy.blackhole(true);
    let l = wait_end(&srv, &["lane=0 ", "reason=idle-timeout"]).await;
    assert!(l.contains("nothing received for 500 ms"), "{l}");
    wait_end(&srv, &["lane=1 ", "reason="]).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reset_connection_is_named_a_peer_reset() {
    let d = dir("end-reset");
    let (me, _peers) = paired_client(&d.join("peers"));
    let srv = CServer::start(SECRET, &d.join("peers"), 0, 100, 2000, 500);
    srv.clear_ends();
    let (r, w) = raw_session_with(&srv.addr(), &me, true).await;
    // Dropping a write half would send a FIN first; forgotten, the socket closes once, with the
    // read half, and SO_LINGER 0 makes that close a RST.
    w.into_inner().forget();
    drop(r);
    let l = wait_end(&srv, &["lane=0 ", "reason=peer-reset"]).await;
    assert!(
        l.contains("err=54") || l.contains("err=104") || l.contains("err=32"),
        "{l}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_closed_socket_without_goodbye_is_a_peer_close() {
    let d = dir("end-fin");
    let (me, _peers) = paired_client(&d.join("peers"));
    let srv = CServer::start(SECRET, &d.join("peers"), 0, 100, 2000, 500);
    srv.clear_ends();
    let (r, w) = raw_session(&srv.addr(), &me).await;
    // Only our sending side ends (a FIN). The read half stays open, so the server's Pings are
    // still taken in and never answered with a RST that could overtake the FIN.
    drop(w);
    wait_end(&srv, &["lane=0 ", "reason=peer-closed"]).await;
    drop(r);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_new_session_of_the_same_device_replaces_the_old_one() {
    let d = dir("end-supersede");
    let (me, peers) = paired_client(&d.join("peers"));
    let srv = CServer::start(SECRET, &d.join("peers"), 0, 100, 2000, 500);
    srv.clear_ends();
    let a = connect(&srv.addr(), me.clone(), peers.clone(), "laptop", fast())
        .await
        .unwrap();
    let b = connect(&srv.addr(), me, peers, "laptop", fast())
        .await
        .unwrap();
    let l = wait_end(&srv, &["lane=0 ", "reason=session-replaced"]).await;
    assert!(l.contains("the device opened a new session"), "{l}");
    assert_eq!(srv.ends().len(), 1, "only the old session ended");
    drop((a, b));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stranger_while_pairing_is_closed_is_refused() {
    let d = dir("end-refused");
    let srv = CServer::start(SECRET, &d.join("peers"), 0, 100, 500, 500);
    srv.clear_ends();
    let r = connect(
        &srv.addr(),
        Arc::new(Identity::generate().unwrap()),
        Arc::new(Mutex::new(PeerStore::in_memory())),
        "stranger",
        fast(),
    )
    .await;
    assert!(r.is_err());
    let l = wait_end(&srv, &["lane=0 ", "reason=refused"]).await;
    assert!(l.contains("peer=\"stranger\""), "{l}");
    assert!(l.contains("not paired and pairing is closed"), "{l}");
}

/// Which of our sends notices first depends on timing: a stalled send, or the queue to the peer filling up.
/// Both say the peer stopped reading; neither blames the peer for closing. Now and then the kernel drops the
/// flood's packets too (the peer's 4 KiB buffer is full) and retransmits them ever later, so nothing arrives for
/// 500 ms either: a true idle-timeout, which says nothing about our sends. Only then another try.
#[tokio::test(flavor = "multi_thread")]
async fn a_peer_that_stops_reading_is_a_send_stall() {
    let d = dir("end-stall");
    let (me, _peers) = paired_client(&d.join("peers"));
    let srv = CServer::start(SECRET, &d.join("peers"), 0, 100, 500, 500);
    for _ in 0..5 {
        let l = end_of_a_peer_that_stops_reading(&srv, &me).await;
        if l.contains("reason=send-stall") || l.contains("reason=queue-full") {
            return;
        }
        assert!(l.contains("reason=idle-timeout"), "{l}");
    }
    panic!("five sessions ended as idle, none by a stalled send");
}

async fn end_of_a_peer_that_stops_reading(srv: &CServer, me: &Identity) -> String {
    srv.clear_ends();
    let (_r, mut w) = raw_session(&srv.addr(), me).await; // _r is never read
    let flood = tokio::spawn(async move {
        let q = gen::RpcRequest {
            method: gen::METHOD_NODE_INFO,
            body: Vec::new(),
        };
        let mut id = 1u32;
        while w.send_msg(id, &q).await.is_ok() {
            id = id.wrapping_add(1);
        }
    });
    let l = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            if let Some(l) = srv.ends().into_iter().find(|l| l.contains("lane=0 ")) {
                return l;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the session ended");
    flood.abort();
    l
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dripping_frame_is_a_slow_frame() {
    let d = dir("end-drip");
    let (me, _peers) = paired_client(&d.join("peers"));
    let srv = CServer::start_with(
        SECRET,
        &d.join("peers"),
        ffi::TestOpts {
            ping_ms: 100,
            dead_ms: 500,
            handshake_ms: 500,
            min_frame_rate: 64 * 1024,
            ..Default::default()
        },
    );
    srv.clear_ends();
    let (_r, w) = raw_session(&srv.addr(), &me).await;
    let mut stream = w.into_inner();
    let header = ava1::frame::Header {
        ty: gen::RpcRequest::TYPE,
        flags: ava1::frame::FLAG_SEALED,
        channel: 2,
        body_len: 60_000,
    }
    .encode();
    stream.write_all(&header).await.unwrap();
    let drip = tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(100)).await;
            if stream.write_all(&[0]).await.is_err() {
                return;
            }
        }
    });
    let l = tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            if let Some(l) = srv.ends().into_iter().find(|l| l.contains("lane=0 ")) {
                return l;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the rate floor ended the session");
    drip.abort();
    assert!(l.contains("reason=slow-frame"), "{l}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_per_address_limit_is_recorded() {
    let d = dir("end-limit");
    let srv = CServer::start_with(
        SECRET,
        &d.join("peers"),
        ffi::TestOpts {
            ping_ms: 100,
            dead_ms: 500,
            handshake_ms: 2000,
            max_conns_per_ip: 2,
            ..Default::default()
        },
    );
    srv.clear_ends();
    let mut held = Vec::new();
    for _ in 0..3 {
        held.push(tokio::net::TcpStream::connect(srv.addr()).await.unwrap());
    }
    let l = wait_end(&srv, &["reason=limit"]).await;
    assert!(l.contains("too many connections from this address"), "{l}");
    assert!(l.starts_with("sid=0000000000000000 lane=0 "), "{l}");
    drop(held);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_connection_that_sends_nothing_leaves_no_record() {
    let d = dir("end-probe");
    let srv = CServer::start(SECRET, &d.join("peers"), 0, 100, 500, 300);
    srv.clear_ends();
    drop(tokio::net::TcpStream::connect(srv.addr()).await.unwrap());
    let held = tokio::net::TcpStream::connect(srv.addr()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(800)).await; // past the handshake limit
    drop(held);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(srv.ends().is_empty(), "{:?}", srv.ends());
}
