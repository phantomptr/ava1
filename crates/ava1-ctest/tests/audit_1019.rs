#![cfg(unix)]
//! Regressions of the 1.0.19 audit that need the network: a forgotten device's tickets, a lane that is joined
//! again while it carries a download, an open whose session ended, long resumes, and cut names in messages.
mod common;

use std::ffi::CString;
use std::time::Duration;

use ava1::conn::{FrameReader, FrameWriter};
use ava1::gen::{self, ClientInfo, HelloInfo, Hs1, Hs2, Hs3, JobCopy, JobMap, JobOpen, JobOpenAck};
use ava1::gen::{FileRange, JobRef, ManifestEnd, SkipProgress, Welcome};
use ava1::keys::{self, Handshake, Identity};
use ava1::peers::PeerStore;
use ava1::router::{Inbound, JobLink};
use ava1::session::connect;
use ava1::wire::{FrameMessage, Message};
use ava1_ctest::CServer;
use common::*;
use tokio::net::TcpStream;

extern "C" {
    fn ava1_server_c2c_allow(
        key: *const u8,
        job: *const u8,
        owner: *const u8,
        root: *const std::ffi::c_char,
        token: *mut u8,
    ) -> i32;
    fn ava1_server_forget(key: *const u8) -> i32;
    fn ava1_test_set_open_work_delay_ms(ms: u32);
}

fn data_server(d: &std::path::Path) -> CServer {
    CServer::start_data(
        SECRET,
        &d.join("peers"),
        &d.join("jobs"),
        200,
        5000,
        5000,
        0,
    )
}

/// A handshake that shows a ticket, as a node sending to another node does. The type of the server's answer.
async fn knock(addr: &str, me: &Identity, token: [u8; 16]) -> u8 {
    let (r, w) = TcpStream::connect(addr).await.unwrap().into_split();
    let (mut r, mut w) = (FrameReader::new(r), FrameWriter::new(w));
    let v = gen::PROTOCOL_VERSION;
    let mut hs = Handshake::initiator(me).unwrap();
    let hello = HelloInfo {
        version_min: v,
        version_max: v,
        caps: 0,
    };
    let noise = hs.write(&hello.to_bytes().unwrap()).unwrap();
    w.send_msg(0, &Hs1 { noise }).await.unwrap();
    let m2: Hs2 = r.recv().await.unwrap().decode().unwrap();
    hs.read(&m2.noise).unwrap();
    let ci = ClientInfo {
        nonce_c: keys::random_bytes().unwrap(),
        name: Some("console B".into()),
        token: Some(token),
    };
    let noise = hs.write(&ci.to_bytes().unwrap()).unwrap();
    w.send_msg(0, &Hs3 { noise }).await.unwrap();
    let k = hs.finish();
    w.set_key(keys::control_key(&k.c2s));
    r.set_key(keys::control_key(&k.s2c));
    r.recv().await.unwrap().ty
}

#[tokio::test(flavor = "multi_thread")]
async fn forgetting_a_device_ends_the_tickets_it_gave_out() {
    let d = dir("forget-ticket");
    let owner = Identity::generate().unwrap();
    PeerStore::load(&d.join("peers"))
        .unwrap()
        .add(owner.public(), "phone")
        .unwrap();
    let srv = data_server(&d);
    let other = Identity::generate().unwrap();
    let root = CString::new(d.join("dst").to_str().unwrap()).unwrap();
    let mut token = [0u8; 16];
    let rc = unsafe {
        ava1_server_c2c_allow(
            other.public().as_ptr(),
            [7u8; 16].as_ptr(),
            owner.public().as_ptr(),
            root.as_ptr(),
            token.as_mut_ptr(),
        )
    };
    assert_eq!(rc, 0);
    assert_eq!(knock(&srv.addr(), &other, token).await, Welcome::TYPE);
    assert_eq!(unsafe { ava1_server_forget(owner.public().as_ptr()) }, 0);
    assert_eq!(knock(&srv.addr(), &other, token).await, gen::Error::TYPE);
}

async fn control(link: &mut JobLink, ty: u8) -> ava1::conn::Frame {
    loop {
        let next = tokio::time::timeout(Duration::from_secs(30), link.rx.recv());
        match next.await.expect("no such frame in 30 s").expect("closed") {
            Inbound::Control(f) if f.ty == ty => return f,
            _ => {}
        }
    }
}

async fn open_download(link: &mut JobLink, job: [u8; 16], src: &str, credit: u64) {
    let open = JobOpen {
        job_id: job,
        kind: gen::JOB_DOWNLOAD,
        root: src.into(),
        credit: Some(credit),
        ..Default::default()
    };
    link.control.send(&open).await.unwrap();
}

async fn answer_map(link: &JobLink, job: [u8; 16], partial: Vec<FileRange>) {
    let map = JobMap {
        job_id: job,
        status: 0,
        last: 1,
        partial,
        ..Default::default()
    };
    link.control.send(&map).await.unwrap();
}

/// The client joins lane 1 again while the node still holds the old connection. The old one's end must not
/// stop the sending on the new one.
#[tokio::test(flavor = "multi_thread")]
async fn a_lane_joined_again_goes_on_sending() {
    ava1_ctest::c_set_read_allowed(true);
    let d = dir("rejoin");
    let f = d.join("f.bin");
    std::fs::write(&f, vec![0x5au8; 32 << 20]).unwrap();
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = data_server(&d);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    let job = [0x31; 16];
    let mut link = s.job(job);
    let id = link.opener().unwrap().open().await.unwrap();
    open_download(&mut link, job, f.to_str().unwrap(), 16 << 20).await;
    let ack: JobOpenAck = control(&mut link, JobOpenAck::TYPE).await.decode().unwrap();
    assert_eq!(ack.status, 0);
    let _new = s.reopen_lane_for_test(id).await.unwrap();
    tokio::time::sleep(Duration::from_millis(1500)).await; // the replaced connection has reported its end
    control(&mut link, ManifestEnd::TYPE).await;
    answer_map(&link, job, vec![]).await;
    // Everything from here on needs a writer for the lane.
    let got = tokio::time::timeout(Duration::from_secs(20), async {
        while let Some(m) = link.rx.recv().await {
            if matches!(m, Inbound::Lane { .. }) {
                return true;
            }
        }
        false
    });
    assert!(got.await.expect("nothing was sent on the lane"));
}

/// Session A's open waits for the drive while A ends; the device's next session opens the same download. A's
/// late open must leave it alone.
#[tokio::test(flavor = "multi_thread")]
async fn a_late_download_open_of_an_ended_session_takes_nothing_over() {
    ava1_ctest::c_set_read_allowed(true);
    let d = dir("late-dl");
    let f = d.join("f.bin");
    std::fs::write(&f, vec![1u8; 1 << 20]).unwrap();
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = data_server(&d);
    let job = [0x32; 16];
    unsafe { ava1_test_set_open_work_delay_ms(2500) };
    let a = connect(&srv.addr(), me.clone(), mine.clone(), "rust", calm())
        .await
        .unwrap();
    let mut la = a.job(job);
    open_download(&mut la, job, f.to_str().unwrap(), 4 << 20).await;
    tokio::time::sleep(Duration::from_millis(500)).await; // A's open is in its slow part
    unsafe { ava1_test_set_open_work_delay_ms(0) };
    a.close().await;
    let b = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    let mut lb = b.job(job);
    open_download(&mut lb, job, f.to_str().unwrap(), 4 << 20).await;
    control(&mut lb, ManifestEnd::TYPE).await;
    tokio::time::sleep(Duration::from_millis(3500)).await; // A's open has run to its end
    assert_eq!(srv.job_attached(job), 1, "B's download is still B's");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sender_reading_past_what_the_receiver_has_says_so() {
    ava1_ctest::c_set_read_allowed(true);
    let d = dir("skip");
    let f = d.join("f.bin");
    let size = 24u64 << 20;
    std::fs::write(&f, vec![2u8; size as usize]).unwrap();
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = data_server(&d);
    srv.knob("skip_every_ms", 0);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    let job = [0x33; 16];
    let mut link = s.job(job);
    let _lane = link.opener().unwrap().open().await.unwrap();
    open_download(&mut link, job, f.to_str().unwrap(), 64 << 20).await;
    control(&mut link, ManifestEnd::TYPE).await;
    let have = FileRange {
        file_id: 0,
        offset: 0,
        len: 16 << 20,
    };
    answer_map(&link, job, vec![have]).await;
    let p: SkipProgress = control(&mut link, SkipProgress::TYPE)
        .await
        .decode()
        .unwrap();
    srv.knob("skip_every_ms", 5000);
    assert_eq!(p.job_id, job);
    assert!(p.bytes_skipped > 0 && p.bytes_skipped <= 16 << 20);
}

/// The path does not fit the message and is cut inside a character: the answer must still decode.
#[tokio::test(flavor = "multi_thread")]
async fn an_error_naming_a_long_non_ascii_path_is_readable() {
    ava1_ctest::c_set_read_allowed(true);
    let d = dir("utf8");
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = data_server(&d);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    // Three lengths, so that one of them is cut inside a three-byte character whatever the temp dir is.
    for pad in 0..3u8 {
        let job = [0x40 + pad; 16];
        let mut link = s.job(job);
        let name = format!("{}{}", "x".repeat(pad as usize), "日".repeat(70));
        let p = d.join(name);
        open_download(&mut link, job, p.to_str().unwrap(), 4 << 20).await;
        let ack = control(&mut link, JobOpenAck::TYPE).await;
        let ack: JobOpenAck = ack.decode().expect("an ack the client can read");
        assert_eq!(ack.status, gen::ERR_PATH);
    }
}

/// A copy issued again with fewer files, and cancelled before it took the new list (ASan sees the old bug).
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_issued_again_with_fewer_files_can_be_cancelled_at_once() {
    let d = dir("shrink");
    write_tree(&d.join("src"), 1500, |_| 64);
    let (me, mine) = paired_client(&d.join("peers"));
    let mut srv = data_server(&d);
    let job = [0x34; 16];
    let body = JobCopy {
        job_id: job,
        src: d.join("src").to_str().unwrap().into(),
        dest: d.join("dst").to_str().unwrap().into(),
        flags: gen::JF_OVERWRITE,
    }
    .to_bytes()
    .unwrap();
    let id = JobRef { job_id: job }.to_bytes().unwrap();
    {
        let s = connect(&srv.addr(), me.clone(), mine.clone(), "rust", calm())
            .await
            .unwrap();
        let r = s.rpc(gen::METHOD_JOB_COPY, &body).await.unwrap();
        assert_eq!(r.status, gen::STATUS_OK);
        tokio::time::sleep(Duration::from_millis(300)).await; // its manifest is journaled
    }
    srv.restart_data();
    std::fs::remove_dir_all(d.join("src")).unwrap();
    write_tree(&d.join("src"), 3, |_| 64);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    for _ in 0..5 {
        let r = s.rpc(gen::METHOD_JOB_COPY, &body).await.unwrap();
        assert!(r.status == gen::STATUS_OK || r.status == gen::ERR_BUSY);
        s.rpc(gen::METHOD_JOB_CANCEL, &id).await.unwrap();
    }
}

/// A file the node cannot read ends the download with that cause, not with a stall half a minute later.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_the_node_cannot_read_ends_the_download_with_the_cause() {
    use ava1::recv::{download_job, LocalSink, RecvOptions};
    use ava1::send::SendError;
    use std::os::unix::fs::PermissionsExt;
    ava1_ctest::c_set_read_allowed(true);
    let d = dir("unreadable");
    write_tree(&d.join("src"), 3, |_| 64);
    let bad = d.join("src/no");
    std::fs::write(&bad, b"secret").unwrap();
    std::fs::set_permissions(&bad, std::fs::Permissions::from_mode(0o000)).unwrap();
    if std::fs::read(&bad).is_ok() {
        return; // root reads anything
    }
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = data_server(&d);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    let mut link = s.job([0x35; 16]);
    let o = RecvOptions {
        credit: 64 << 20,
        flags: 0,
        jobs_dir: d.join("ejobs"),
        ordered: false,
        progress: Default::default(),
        cancel: Default::default(),
        progress_deadline: None,
    };
    let sink = std::sync::Arc::new(LocalSink::new(d.join("got"), false));
    let src = d.join("src");
    let r = download_job(&mut link, src.to_str().unwrap(), 0, sink, o).await;
    let told = matches!(&r, Err(SendError::Refused { status, .. }) if *status == gen::ERR_IO);
    assert!(told, "{r:?}");
    // On the wire it is a JobCancel with the reason, which every receiver understands.
    let job = [0x36; 16];
    let mut raw = s.job(job);
    let _lane = raw.opener().unwrap().open().await.unwrap();
    open_download(&mut raw, job, src.to_str().unwrap(), 16 << 20).await;
    control(&mut raw, ManifestEnd::TYPE).await;
    answer_map(&raw, job, vec![]).await;
    let c = control(&mut raw, gen::JobCancel::TYPE).await;
    assert_eq!(c.decode::<gen::JobCancel>().unwrap().reason, gen::ERR_IO);
}
