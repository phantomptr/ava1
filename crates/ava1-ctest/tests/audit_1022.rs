#![cfg(unix)]
//! Regression tests for the 1.0.22 audit (the C node).
mod common;

use std::ffi::{c_char, c_int, c_void};
use std::sync::Arc;
use std::time::Duration;

use ava1::gen::{self, *};
use ava1::router::{Inbound, JobLink};
use ava1::session::{connect, Session};
use ava1::wire::{FrameMessage, Message};
use ava1_ctest::CServer;
use common::*;

/// The tests share the C node's globals (its job table, the test delays).
static ONE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

type OpFn = extern "C" fn(*mut c_void, *mut c_void, *const u8, usize) -> c_int;

extern "C" {
    fn ava1_test_set_open_work_delay_ms(ms: u32);
    fn ava1_job_reap(now: u64);
    fn ava1_mono_ms() -> u64;
    fn ava1_job_count() -> u32;
    fn ava1_job_create(id: *const u8, owner: *const u8) -> *mut c_void;
    fn ava1_job_put(j: *mut c_void);
    fn ava1_op_register(op: u8, f: OpFn, arg: *mut c_void) -> c_int;
    fn ava1_op_message(c: *mut c_void, fmt: *const c_char, ...);
    fn ava1_server_forget(key: *const u8) -> c_int;
    fn ava1_server_open_pairing(s: u32);
    fn ava1_server_pairing_open() -> c_int;
    static mut ava1_data_test_cancel_delay_ms: u32;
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

async fn control(link: &mut JobLink, ty: u8) -> ava1::conn::Frame {
    loop {
        let next = tokio::time::timeout(Duration::from_secs(30), link.rx.recv());
        match next.await.expect("no such frame in 30 s").expect("closed") {
            Inbound::Control(f) if f.ty == ty => return f,
            _ => {}
        }
    }
}

async fn status(s: &Session, job: [u8; 16]) -> (u16, Option<Status>) {
    let body = JobRef { job_id: job }.to_bytes().unwrap();
    let r = s.rpc(gen::METHOD_JOB_STATUS, &body).await.unwrap();
    (r.status, Status::decode(&r.body).ok())
}

fn cancel(job: [u8; 16]) -> JobCancel {
    JobCancel {
        job_id: job,
        reason: gen::ERR_CANCELLED,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_late_cancel_of_an_ended_session_leaves_the_new_download() {
    let _one = ONE.lock().await;
    ava1_ctest::c_set_read_allowed(true);
    let d = dir("late-cancel");
    let f = d.join("f.bin");
    std::fs::write(&f, vec![1u8; 1 << 20]).unwrap();
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = data_server(&d);
    let job = [0x32; 16];
    let open = JobOpen {
        job_id: job,
        kind: gen::JOB_DOWNLOAD,
        root: f.to_str().unwrap().into(),
        credit: Some(4 << 20),
        ..Default::default()
    };
    unsafe { ava1_test_set_open_work_delay_ms(1500) };
    let a = connect(&srv.addr(), me.clone(), mine.clone(), "rust", calm())
        .await
        .unwrap();
    let la = a.job(job);
    la.control.send(&open).await.unwrap();
    la.control.send(&cancel(job)).await.unwrap(); // queues behind the slow open
    tokio::time::sleep(Duration::from_millis(500)).await;
    unsafe { ava1_test_set_open_work_delay_ms(0) };
    a.close().await;
    let b = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    let mut lb = b.job(job);
    lb.control.send(&open).await.unwrap();
    control(&mut lb, ManifestEnd::TYPE).await;
    tokio::time::sleep(Duration::from_millis(2500)).await; // the old session's frames have run
    let (st, body) = status(&b, job).await;
    assert_eq!((st, body.unwrap().state), (0, Some(0)), "still running");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_opened_right_after_its_cancel_is_there_or_busy() {
    let _one = ONE.lock().await;
    let d = dir("cancel-open");
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = data_server(&d);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    let job = [0x33; 16];
    let mut link = s.job(job);
    let open = JobOpen {
        job_id: job,
        kind: gen::JOB_UPLOAD,
        root: d.join("dst").to_str().unwrap().into(),
        ..Default::default()
    };
    link.control.send(&open).await.unwrap();
    control(&mut link, JobOpenAck::TYPE).await;
    unsafe { ava1_data_test_cancel_delay_ms = 30 };
    for round in 0..20 {
        link.control.send(&cancel(job)).await.unwrap();
        link.control.send(&open).await.unwrap();
        let mut a: JobOpenAck = control(&mut link, JobOpenAck::TYPE).await.decode().unwrap();
        if a.status == gen::STATUS_OK {
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(
                status(&s, job).await.0,
                0,
                "opened, then gone (round {round})"
            );
        }
        while a.status != gen::STATUS_OK {
            assert_eq!(a.status, gen::ERR_BUSY);
            tokio::time::sleep(Duration::from_millis(5)).await;
            link.control.send(&open).await.unwrap();
            a = control(&mut link, JobOpenAck::TYPE).await.decode().unwrap();
        }
    }
    unsafe { ava1_data_test_cancel_delay_ms = 0 };
}

#[tokio::test(flavor = "multi_thread")]
async fn nothing_is_uploaded_into_a_source_a_move_still_deletes() {
    let _one = ONE.lock().await;
    let d = dir("move-src");
    write_tree(&d.join("pc"), 20, |_| 2048);
    copy_dir(&d.join("pc"), &d.join("usb"));
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = data_server(&d);
    srv.knob("copy_delete_delay_ms", 1500);
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    let mv = [0x51; 16];
    let body = JobCopy {
        job_id: mv,
        src: d.join("usb").to_str().unwrap().into(),
        dest: d.join("data").to_str().unwrap().into(),
        flags: gen::JF_MOVE,
    }
    .to_bytes()
    .unwrap();
    assert_eq!(s.rpc(gen::METHOD_JOB_COPY, &body).await.unwrap().status, 0);
    let mut deleting = false;
    for _ in 0..1000 {
        let now = status(&s, mv).await.1.and_then(|x| x.current);
        deleting = now.as_deref() == Some("deleting source");
        if deleting {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(deleting);
    let mut link = s.job([0x52; 16]);
    let open = JobOpen {
        job_id: [0x52; 16],
        kind: gen::JOB_UPLOAD,
        root: d.join("usb").to_str().unwrap().into(),
        ..Default::default()
    };
    link.control.send(&open).await.unwrap();
    let a: JobOpenAck = control(&mut link, JobOpenAck::TYPE).await.decode().unwrap();
    srv.knob("copy_delete_delay_ms", 0);
    assert_eq!(a.status, gen::ERR_BUSY);
    for _ in 0..1000 {
        if !d.join("usb").exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    link.control.send(&open).await.unwrap();
    let a: JobOpenAck = control(&mut link, JobOpenAck::TYPE).await.decode().unwrap();
    assert_eq!(a.status, gen::STATUS_OK, "free again once it is deleted");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_job_stamped_after_the_reaper_looked_at_the_clock_stays() {
    let _one = ONE.lock().await;
    let d = dir("reap");
    let _srv = data_server(&d);
    unsafe {
        let now = ava1_mono_ms();
        std::thread::sleep(Duration::from_millis(3));
        let j = ava1_job_create([9u8; 16].as_ptr(), [1u8; 32].as_ptr());
        let n = ava1_job_count();
        ava1_job_reap(now);
        let left = ava1_job_count();
        ava1_job_put(j);
        assert_eq!(left, n);
    }
}

extern "C" fn says_a_long_name(_a: *mut c_void, c: *mut c_void, _p: *const u8, _n: usize) -> c_int {
    let s = std::ffi::CString::new(format!("xx{}", "日".repeat(60))).unwrap();
    unsafe { ava1_op_message(c, c"%s".as_ptr(), s.as_ptr()) };
    0
}

#[tokio::test(flavor = "multi_thread")]
async fn an_operations_long_text_is_still_text() {
    let _one = ONE.lock().await;
    let d = dir("op-text");
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = data_server(&d);
    unsafe { ava1_op_register(77, says_a_long_name, std::ptr::null_mut()) };
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    let run = JobRun {
        job_id: [5; 16],
        op: 77,
        ..Default::default()
    };
    s.rpc(gen::METHOD_JOB_RUN, &run.to_bytes().unwrap())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let (st, body) = status(&s, [5; 16]).await;
    assert_eq!(st, 0);
    assert!(body.is_some(), "job.status can be read");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_removed_device_opens_no_pairing_window() {
    let _one = ONE.lock().await;
    for round in 0..15 {
        let d = dir("forget");
        let (me, mine) = paired_client(&d.join("peers"));
        let srv = data_server(&d);
        let s = connect(&srv.addr(), me.clone(), mine, "rust", calm())
            .await
            .unwrap();
        let s = Arc::new(s);
        let body = PairingOpen { seconds: 600 }.to_bytes().unwrap();
        for _ in 0..64 {
            let (s, body) = (s.clone(), body.clone());
            tokio::spawn(
                async move { while s.rpc(gen::METHOD_PAIRING_OPEN, &body).await.is_ok() {} },
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        unsafe {
            ava1_server_forget(me.public().as_ptr());
            ava1_server_open_pairing(0);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(unsafe { ava1_server_pairing_open() }, 0, "round {round}");
    }
}
