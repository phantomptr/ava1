#![cfg(unix)]
//! `ava1_server_cfg_t.on_rpc_fail`: the application, not the library, decides which failed RPCs are logged.
mod common;

use ava1::gen::{self, DiskCalibrate, JobRef};
use ava1::session::connect;
use ava1::wire::Message;
use ava1_ctest::CServer;
use common::*;

extern "C" {
    fn ava1_test_rpc_fail_hook(on: i32);
    fn ava1_test_rpc_fails(out: *mut u32);
}

/// How many were reported, and the last one's method, status and length of its cause.
fn fails() -> [u32; 4] {
    let mut o = [0u32; 4];
    unsafe { ava1_test_rpc_fails(o.as_mut_ptr()) };
    o
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_rpc_goes_to_the_applications_hook() {
    let d = dir("rpc-fail");
    let (me, mine) = paired_client(&d.join("peers"));
    unsafe { ava1_test_rpc_fail_hook(1) };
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
    // One that works is not reported.
    assert_eq!(
        s.rpc(gen::METHOD_JOB_LIST, &[]).await.unwrap().status,
        gen::STATUS_OK
    );
    assert_eq!(fails()[0], 0);
    let id = JobRef { job_id: [9; 16] }.to_bytes().unwrap();
    let r = s.rpc(gen::METHOD_JOB_STATUS, &id).await.unwrap();
    assert_eq!(r.status, gen::ERR_UNKNOWN_JOB);
    let f = fails();
    assert_eq!(
        f[..3],
        [
            1,
            u32::from(gen::METHOD_JOB_STATUS),
            u32::from(gen::ERR_UNKNOWN_JOB)
        ]
    );
    // One with a cause: the hook has its text.
    let c = DiskCalibrate {
        dir: d.join("none/there").to_str().unwrap().into(),
        files: 8,
        size: 4096,
    }
    .to_bytes()
    .unwrap();
    let r = s.rpc(gen::METHOD_DISK_CALIBRATE, &c).await.unwrap();
    assert_ne!(r.status, gen::STATUS_OK);
    assert!(!r.body.is_empty());
    let f = fails();
    assert_eq!((f[0], f[2]), (2, u32::from(r.status)));
    assert_eq!(f[3] as usize, r.body.len().min(200));
    unsafe { ava1_test_rpc_fail_hook(0) };
}
