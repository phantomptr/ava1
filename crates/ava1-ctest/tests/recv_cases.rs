//! Whole-receiver scenarios (csrc/recv_cases.c): what a restart, a changed manifest or a new session finds when
//! something failed just before. Each of these once lost data, hung or crashed the node.
#![cfg(unix)]
use std::ffi::{CStr, CString};

use ava1_ctest::*;

fn case(n: i32, tag: &str) {
    let d = TempDir::new(format!("ava1-case-{tag}-{}", std::process::id()));
    let base = CString::new(d.to_str().unwrap()).unwrap();
    let r = unsafe { ffi::ava1_test_recv_case(n, base.as_ptr()) };
    if !r.is_null() {
        panic!("{}", unsafe { CStr::from_ptr(r) }.to_string_lossy());
    }
}

#[test]
fn a_recovery_that_cannot_write_now_keeps_the_log_it_needs() {
    case(0, "keep");
}

#[test]
fn a_job_whose_recovery_failed_is_refused_not_started_afresh() {
    case(1, "refuse");
}

#[test]
fn a_changed_manifest_is_taken_while_large_files_hold_every_descriptor() {
    case(2, "slots");
}

#[test]
fn a_changed_manifest_after_a_failed_write_never_mixes_files() {
    case(3, "mix");
}

#[test]
fn a_finished_upload_whose_files_settled_is_not_listed_as_unfinished() {
    case(4, "parked");
}

#[test]
fn a_file_root_left_from_the_old_session_does_not_block_the_new_manifest() {
    case(5, "stale-root");
}

#[test]
fn a_late_sweep_leaves_a_file_the_user_has_changed_since() {
    case(6, "edited");
}
