#![cfg(unix)]
//! `ava1_data_cfg_t.fd_limit`. A file of its own: the probe runs once per process, so no other test may start the
//! data layer first.
mod common;

#[test]
fn a_given_descriptor_limit_is_used_without_a_probe() {
    let d = common::dir("fd-limit");
    assert_eq!(ava1_ctest::c_fd_limit(&d.join("jobs")), 0);
}
