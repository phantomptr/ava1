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

#[test]
fn files_deleted_from_a_finished_merge_are_sent_again() {
    case(7, "gonemerge");
}

#[test]
fn files_deleted_from_a_finished_folder_are_sent_again() {
    case(8, "gonestaged");
}

#[test]
fn a_finished_folder_deleted_whole_is_sent_again() {
    case(9, "gonewhole");
}

#[test]
fn a_deleted_file_is_noticed_while_the_finished_job_is_still_listed() {
    case(10, "gonelive");
}

#[test]
fn a_finished_folder_takes_a_changed_manifest_in_place() {
    case(11, "changed");
}

#[test]
fn a_staging_folder_deleted_midway_is_sent_again() {
    case(12, "gonepart");
}

#[test]
fn a_job_being_discarded_cannot_be_opened() {
    case(13, "discard");
}

#[test]
fn a_copy_with_the_smallest_grant_finishes() {
    case(14, "grant");
}

#[test]
fn a_once_only_operation_is_kept_the_whole_park_age() {
    case(15, "once");
}

#[test]
fn a_merged_game_leaves_no_held_file() {
    case(16, "heldmerge");
}

#[test]
fn a_game_whose_landing_sync_failed_is_still_released() {
    case(17, "landing");
}

#[test]
fn a_changed_manifest_without_its_journal_fails() {
    case(18, "nojournal");
}

#[test]
fn a_failed_job_ends_with_its_workers_waiting() {
    case(19, "waiting");
}

#[test]
fn files_in_flight_and_then_dropped_are_not_delivered() {
    case(20, "dropped");
}

#[test]
fn a_folder_that_became_a_file() {
    case(21, "dirtofile");
}

#[test]
fn a_log_that_cannot_be_read_now_is_kept() {
    case(22, "logread");
}

#[test]
fn a_duplicate_does_not_rewrite_a_file_being_synced() {
    case(23, "dup");
}

#[test]
fn a_compaction_without_memory_keeps_the_longer_journal() {
    case(24, "nomemcompact");
}

#[test]
fn a_batch_the_sweep_queue_has_no_room_for_fails() {
    case(25, "nomemqueue");
}

#[test]
fn a_sweep_that_cannot_note_a_folder_is_tried_again() {
    case(26, "nomemsweep");
}

#[test]
fn files_of_failed_sweeps_keep_their_place() {
    case(27, "sweepback");
}

#[test]
fn a_finished_folder_whose_change_was_not_journaled_is_updated_in_place() {
    case(28, "notjournaled");
}

#[test]
fn a_finished_folder_whose_manifest_is_gone_is_updated_in_place() {
    case(29, "nomanifest");
}

#[test]
fn a_staged_folder_that_starts_over_leaves_nothing_behind() {
    case(30, "startover");
}

#[test]
fn a_refused_folder_sent_with_changes_leaves_no_copy() {
    case(31, "refused");
}
