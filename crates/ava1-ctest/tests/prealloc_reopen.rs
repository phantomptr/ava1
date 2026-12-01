//! The reopen after preallocation (ps5upload issue #1049): on the PS5's exFAT a large part file is
//! synced, closed and opened again before any data is written to it. These tests force it on the
//! host and prove it keeps every byte, fails cleanly, and never writes into a file it did not make.
#![cfg(unix)]

use ava1::gen::ENTRY_FILE;
use ava1::manifest::{Entry, Manifest};
use ava1::verify::GROUP;
use ava1_ctest::*;

fn tmp(tag: &str) -> TempDir {
    TempDir::new(format!("ava1-reopen-{tag}-{}", std::process::id()))
}

fn file(path: &str, size: u64) -> Entry {
    Entry {
        kind: ENTRY_FILE,
        mode: 0o640,
        size,
        mtime: 1_600_000_000,
        path: path.into(),
        root: None,
    }
}

fn data(n: usize, seed: u8) -> Vec<u8> {
    (0..n)
        .map(|i| (i as u8).wrapping_mul(29).wrapping_add(seed))
        .collect()
}

fn send_large(job: &CApplyJob, id: u32, d: &[u8]) {
    let g = GROUP as usize;
    for o in (0..d.len()).step_by(g).rev() {
        job.chunk(id, o as u64, &d[o..(o + g).min(d.len())]);
    }
    job.root(id, *blake3::hash(d).as_bytes());
}

#[test]
fn a_large_file_reopened_after_its_preallocation_arrives_whole() {
    let t = tmp("whole");
    std::fs::create_dir_all(t.join("dest")).unwrap();
    let g = GROUP as usize;
    let big = data(5 * g + 123, 3);
    let small = data(2 * g, 7);
    let m = Manifest {
        entries: vec![
            file("big.bin", big.len() as u64),
            file("small.bin", small.len() as u64),
        ],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &t.join("dest"), 0, &m, 0);
    job.prealloc_reopen(3 * g as u64); // big.bin is over it, small.bin is not
    job.trace(true);
    send_large(&job, 0, &big);
    send_large(&job, 1, &small);
    assert_eq!(job.wait(15_000), 0, "{}", job.events());
    assert_eq!(std::fs::read(t.join("dest/big.bin")).unwrap(), big);
    assert_eq!(std::fs::read(t.join("dest/small.bin")).unwrap(), small);
    assert_eq!(job.prealloc_reopens(), 1, "{}", job.events());
    let ev = job.events();
    assert!(
        ev.lines().any(|l| l == "hook 15 0"),
        "no reopen of big.bin: {ev}"
    );
    assert!(
        !ev.lines().any(|l| l == "hook 15 1"),
        "small.bin was reopened: {ev}"
    );
}

#[test]
fn without_the_switch_no_file_is_reopened() {
    let t = tmp("off");
    std::fs::create_dir_all(t.join("dest")).unwrap();
    let d = data(4 * GROUP as usize, 1);
    let m = Manifest {
        entries: vec![file("a.bin", d.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &t.join("dest"), 0, &m, 0);
    send_large(&job, 0, &d);
    assert_eq!(job.wait(15_000), 0, "{}", job.events());
    assert_eq!(std::fs::read(t.join("dest/a.bin")).unwrap(), d);
    assert_eq!(job.prealloc_reopens(), 0);
}

#[test]
fn a_failed_reopen_fails_the_job_and_does_not_hang() {
    let t = tmp("fault");
    std::fs::create_dir_all(t.join("dest")).unwrap();
    let g = GROUP as usize;
    let d = data(3 * g, 5);
    let m = Manifest {
        entries: vec![file("x.bin", d.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &t.join("dest"), 0, &m, 0);
    job.prealloc_reopen(1);
    job.fault_prealloc_reopen(0);
    for o in (0..d.len()).step_by(g) {
        job.chunk(0, o as u64, &d[o..o + g]); // several workers want the same file at once
    }
    let st = job.wait(15_000);
    assert_ne!(st, 0, "{}", job.events());
    assert_ne!(st, -1, "the job hung: {}", job.events());
    assert!(!t.join("dest/x.bin").exists());
}

#[test]
fn a_part_file_replaced_while_closed_is_never_written_into() {
    let t = tmp("swap");
    std::fs::create_dir_all(t.join("dest")).unwrap();
    let g = GROUP as usize;
    let d = data(3 * g, 9);
    let m = Manifest {
        entries: vec![file("y.bin", d.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &t.join("dest"), 0, &m, 0);
    job.prealloc_reopen(1);
    job.swap_on_prealloc_reopen(0);
    send_large(&job, 0, &d);
    let st = job.wait(15_000);
    assert_ne!(
        st,
        0,
        "wrote into a file that replaced the part file: {}",
        job.events()
    );
    assert_ne!(st, -1, "the job hung: {}", job.events());
    assert_eq!(job.prealloc_reopens(), 0);
    assert!(!t.join("dest/y.bin").exists());
}
