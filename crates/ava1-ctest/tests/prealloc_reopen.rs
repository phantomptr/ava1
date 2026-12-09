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

/// Files of at least `size` bytes anywhere under `dir` (a part file left at its full size).
fn big_files(dir: &std::path::Path, size: u64) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    for e in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        let p = e.path();
        let Ok(md) = std::fs::symlink_metadata(&p) else {
            continue;
        };
        if md.is_dir() {
            out.extend(big_files(&p, size));
        } else if md.len() >= size {
            out.push(p);
        }
    }
    out
}

// ps5upload #1178: an open that keeps failing after the close must not kill the job.
#[test]
fn a_reopen_that_cannot_open_the_file_makes_it_again_and_the_job_completes() {
    let t = tmp("fault");
    std::fs::create_dir_all(t.join("dest")).unwrap();
    let g = GROUP as usize;
    let d = data(3 * g, 5);
    let m = Manifest {
        entries: vec![file("x.bin", d.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &t.join("dest"), 0, &m, 0);
    job.prealloc_reopen(1);
    job.fault_prealloc_reopen(0); // every try
    job.trace(true);
    for o in (0..d.len()).step_by(g) {
        job.chunk(0, o as u64, &d[o..o + g]); // several workers want the same file at once
    }
    job.root(0, *blake3::hash(&d).as_bytes());
    assert_eq!(job.wait(15_000), 0, "{}", job.events());
    assert_eq!(std::fs::read(t.join("dest/x.bin")).unwrap(), d);
    assert_eq!(job.prealloc_reopens(), 0);
    let ev = job.events();
    assert_eq!(
        ev.lines().filter(|l| *l == "hook 15 0").count(),
        3,
        "not tried three times: {ev}"
    );
    assert!(ev.lines().any(|l| l == "hook 16 0"), "not made again: {ev}");
}

#[test]
fn a_reopen_that_fails_once_is_tried_again() {
    let t = tmp("retry");
    std::fs::create_dir_all(t.join("dest")).unwrap();
    let d = data(3 * GROUP as usize, 6);
    let m = Manifest {
        entries: vec![file("r.bin", d.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &t.join("dest"), 0, &m, 0);
    job.prealloc_reopen(1);
    job.fault_prealloc_reopen(0);
    job.fault_prealloc_reopen_times(1);
    job.trace(true);
    send_large(&job, 0, &d);
    assert_eq!(job.wait(15_000), 0, "{}", job.events());
    assert_eq!(std::fs::read(t.join("dest/r.bin")).unwrap(), d);
    assert_eq!(job.prealloc_reopens(), 1, "{}", job.events());
    assert!(!job.events().lines().any(|l| l == "hook 16 0"));
}

#[test]
fn a_reopen_and_remake_that_both_fail_end_the_job_without_a_full_size_part_file() {
    let t = tmp("remake");
    std::fs::create_dir_all(t.join("dest")).unwrap();
    let g = GROUP as usize;
    let d = data(3 * g, 4);
    let m = Manifest {
        entries: vec![file("z.bin", d.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &t.join("dest"), 0, &m, 0);
    job.prealloc_reopen(1);
    job.fault_prealloc_reopen(0);
    job.fault_prealloc_remake(0);
    for o in (0..d.len()).step_by(g) {
        job.chunk(0, o as u64, &d[o..o + g]);
    }
    let st = job.wait(15_000);
    assert_ne!(st, 0, "{}", job.events());
    assert_ne!(st, -1, "the job hung: {}", job.events());
    assert!(!t.join("dest/z.bin").exists());
    let left = big_files(&t, d.len() as u64);
    assert!(left.is_empty(), "left behind: {left:?}");
}

// ps5upload #1178: exFAT may report other times for the same file once it was closed.
#[test]
fn a_reopened_file_with_other_times_is_accepted() {
    let t = tmp("touch");
    std::fs::create_dir_all(t.join("dest")).unwrap();
    let d = data(3 * GROUP as usize, 8);
    let m = Manifest {
        entries: vec![file("t.bin", d.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &t.join("dest"), 0, &m, 0);
    job.prealloc_reopen(1);
    job.touch_on_prealloc_reopen(0);
    send_large(&job, 0, &d);
    assert_eq!(job.wait(15_000), 0, "{}", job.events());
    assert_eq!(std::fs::read(t.join("dest/t.bin")).unwrap(), d);
    assert_eq!(job.prealloc_reopens(), 1, "{}", job.events());
}

#[test]
fn the_off_switch_wins_over_everything() {
    let t = tmp("switch");
    std::fs::create_dir_all(t.join("dest")).unwrap();
    let d = data(3 * GROUP as usize, 2);
    let m = Manifest {
        entries: vec![file("s.bin", d.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &t.join("dest"), 0, &m, 0);
    job.prealloc_reopen(1);
    job.prealloc_reopen_switch(false);
    job.fault_prealloc_reopen(0); // would show if it ran
    job.trace(true);
    send_large(&job, 0, &d);
    assert_eq!(job.wait(15_000), 0, "{}", job.events());
    assert_eq!(std::fs::read(t.join("dest/s.bin")).unwrap(), d);
    assert_eq!(job.prealloc_reopens(), 0);
    assert!(!job.events().lines().any(|l| l == "hook 15 0"));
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
    // The file that took the part file's name is not ours: it is never removed.
    let left = big_files(&t, d.len() as u64);
    assert_eq!(left.len(), 1, "the other file must stay: {left:?}");
}
