#![cfg(unix)]
//! JF_READBACK (SPEC.md §13.5): the receiver reads each large file back from its drive and checks it
//! against the CVs of what it received, before the commit. Without it, bytes that changed on the drive
//! after they were received (a misplaced or short write, a filesystem fault, another process) commit
//! unnoticed, because every other check hashes the bytes as they arrived.
//!
//! The read-back runs while a file arrives, on each stretch once a sync batch has made it durable, and
//! the commit reads only what is left. So a byte that changes on the drive before its group is read back
//! is found (`ava1_test_rb_corrupt` flips it right before that read, live or at the commit), and one that
//! changes after its group was read back is not (see
//! `a_byte_changed_after_its_group_was_read_back_is_not_found`).
use ava1::gen::{self, ENTRY_FILE};
use ava1::manifest::{Entry, Manifest};
use ava1::verify::GROUP;
use ava1_ctest::*;

extern "C" {
    fn ava1_test_corrupt_at_commit(n: i32, at: u64);
    fn ava1_test_corrupt_left() -> i32;
    fn ava1_test_set_pwrite_max(n: usize);
    fn ava1_test_recv_set_flags(flags: u32);
    fn ava1_test_job_readback() -> i32;
    fn ava1_test_rb_corrupt(n: i32, at: u64);
    fn ava1_test_rb_corrupt_left() -> i32;
    fn ava1_test_rb_hold(on: i32);
    fn ava1_test_rb_stats(out: *mut u64);
    fn ava1_test_chunk_delay(ms: u32);
    fn ava1_test_apply_summary(out: *mut u8, cap: usize) -> usize;
    fn ava1_test_hold_batch_synced(on: i32);
    fn ava1_test_batch_synced_held() -> u32;
    fn ava1_test_apply_bytes_received() -> u64;
    fn ava1_test_apply_hold(on: i32);
    fn ava1_test_recv_cancel();
    fn ava1_test_status_readback_left() -> u64;
    fn ava1_test_rb_pace(bytes: u64, stuck_ms: u32, delay_ms: u32);
    fn ava1_test_rb_pace_stats(out: *mut u64);
    fn ava1_test_rb_live(min: u64, lag: u64);
    fn ava1_test_job_disk(words: *const std::ffi::c_char);
    fn ava1_test_rb_far() -> u64;
    fn ava1_test_rb_deferred() -> u64;
}

/// How the job that just began uses its drive (`ava1_tune.h`).
fn disk(words: &std::ffi::CStr) {
    unsafe { ava1_test_job_disk(words.as_ptr()) }
}

/// [0] paced now, [1] holds taken, [2] ms held, [3] holds let go with no read finishing, [4] the largest
/// lag seen, [5] credit freed and held back now, [6] Credit bytes sent so far.
fn pace_stats() -> [u64; 7] {
    let mut o = [0u64; 7];
    unsafe { ava1_test_rb_pace_stats(o.as_mut_ptr()) };
    o
}

const G: usize = GROUP as usize;

/// [0] bytes read back while the file arrived, [1] after its last byte, [2] files read back,
/// [3] mismatches, [4] live reads seen by the hook, [5] commit reads seen, [6] live reads held now,
/// [7] live reads done, [8] of those while chunks waited for a worker, [9] ranges batches handed to the
/// live read-back, [10] its threads, [11] reads that first asked the OS to drop their pages from the
/// cache, [12] of those it did, [13] reads with O_DIRECT.
fn rb_stats() -> [u64; 14] {
    let mut o = [0u64; 14];
    unsafe { ava1_test_rb_stats(o.as_mut_ptr()) };
    o
}

fn wait_until(what: &str, ms: u64, f: impl Fn() -> bool) {
    let t0 = std::time::Instant::now();
    while !f() {
        assert!(
            t0.elapsed().as_millis() < ms as u128,
            "waiting for {what}: {:?}",
            rb_stats()
        );
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
}

/// The bytes of groups `gs` of `d`.
fn bytes_of(d: &[u8], gs: &[usize]) -> u64 {
    gs.iter()
        .map(|g| ((g + 1) * G).min(d.len()) - g * G)
        .sum::<usize>() as u64
}

fn send_groups(job: &CApplyJob, id: u32, d: &[u8], gs: &[usize]) {
    for &g in gs {
        job.chunk(id, (g * G) as u64, &d[g * G..((g + 1) * G).min(d.len())]);
    }
}

fn summary() -> String {
    let mut b = vec![0u8; 1024];
    let n = unsafe { ava1_test_apply_summary(b.as_mut_ptr(), b.len()) };
    String::from_utf8_lossy(&b[..n]).into_owned()
}

fn tmp(tag: &str) -> TempDir {
    TempDir::new(format!("ava1-readback-{tag}-{}", std::process::id()))
}

fn file(path: &str, size: u64) -> Entry {
    Entry {
        kind: ENTRY_FILE,
        mode: 0o644,
        size,
        mtime: 1_600_000_000,
        path: path.into(),
        root: None,
    }
}

fn data(n: usize, seed: u8) -> Vec<u8> {
    (0..n)
        .map(|i| (i as u8).wrapping_mul(29).wrapping_add(seed) ^ (i >> 12) as u8)
        .collect()
}

fn send_large(job: &CApplyJob, id: u32, d: &[u8]) {
    let g = GROUP as usize;
    for o in (0..d.len()).step_by(g).rev() {
        job.chunk(id, o as u64, &d[o..(o + g).min(d.len())]);
    }
    job.root(id, *blake3::hash(d).as_bytes());
}

/// `send_large` for a file bigger than the job's buffer budget: a chunk the budget cannot take yet
/// is offered again once the workers have written some.
fn send_large_paced(job: &CApplyJob, id: u32, d: &[u8]) {
    let g = GROUP as usize;
    for o in (0..d.len()).step_by(g) {
        let t0 = std::time::Instant::now();
        while job.try_chunk(id, o as u64, &d[o..(o + g).min(d.len())]) != 0 {
            assert!(t0.elapsed().as_secs() < 30, "the budget never freed");
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }
    job.root(id, *blake3::hash(d).as_bytes());
}

fn wait_count(job: &CApplyJob, needle: &str, n: usize) {
    let t0 = std::time::Instant::now();
    while job.events().matches(needle).count() < n {
        assert!(
            t0.elapsed().as_secs() < 10,
            "waiting for {n} x {needle}: {}",
            job.events()
        );
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
}

/// Clears the test knobs whatever the test did.
struct Knobs;
impl Drop for Knobs {
    fn drop(&mut self) {
        unsafe {
            ava1_test_corrupt_at_commit(0, 0);
            ava1_test_rb_corrupt(0, 0);
            ava1_test_rb_hold(0);
            ava1_test_chunk_delay(0);
            ava1_test_set_pwrite_max(0);
            ava1_test_hold_batch_synced(0);
            ava1_test_apply_hold(0);
            ava1_test_rb_pace(0, 0, 0);
            ava1_test_rb_live(0, 0);
        }
    }
}

/// The gap the read-back closes: a byte that changes on the drive after it was received and
/// hashed is committed, and the job reports success.
#[test]
fn without_readback_a_byte_changed_on_the_drive_commits_unnoticed() {
    let _k = Knobs;
    let t = tmp("off");
    let root = t.join("dest");
    std::fs::create_dir_all(&root).unwrap();
    let d = data(3 * GROUP as usize + 99, 1);
    let m = Manifest {
        entries: vec![file("big.bin", d.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &root, 0, &m, 0);
    unsafe { ava1_test_corrupt_at_commit(1, GROUP + 7) };
    send_large(&job, 0, &d);
    assert_eq!(job.wait(10_000), 0, "{}", job.events());
    let got = std::fs::read(root.join("big.bin")).unwrap();
    assert_eq!(got.len(), d.len());
    assert_ne!(got, d, "the changed byte is in the committed file");
    assert_eq!(got[GROUP as usize + 7], d[GROUP as usize + 7] ^ 0x5a);
}

#[test]
fn readback_finds_a_byte_changed_on_the_drive_and_the_file_is_sent_again() {
    let _k = Knobs;
    let t = tmp("once");
    let root = t.join("dest");
    std::fs::create_dir_all(&root).unwrap();
    let d = data(5 * GROUP as usize + 3, 2);
    let m = Manifest {
        entries: vec![file("big.bin", d.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &root, gen::JF_READBACK, &m, 0);
    unsafe { ava1_test_rb_corrupt(1, 4 * GROUP + 1) };
    send_large(&job, 0, &d);
    // FileRetry{file 0, RETRY_VERIFY}: the sender's cue to send the whole file again
    job.wait_event("retry 0 1", 10_000);
    assert_eq!(unsafe { ava1_test_rb_corrupt_left() }, 0);
    assert!(!root.join("big.bin").exists(), "nothing was committed");
    send_large(&job, 0, &d);
    assert_eq!(job.wait(10_000), 0, "{}", job.events());
    assert_eq!(std::fs::read(root.join("big.bin")).unwrap(), d);
}

#[test]
fn a_file_that_never_reads_back_right_fails_the_job_with_err_verify() {
    let _k = Knobs;
    let t = tmp("always");
    let root = t.join("dest");
    std::fs::create_dir_all(&root).unwrap();
    let d = data(2 * GROUP as usize + 10, 3);
    let m = Manifest {
        entries: vec![file("big.bin", d.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &root, gen::JF_READBACK, &m, 0);
    unsafe { ava1_test_rb_corrupt(1000, 5) };
    // each mismatch asks for the file again (FileRetry), until AVA1_READBACK_TRIES (3) are spent
    send_large(&job, 0, &d);
    wait_count(&job, "retry 0 1", 1);
    send_large(&job, 0, &d);
    wait_count(&job, "retry 0 1", 2);
    send_large(&job, 0, &d);
    assert_eq!(job.wait(10_000), gen::ERR_VERIFY as i32, "{}", job.events());
    assert_eq!(
        job.events().matches("retry 0 1").count(),
        2,
        "{}",
        job.events()
    );
    assert!(!root.join("big.bin").exists());
}

/// Short writes: every pwrite takes at most 4097 bytes; the apply loops until all of a chunk is on
/// the drive, and the read-back agrees.
#[test]
fn short_writes_land_every_byte_and_read_back_right() {
    let _k = Knobs;
    let t = tmp("short");
    let root = t.join("dest");
    std::fs::create_dir_all(&root).unwrap();
    let d = data(6 * GROUP as usize + 12_345, 4);
    let small = data(300 * 1024, 5); // a large file of one group: hashed from the drive by the commit
    let m = Manifest {
        entries: vec![
            file("a.bin", d.len() as u64),
            file("b.bin", small.len() as u64),
        ],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &root, gen::JF_READBACK, &m, 0);
    unsafe { ava1_test_set_pwrite_max(4097) };
    send_large(&job, 0, &d);
    send_large(&job, 1, &small);
    assert_eq!(job.wait(15_000), 0, "{}", job.events());
    assert_eq!(std::fs::read(root.join("a.bin")).unwrap(), d);
    assert_eq!(std::fs::read(root.join("b.bin")).unwrap(), small);
}

/// JF_READBACK is a request for one attempt, not part of the job: a resume that turns it on or off
/// resumes the same job (its durable bytes kept), and the latest JobOpen decides.
#[test]
fn a_resume_may_turn_readback_on_or_off() {
    let _k = Knobs;
    let t = tmp("toggle");
    std::fs::create_dir_all(t.join("dest")).unwrap();
    let d = data(4 * GROUP as usize, 6);
    let m = Manifest {
        entries: vec![file("big", d.len() as u64)],
    };
    let r = CRecv::open(&t.join("jobs"), &t.join("dest"), 0, gen::POLICY_REPLACE, 0);
    assert_eq!(unsafe { ava1_test_job_readback() }, 0);
    r.manifest(&m);
    r.wait_event("map status=0", 5000);
    r.chunk(0, 0, &d[..2 * GROUP as usize]);
    r.wait_event("durable", 5000);
    unsafe { ava1_test_recv_set_flags(gen::JF_READBACK) };
    let r = r.restart(0); // the payload restarts; the next JobOpen asks for the read-back
    assert_eq!(unsafe { ava1_test_job_readback() }, 1);
    r.manifest(&m);
    let ev = r.wait_event("map status=0", 5000);
    assert!(ev.contains("partial=1"), "the durable half was kept: {ev}");
    unsafe { ava1_test_rb_corrupt(1, 3 * GROUP) };
    r.chunk(0, 2 * GROUP, &d[2 * GROUP as usize..]);
    r.root(0, *blake3::hash(&d).as_bytes());
    r.wait_event("retry 0 1", 10_000); // the read-back is on for the resumed job
    r.chunk(0, 0, &d[..2 * GROUP as usize]);
    r.chunk(0, 2 * GROUP, &d[2 * GROUP as usize..]);
    r.root(0, *blake3::hash(&d).as_bytes());
    assert_eq!(r.wait(10_000), 0, "{}", r.events());
    assert_eq!(std::fs::read(t.join("dest/big")).unwrap(), d);
    unsafe { ava1_test_recv_set_flags(0) };
}

/// A file big enough to be read back in stripes on several threads: a byte changed deep in the last
/// stripe is found, and the file is sent again. Ignored by default (hashing 1 GiB in a debug build is
/// slow): `cargo test --release -p ava1-ctest --test readback -- --ignored`.
#[test]
#[ignore = "hashes 1 GiB; run with --release -- --ignored"]
fn a_big_file_is_read_back_in_stripes_and_a_late_change_is_found() {
    let _k = Knobs;
    let t = tmp("stripes");
    let root = t.join("dest");
    std::fs::create_dir_all(&root).unwrap();
    let size = (1usize << 30) + 4097; // 4 stripes of 256 MiB groups, a short tail
    let d = data(size, 7);
    let m = Manifest {
        entries: vec![file("big.bin", size as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &root, gen::JF_READBACK, &m, 0);
    unsafe { ava1_test_rb_corrupt(1, size as u64 - 3) };
    send_large_paced(&job, 0, &d);
    job.wait_event("retry 0 1", 60_000);
    send_large_paced(&job, 0, &d);
    assert_eq!(job.wait(60_000), 0, "{}", job.events());
    assert!(std::fs::read(root.join("big.bin")).unwrap() == d);
}

/// Four lanes, each writing its own groups and every lane in its own order: the groups are read back
/// as batches make them durable, whatever their order, and the commit reads only what is left. Every
/// byte is read back exactly once.
#[test]
fn groups_are_read_back_while_the_file_arrives_in_any_order() {
    let _k = Knobs;
    let t = tmp("live");
    let root = t.join("dest");
    std::fs::create_dir_all(&root).unwrap();
    let d = data(24 * G + 4321, 8); // 25 groups, the last one short
    let m = Manifest {
        entries: vec![file("big.bin", d.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &root, gen::JF_READBACK, &m, 0);
    // lane k has the groups k, k + 4, ...; the lanes take turns, the odd ones going backwards
    let lanes: Vec<Vec<usize>> = (0..4)
        .map(|k| {
            let mut v: Vec<usize> = (k..25).step_by(4).collect();
            if k % 2 == 1 {
                v.reverse();
            }
            v
        })
        .collect();
    let mut order = Vec::new();
    for i in 0..7 {
        for lane in &lanes {
            if let Some(&g) = lane.get(i) {
                order.push(g);
            }
        }
    }
    assert_eq!(order.len(), 25);
    let mut sent = 0u64;
    for wave in [&order[..9], &order[9..18]] {
        send_groups(&job, 0, &d, wave);
        sent += bytes_of(&d, wave);
        // no root yet, so nothing commits: the live read-back alone reads what is durable
        wait_until("the live read-back", 10_000, || rb_stats()[0] == sent);
    }
    send_groups(&job, 0, &d, &order[18..]);
    job.root(0, *blake3::hash(&d).as_bytes());
    assert_eq!(job.wait(10_000), 0, "{}", job.events());
    assert_eq!(std::fs::read(root.join("big.bin")).unwrap(), d);
    let st = rb_stats();
    assert!(st[0] >= sent, "{st:?}");
    assert_eq!(st[0] + st[1], d.len() as u64, "every byte once: {st:?}");
    assert_eq!((st[2], st[3]), (1, 0), "{st:?}");
    let line = summary();
    assert!(line.contains("while they arrived"), "{line}");
}

/// The receive workers never idle: every chunk's write takes 20 ms, and chunks keep queueing behind them
/// for the whole transfer. The read-back has threads of its own, so it still reads most of the file while
/// it arrives (all but what the last batches make durable), one read in flight while chunks wait.
#[test]
fn most_of_a_file_is_read_back_while_every_worker_is_busy_with_chunks() {
    let _k = Knobs;
    let t = tmp("busy");
    let root = t.join("dest");
    std::fs::create_dir_all(&root).unwrap();
    let d = data(200 * G + 9, 16);
    let m = Manifest {
        entries: vec![file("big.bin", d.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &root, gen::JF_READBACK, &m, 0);
    unsafe { ava1_test_chunk_delay(20) };
    send_large_paced(&job, 0, &d); // offers each chunk as soon as there is credit for it
    assert_eq!(job.wait(30_000), 0, "{}", job.events());
    unsafe { ava1_test_chunk_delay(0) };
    assert_eq!(std::fs::read(root.join("big.bin")).unwrap(), d);
    let st = rb_stats();
    let size = d.len() as u64;
    assert_eq!(st[0] + st[1], size, "every byte once: {st:?}");
    assert!(
        st[8] > 0,
        "no read while chunks waited: the workers were never all busy: {st:?}"
    );
    assert!(
        st[0] * 2 >= size,
        "only {} of {size} bytes read back live: {st:?}",
        st[0]
    );
    assert!(st[9] > 0 && st[10] >= 1, "{st:?}");
    let line = summary();
    assert!(line.contains("with chunks waiting"), "{line}");
}

/// Every read-back read, live or at the commit, first asks the OS to drop its range from the page cache
/// (a read answered from memory proves nothing about the drive). That the next read then misses the cache
/// cannot be checked portably; that the call is made for every read can. Linux has the call and must
/// answer it; macOS has none (the job's "read-back may read cached pages" line says so).
#[test]
fn every_read_back_read_first_drops_its_range_from_the_cache() {
    let _k = Knobs;
    let t = tmp("evict");
    let root = t.join("dest");
    std::fs::create_dir_all(&root).unwrap();
    let d = data(20 * G + 333, 17);
    let m = Manifest {
        entries: vec![file("big.bin", d.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &root, gen::JF_READBACK, &m, 0);
    send_groups(&job, 0, &d, &(0..12).collect::<Vec<_>>());
    wait_until("the live read-back", 10_000, || rb_stats()[0] == 12 * GROUP);
    send_groups(&job, 0, &d, &(12..21).collect::<Vec<_>>());
    job.root(0, *blake3::hash(&d).as_bytes());
    assert_eq!(job.wait(10_000), 0, "{}", job.events());
    let st = rb_stats();
    let reads = st[4] + st[5];
    assert!(st[4] >= 2 && reads >= 3, "{st:?}");
    assert_eq!(st[11], reads, "one drop per read: {st:?}");
    if cfg!(target_os = "linux") {
        assert_eq!(st[12], st[11], "posix_fadvise answered every drop: {st:?}");
    }
    if cfg!(target_os = "macos") {
        assert_eq!((st[12], st[13]), (0, 0), "{st:?}");
    }
    assert!(st[13] <= reads, "{st:?}");
    let line = summary();
    assert!(
        line.contains("reads with the cache dropped first"),
        "{line}"
    );
    assert_eq!(std::fs::read(root.join("big.bin")).unwrap(), d);
}

/// A byte that changes on the drive after its batch made it durable and before the live read-back reads
/// its group is found then. The sender is not told while it still sends the file (an old sender does not
/// expect it); the commit acts on it as on its own read-back: the file is sent again.
#[test]
fn a_byte_changed_before_its_group_is_read_back_is_found_while_the_file_arrives() {
    let _k = Knobs;
    let t = tmp("live-bad");
    let root = t.join("dest");
    std::fs::create_dir_all(&root).unwrap();
    let d = data(12 * G + 77, 9);
    let m = Manifest {
        entries: vec![file("big.bin", d.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &root, gen::JF_READBACK, &m, 0);
    unsafe { ava1_test_rb_corrupt(1, 5 * GROUP + 9) };
    let first: Vec<usize> = (0..8).rev().collect();
    send_groups(&job, 0, &d, &first);
    wait_until("the changed byte read back", 10_000, || unsafe {
        ava1_test_rb_corrupt_left() == 0
    });
    std::thread::sleep(std::time::Duration::from_millis(300));
    assert!(!job.events().contains("retry"), "{}", job.events());
    assert!(rb_stats()[4] >= 1);
    send_groups(&job, 0, &d, &(8..13).collect::<Vec<_>>());
    job.root(0, *blake3::hash(&d).as_bytes());
    job.wait_event("retry 0 1", 10_000);
    assert_eq!(rb_stats()[3], 1);
    assert!(!root.join("big.bin").exists(), "nothing was committed");
    send_large(&job, 0, &d);
    assert_eq!(job.wait(10_000), 0, "{}", job.events());
    assert_eq!(std::fs::read(root.join("big.bin")).unwrap(), d);
}

/// The documented gap: the read-back proves what the drive held once each group was durable. A byte
/// that changes after its group was read back, while the rest of the file still arrives, is not read
/// again, and the file commits with it.
#[test]
fn a_byte_changed_after_its_group_was_read_back_is_not_found() {
    let _k = Knobs;
    let t = tmp("live-late");
    let root = t.join("dest");
    std::fs::create_dir_all(&root).unwrap();
    let d = data(10 * G, 10);
    let m = Manifest {
        entries: vec![file("big.bin", d.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &root, gen::JF_READBACK, &m, 0);
    send_groups(&job, 0, &d, &(0..6).collect::<Vec<_>>());
    wait_until("the live read-back", 10_000, || rb_stats()[0] == 6 * GROUP);
    unsafe { ava1_test_corrupt_at_commit(1, 2 * GROUP + 3) }; // flipped as the commit begins
    send_groups(&job, 0, &d, &(6..10).collect::<Vec<_>>());
    job.root(0, *blake3::hash(&d).as_bytes());
    assert_eq!(job.wait(10_000), 0, "{}", job.events());
    assert_eq!(unsafe { ava1_test_corrupt_left() }, 0);
    let got = std::fs::read(root.join("big.bin")).unwrap();
    assert_eq!(got[2 * G + 3], d[2 * G + 3] ^ 0x5a);
    let st = rb_stats();
    assert_eq!(st[0] + st[1], d.len() as u64, "{st:?}");
}

/// A late duplicate over groups already read back: they are durable again only once its batch is done,
/// and are read back again then (the commit trusts nothing read before the last write).
#[test]
fn a_group_written_again_is_read_back_again() {
    let _k = Knobs;
    let t = tmp("live-dup");
    let root = t.join("dest");
    std::fs::create_dir_all(&root).unwrap();
    let d = data(10 * G + 5, 11);
    let m = Manifest {
        entries: vec![file("big.bin", d.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &root, gen::JF_READBACK, &m, 0);
    send_groups(&job, 0, &d, &(0..6).collect::<Vec<_>>());
    wait_until("the live read-back", 10_000, || rb_stats()[0] == 6 * GROUP);
    send_groups(&job, 0, &d, &[2]);
    wait_until("the group read back again", 10_000, || {
        rb_stats()[0] == 7 * GROUP
    });
    send_groups(&job, 0, &d, &(6..11).collect::<Vec<_>>());
    job.root(0, *blake3::hash(&d).as_bytes());
    assert_eq!(job.wait(10_000), 0, "{}", job.events());
    assert_eq!(std::fs::read(root.join("big.bin")).unwrap(), d);
    let st = rb_stats();
    assert_eq!(st[0] + st[1], d.len() as u64 + GROUP, "{st:?}");
}

/// A duplicate written while the batch that first makes its group durable is still running: the batch
/// ends, the group is read back (the duplicate's bytes, not yet synced), and only the next batch makes
/// the duplicate durable. The group is read back again after that batch, here by the commit, which
/// finds the byte that changed on the drive in between.
#[test]
fn a_group_written_again_during_its_first_batch_is_read_back_again() {
    let _k = Knobs;
    let t = tmp("live-dup-batch");
    let root = t.join("dest");
    std::fs::create_dir_all(&root).unwrap();
    let d = data(8 * G + 5, 21);
    let m = Manifest {
        entries: vec![file("big.bin", d.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &root, gen::JF_READBACK, &m, 0);
    unsafe { ava1_test_hold_batch_synced(1) };
    send_groups(&job, 0, &d, &(0..4).collect::<Vec<_>>());
    wait_until("the first batch synced", 10_000, || unsafe {
        ava1_test_batch_synced_held() == 1 && ava1_test_apply_bytes_received() == 4 * GROUP
    });
    send_groups(&job, 0, &d, &[1]); // the duplicate: written and recorded while that batch waits
    wait_until("the duplicate written", 10_000, || unsafe {
        ava1_test_apply_bytes_received() == 5 * GROUP
    });
    unsafe {
        ava1_test_apply_hold(1); // no second batch yet
        ava1_test_hold_batch_synced(0);
    }
    wait_until("the live read-back", 10_000, || rb_stats()[0] == 4 * GROUP);
    unsafe { ava1_test_corrupt_at_commit(1, GROUP + 7) }; // flipped as the commit's read-back begins
    send_groups(&job, 0, &d, &(4..9).collect::<Vec<_>>());
    job.root(0, *blake3::hash(&d).as_bytes());
    unsafe { ava1_test_apply_hold(0) };
    job.wait_event("retry 0 1", 10_000);
    assert_eq!(rb_stats()[3], 1);
    assert!(!root.join("big.bin").exists(), "nothing was committed");
    send_large(&job, 0, &d);
    assert_eq!(job.wait(10_000), 0, "{}", job.events());
    assert_eq!(std::fs::read(root.join("big.bin")).unwrap(), d);
}

/// A group found wrong while the file arrives and then written again (a duplicate the sender had in
/// flight) is judged by its new bytes: read back again, right this time, and the file commits.
#[test]
fn a_group_found_wrong_and_written_again_is_judged_by_its_new_bytes() {
    let _k = Knobs;
    let t = tmp("live-fixed");
    let root = t.join("dest");
    std::fs::create_dir_all(&root).unwrap();
    let d = data(9 * G, 15);
    let m = Manifest {
        entries: vec![file("big.bin", d.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &root, gen::JF_READBACK, &m, 0);
    unsafe { ava1_test_rb_corrupt(1, 3 * GROUP + 2) };
    send_groups(&job, 0, &d, &(0..5).collect::<Vec<_>>());
    wait_until("the changed byte read back", 10_000, || unsafe {
        ava1_test_rb_corrupt_left() == 0
    });
    let before = rb_stats()[0];
    send_groups(&job, 0, &d, &[3]);
    wait_until("the group read back again", 10_000, || {
        rb_stats()[0] >= before + GROUP
    });
    send_groups(&job, 0, &d, &(5..9).collect::<Vec<_>>());
    job.root(0, *blake3::hash(&d).as_bytes());
    assert_eq!(job.wait(10_000), 0, "{}", job.events());
    assert!(!job.events().contains("retry"), "{}", job.events());
    assert_eq!(rb_stats()[3], 0);
    assert_eq!(std::fs::read(root.join("big.bin")).unwrap(), d);
}

/// Three mismatches, each found by the live read-back while the file arrives: the job fails with
/// ERR_VERIFY after the third, as when the commit finds them.
#[test]
fn mismatches_found_while_the_file_arrives_fail_the_job_after_three() {
    let _k = Knobs;
    let t = tmp("live-always");
    let root = t.join("dest");
    std::fs::create_dir_all(&root).unwrap();
    let d = data(10 * G, 12);
    let m = Manifest {
        entries: vec![file("big.bin", d.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &root, gen::JF_READBACK, &m, 0);
    unsafe { ava1_test_rb_corrupt(1000, 3) };
    for round in 1..=3 {
        send_groups(&job, 0, &d, &(0..5).collect::<Vec<_>>());
        wait_until("the live read-back", 10_000, || unsafe {
            ava1_test_rb_corrupt_left() == 1000 - round
        });
        send_groups(&job, 0, &d, &(5..10).collect::<Vec<_>>());
        job.root(0, *blake3::hash(&d).as_bytes());
        if round < 3 {
            wait_count(&job, "retry 0 1", round as usize);
        }
    }
    assert_eq!(job.wait(10_000), gen::ERR_VERIFY as i32, "{}", job.events());
    assert_eq!(job.events().matches("retry 0 1").count(), 2);
    assert_eq!(rb_stats()[3], 3);
    assert!(!root.join("big.bin").exists());
}

/// A stop while a live read-back is reading does not wait for it to finish, and the resumed job reads
/// back what this process has not (the groups made durable before the restart included).
#[test]
fn a_stop_during_a_live_read_back_is_prompt_and_the_resume_reads_back_the_rest() {
    let _k = Knobs;
    let t = tmp("live-stop");
    std::fs::create_dir_all(t.join("dest")).unwrap();
    let d = data(12 * G + 5, 13);
    let m = Manifest {
        entries: vec![file("big", d.len() as u64)],
    };
    let r = CRecv::open(
        &t.join("jobs"),
        &t.join("dest"),
        gen::JF_READBACK,
        gen::POLICY_REPLACE,
        0,
    );
    r.manifest(&m);
    r.wait_event("map status=0", 5000);
    unsafe { ava1_test_rb_hold(1) };
    send_groups(&r, 0, &d, &(0..6).collect::<Vec<_>>());
    wait_until("a live read-back held", 10_000, || rb_stats()[6] >= 1);
    let t0 = std::time::Instant::now();
    let r = r.restart(0); // the payload stops mid read-back and comes back
    assert!(
        t0.elapsed().as_secs() < 5,
        "the stop took {:?}",
        t0.elapsed()
    );
    unsafe { ava1_test_rb_hold(0) };
    assert_eq!(unsafe { ava1_test_job_readback() }, 1);
    r.manifest(&m);
    let ev = r.wait_event("map status=0", 5000);
    assert!(
        ev.contains("partial=1"),
        "the durable groups were kept: {ev}"
    );
    send_groups(&r, 0, &d, &(6..13).collect::<Vec<_>>());
    r.root(0, *blake3::hash(&d).as_bytes());
    assert_eq!(r.wait(10_000), 0, "{}", r.events());
    assert_eq!(std::fs::read(t.join("dest/big")).unwrap(), d);
    let st = rb_stats();
    assert_eq!(st[0] + st[1], d.len() as u64, "{st:?}");
    assert_eq!(st[3], 0);
}

/// Writes groups `0..half` of `d` with the read-back on, waits until they are durable (read back live),
/// and restarts the payload: the resumed job holds them durable from its journal, read back by nobody
/// in this process.
fn interrupted_half_way(t: &TempDir, d: &[u8], m: &Manifest, half: usize) -> CRecv {
    let r = CRecv::open(
        &t.join("jobs"),
        &t.join("dest"),
        gen::JF_READBACK,
        gen::POLICY_REPLACE,
        0,
    );
    r.manifest(m);
    r.wait_event("map status=0", 5000);
    send_groups(&r, 0, d, &(0..half).collect::<Vec<_>>());
    wait_until("the first half read back", 10_000, || {
        rb_stats()[0] == (half * G) as u64
    });
    let r = r.restart(0);
    assert_eq!(unsafe { ava1_test_job_readback() }, 1);
    r.manifest(m);
    let ev = r.wait_event("map status=0", 5000);
    assert!(ev.contains("partial=1"), "the durable half was kept: {ev}");
    r
}

/// A file interrupted half way and resumed: what it held durable before is read back while the rest
/// arrives, not after its last byte. Before 1.0.11 the commit read all of it once the last byte was in
/// (on a console, minutes of "finalizing" for a large file).
#[test]
fn a_resumed_file_is_read_back_while_the_rest_arrives() {
    let _k = Knobs;
    let t = tmp("resumed");
    std::fs::create_dir_all(t.join("dest")).unwrap();
    let d = data(40 * G + 123, 18);
    let m = Manifest {
        entries: vec![file("big", d.len() as u64)],
    };
    let r = interrupted_half_way(&t, &d, &m, 20);
    send_groups(&r, 0, &d, &(20..30).collect::<Vec<_>>());
    // no root yet, so nothing commits: the live read-back alone reads the first half and the new groups
    wait_until("the resumed half read back live", 10_000, || {
        rb_stats()[0] == (30 * G) as u64
    });
    send_groups(&r, 0, &d, &(30..41).collect::<Vec<_>>());
    r.root(0, *blake3::hash(&d).as_bytes());
    assert_eq!(r.wait(10_000), 0, "{}", r.events());
    assert_eq!(std::fs::read(t.join("dest/big")).unwrap(), d);
    let st = rb_stats();
    assert_eq!(st[0] + st[1], d.len() as u64, "every byte once: {st:?}");
    assert!(
        st[1] <= (11 * G) as u64,
        "{} bytes read back after the last byte; the resumed part is {}: {st:?}",
        st[1],
        20 * G
    );
    assert_eq!(st[3], 0, "{st:?}");
}

/// A byte of the part written before the interruption that changed on the drive is found by the live
/// read-back of the resumed job, before the last byte arrives, and the file is sent again as for any
/// group found wrong while the file arrives.
#[test]
fn a_byte_changed_before_the_interruption_is_found_while_the_resumed_file_arrives() {
    let _k = Knobs;
    let t = tmp("resumed-bad");
    std::fs::create_dir_all(t.join("dest")).unwrap();
    let d = data(12 * G + 41, 19);
    let m = Manifest {
        entries: vec![file("big", d.len() as u64)],
    };
    let r = interrupted_half_way(&t, &d, &m, 6);
    unsafe { ava1_test_rb_corrupt(1, 2 * GROUP + 9) };
    send_groups(&r, 0, &d, &(6..9).collect::<Vec<_>>());
    wait_until("the changed byte read back live", 10_000, || unsafe {
        ava1_test_rb_corrupt_left() == 0
    });
    assert!(!r.events().contains("retry"), "{}", r.events());
    send_groups(&r, 0, &d, &(9..13).collect::<Vec<_>>());
    r.root(0, *blake3::hash(&d).as_bytes());
    r.wait_event("retry 0 1", 10_000);
    assert_eq!(rb_stats()[3], 1);
    assert!(!t.join("dest/big").exists(), "nothing was committed");
    send_large(&r, 0, &d);
    assert_eq!(r.wait(10_000), 0, "{}", r.events());
    assert_eq!(std::fs::read(t.join("dest/big")).unwrap(), d);
}

/// Ending a job (a cancel) while a live read-back is reading does not wait for it either.
#[test]
fn ending_a_job_during_a_live_read_back_is_prompt() {
    let _k = Knobs;
    let t = tmp("live-end");
    let root = t.join("dest");
    std::fs::create_dir_all(&root).unwrap();
    let d = data(8 * G, 14);
    let m = Manifest {
        entries: vec![file("big.bin", d.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &root, gen::JF_READBACK, &m, 0);
    unsafe { ava1_test_rb_hold(1) };
    send_groups(&job, 0, &d, &(0..4).collect::<Vec<_>>());
    wait_until("a live read-back held", 10_000, || rb_stats()[6] >= 1);
    let t0 = std::time::Instant::now();
    let _ = job.end();
    assert!(
        t0.elapsed().as_secs() < 5,
        "the end took {:?}",
        t0.elapsed()
    );
    assert_eq!(rb_stats()[6], 0, "the held read-back let go");
    assert!(!root.join("big.bin").exists());
}

/// The part file of `dest`'s one large file (a merge: `<name>.ava-part` beside the final name).
fn part_file(dest: &std::path::Path) -> std::path::PathBuf {
    std::fs::read_dir(dest)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.to_string_lossy().ends_with(".ava-part"))
        .expect("a part file")
}

/// A file stopped half way and resumed in the same process (the job cancelled, then taken up again
/// from its journal): what the first run read back is not read again, live or after the last byte.
/// Before 1.0.12 the second run read back all the first run's bytes again (#873: on a console, up to a
/// quarter of an hour after the last byte for a large game). The Status reports what is left to read.
#[test]
fn a_file_resumed_in_the_same_process_is_not_read_back_again() {
    let _k = Knobs;
    let t = tmp("kept");
    std::fs::create_dir_all(t.join("dest")).unwrap();
    let d = data(40 * G + 123, 21);
    let m = Manifest {
        entries: vec![file("big", d.len() as u64)],
    };
    let r = CRecv::open(
        &t.join("jobs"),
        &t.join("dest"),
        gen::JF_READBACK,
        gen::POLICY_REPLACE,
        0,
    );
    r.manifest(&m);
    r.wait_event("map status=0", 5000);
    send_groups(&r, 0, &d, &(0..20).collect::<Vec<_>>());
    wait_until("the first half read back", 10_000, || {
        rb_stats()[0] == (20 * G) as u64
    });
    assert_eq!(
        unsafe { ava1_test_status_readback_left() },
        (d.len() - 20 * G) as u64,
        "the Status says what is left to read back"
    );
    unsafe { ava1_test_recv_cancel() };
    assert_eq!(r.reopen(true), 0);
    r.manifest(&m);
    wait_count(&r, "map status=0", 2);
    assert!(r.events().contains("partial=1"), "{}", r.events());
    assert_eq!(
        unsafe { ava1_test_status_readback_left() },
        (d.len() - 20 * G) as u64,
        "the first run's read-back still counts"
    );
    send_groups(&r, 0, &d, &(20..30).collect::<Vec<_>>());
    wait_until("the new groups read back live", 10_000, || {
        rb_stats()[0] == (10 * G) as u64
    });
    assert_eq!(
        unsafe { ava1_test_status_readback_left() },
        (d.len() - 30 * G) as u64
    );
    send_groups(&r, 0, &d, &(30..41).collect::<Vec<_>>());
    r.root(0, *blake3::hash(&d).as_bytes());
    assert_eq!(r.wait(10_000), 0, "{}", r.events());
    assert_eq!(std::fs::read(t.join("dest/big")).unwrap(), d);
    let st = rb_stats();
    assert_eq!(
        st[0] + st[1],
        (d.len() - 20 * G) as u64,
        "only what the first run did not read back: {st:?}"
    );
    assert_eq!(st[3], 0, "{st:?}");
}

/// The same, but the part file was written between the two runs (by anything but the job): nothing
/// the first run read back counts, the whole file is read back again, and the changed byte is found
/// and the file sent again.
#[test]
fn a_file_written_between_two_runs_is_read_back_whole() {
    let _k = Knobs;
    let t = tmp("kept-touched");
    std::fs::create_dir_all(t.join("dest")).unwrap();
    let d = data(12 * G + 41, 22);
    let m = Manifest {
        entries: vec![file("big", d.len() as u64)],
    };
    let r = CRecv::open(
        &t.join("jobs"),
        &t.join("dest"),
        gen::JF_READBACK,
        gen::POLICY_REPLACE,
        0,
    );
    r.manifest(&m);
    r.wait_event("map status=0", 5000);
    // two batches: the resume re-hashes the last one (§13.4), so the byte changed below is in the first
    send_groups(&r, 0, &d, &(0..3).collect::<Vec<_>>());
    wait_until("the first groups read back", 10_000, || {
        rb_stats()[0] == (3 * G) as u64
    });
    send_groups(&r, 0, &d, &(3..6).collect::<Vec<_>>());
    wait_until("the first half read back", 10_000, || {
        rb_stats()[0] == (6 * G) as u64
    });
    unsafe { ava1_test_recv_cancel() };
    assert_eq!(r.reopen(true), 0);
    {
        use std::os::unix::fs::FileExt;
        std::thread::sleep(std::time::Duration::from_millis(20)); // a later modify time
        let f = std::fs::OpenOptions::new()
            .write(true)
            .open(part_file(&t.join("dest")))
            .unwrap();
        let at = G + 9;
        f.write_all_at(&[!d[at]], at as u64).unwrap();
    }
    r.manifest(&m);
    wait_count(&r, "map status=0", 2);
    assert_eq!(
        unsafe { ava1_test_status_readback_left() },
        d.len() as u64,
        "nothing of the first run counts"
    );
    send_groups(&r, 0, &d, &(6..13).collect::<Vec<_>>());
    r.root(0, *blake3::hash(&d).as_bytes());
    r.wait_event("retry 0 1", 10_000);
    assert_eq!(rb_stats()[3], 1, "the changed byte was found");
    assert!(!t.join("dest/big").exists(), "nothing was committed");
    send_large(&r, 0, &d);
    assert_eq!(r.wait(10_000), 0, "{}", r.events());
    assert_eq!(std::fs::read(t.join("dest/big")).unwrap(), d);
}

/// A job without the read-back says nothing about it in its Status (an older sender sees the frame it
/// always did).
#[test]
fn a_job_without_the_read_back_reports_no_readback_left() {
    let _k = Knobs;
    let t = tmp("no-rb-status");
    std::fs::create_dir_all(t.join("dest")).unwrap();
    let d = data(4 * G + 5, 23);
    let m = Manifest {
        entries: vec![file("big", d.len() as u64)],
    };
    let r = CRecv::open(&t.join("jobs"), &t.join("dest"), 0, gen::POLICY_REPLACE, 0);
    r.manifest(&m);
    r.wait_event("map status=0", 5000);
    assert_eq!(unsafe { ava1_test_status_readback_left() }, u64::MAX);
    send_large(&r, 0, &d);
    assert_eq!(r.wait(10_000), 0, "{}", r.events());
}

mod common;

/// End to end, Rust sender to C receiver, with the read-back on: a file past 4 GiB whose bytes at
/// 2^31 and 2^32 (where an offset cut to 32 bits would wrap) are marked, a payload restart half way
/// (the resume keeps the durable groups), and several lanes writing at their own offsets. The
/// result is compared byte for byte with the source. It writes 4 GiB, so it is ignored by default:
/// `cargo test --release -p ava1-ctest --test readback -- --ignored`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "writes 4 GiB; run with --release -- --ignored"]
async fn a_file_past_4_gib_resumes_after_a_restart_and_reads_back_whole() {
    use std::io::Read;
    use std::os::unix::fs::FileExt;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;
    use std::time::Duration;

    use ava1::send::Progress;
    use common::*;

    const MIB: u64 = 1 << 20;
    let d = dir("e2e-4g");
    let src = d.join("big.bin");
    let size = (4u64 << 30) + 3 * MIB + 17;
    {
        let f = std::fs::File::create(&src).unwrap();
        f.set_len(size).unwrap(); // sparse: reading it costs no disk
        let marks = [
            0u64,
            MIB - 3,
            (1 << 31) - 5,
            1 << 31,
            (1 << 32) - 3,
            (1 << 32) + MIB + 11,
            size - 8,
        ];
        for (k, at) in marks.into_iter().enumerate() {
            f.write_all_at(format!("mark{k:04}").as_bytes(), at)
                .unwrap();
        }
        // and a stretch of varied bytes across the 4 GiB line
        let v: Vec<u8> = (0..3 * MIB as usize).map(|i| (i * 7 + 1) as u8).collect();
        f.write_all_at(&v, (1 << 32) - MIB).unwrap();
    }
    let peers = d.join("peers");
    let (me, mine) = paired_client(&peers);
    let mut srv = CServer::start_data(SECRET, &peers, &d.join("jobs"), 200, 2000, 2000, 0);
    let addr = srv.addr();
    let progress = Arc::new(Progress::default());
    let (pg, pg2) = (progress.clone(), progress.clone());
    let dest = d.join("out.bin");
    let (src2, dest_s) = (src.clone(), dest.to_str().unwrap().to_string());
    let up = tokio::spawn(async move {
        upload(&addr, me, mine, &src2, &dest_s, [9; 16], move |o| {
            o.progress = pg.clone();
            o.flags |= gen::JF_READBACK;
        })
        .await
    });
    let t0 = std::time::Instant::now();
    while pg2.bytes_durable.load(Ordering::Relaxed) < size / 2 {
        assert!(
            t0.elapsed() < Duration::from_secs(600),
            "half never became durable"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    srv.restart_data(); // the payload dies and comes back: memory gone, journal and part file kept
    let (r, sessions) = up.await.unwrap();
    assert_eq!(r.status, 0, "{:?}", r.message);
    assert!(sessions >= 2, "the restart was a resume");
    assert_eq!(std::fs::metadata(&dest).unwrap().len(), size);
    let (mut a, mut b) = (
        std::fs::File::open(&src).unwrap(),
        std::fs::File::open(&dest).unwrap(),
    );
    let (mut x, mut y) = (vec![0u8; 8 << 20], vec![0u8; 8 << 20]);
    let mut off = 0u64;
    while off < size {
        let n = ((size - off) as usize).min(x.len());
        a.read_exact(&mut x[..n]).unwrap();
        b.read_exact(&mut y[..n]).unwrap();
        assert!(x[..n] == y[..n], "the copy differs in the 8 MiB at {off}");
        off += n as u64;
    }
    drop(srv);
}

/// #986: a read-back that falls more than its pacing lag behind the writes holds the sender's credit back,
/// so the data waits for it instead of piling up for after the last byte; once it is half that close
/// again the credit goes back. What is read back, and the file, are as without the pacing.
#[test]
fn the_data_waits_for_a_read_back_that_falls_behind_and_goes_on_once_it_catches_up() {
    let _k = Knobs;
    let t = tmp("pace");
    let root = t.join("dest");
    std::fs::create_dir_all(&root).unwrap();
    let d = data(16 * G + 77, 21);
    let m = Manifest {
        entries: vec![file("big.bin", d.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &root, gen::JF_READBACK, &m, 0);
    disk(c"rb_defer=0"); // hold the data, as 1.0.14 to 1.0.17 did
    unsafe {
        ava1_test_rb_pace(4 * GROUP, 60_000, 0);
        ava1_test_rb_hold(1); // the live reads take their groups and wait: the read-back falls behind
    }
    send_groups(&job, 0, &d, &(0..8).collect::<Vec<_>>());
    wait_until("the hold", 10_000, || pace_stats()[0] == 1);
    let sent = pace_stats()[6];
    send_groups(&job, 0, &d, &(8..10).collect::<Vec<_>>()); // what was in flight still lands
    std::thread::sleep(std::time::Duration::from_millis(400));
    let p = pace_stats();
    assert_eq!(p[0], 1, "still held: {p:?}");
    assert_eq!(p[6], sent, "no credit went back while held: {p:?}");
    assert!(p[5] >= 2 * GROUP, "the credit freed is kept: {p:?}");
    assert!(p[4] > 4 * GROUP, "{p:?}");
    unsafe { ava1_test_rb_hold(0) };
    wait_until("the hold let go", 10_000, || pace_stats()[0] == 0);
    wait_until("the credit back", 10_000, || pace_stats()[6] > sent);
    send_groups(&job, 0, &d, &(10..17).collect::<Vec<_>>());
    job.root(0, *blake3::hash(&d).as_bytes());
    assert_eq!(job.wait(10_000), 0, "{}", job.events());
    assert_eq!(std::fs::read(root.join("big.bin")).unwrap(), d);
    let st = rb_stats();
    assert_eq!(
        st[0] + st[1],
        d.len() as u64,
        "every byte read back once: {st:?}"
    );
    assert_eq!(st[3], 0, "{st:?}");
    let p = pace_stats();
    assert!(p[1] >= 1 && p[3] == 0, "{p:?}");
    let line = summary();
    assert!(
        line.contains("behind the writes, data held for it"),
        "{line}"
    );
}

/// A byte that changes on the drive while the data waits for the read-back is still found, and the file
/// is sent again: the pacing changes when the sender may send, not what is checked.
#[test]
fn a_byte_changed_on_the_drive_while_the_data_waits_is_still_found() {
    let _k = Knobs;
    let t = tmp("pace-bad");
    let root = t.join("dest");
    std::fs::create_dir_all(&root).unwrap();
    let d = data(12 * G + 5, 22);
    let m = Manifest {
        entries: vec![file("big.bin", d.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &root, gen::JF_READBACK, &m, 0);
    disk(c"rb_defer=0"); // hold the data, as 1.0.14 to 1.0.17 did
    unsafe {
        ava1_test_rb_pace(2 * GROUP, 60_000, 0);
        ava1_test_rb_hold(1);
        ava1_test_rb_corrupt(1, 3 * GROUP + 17);
    }
    send_groups(&job, 0, &d, &(0..8).collect::<Vec<_>>());
    wait_until("the hold", 10_000, || pace_stats()[0] == 1);
    unsafe { ava1_test_rb_hold(0) };
    wait_until("the changed byte read back", 10_000, || unsafe {
        ava1_test_rb_corrupt_left() == 0
    });
    send_groups(&job, 0, &d, &(8..13).collect::<Vec<_>>());
    job.root(0, *blake3::hash(&d).as_bytes());
    job.wait_event("retry 0 1", 10_000);
    assert_eq!(rb_stats()[3], 1);
    assert!(!root.join("big.bin").exists(), "nothing was committed");
    send_large(&job, 0, &d);
    assert_eq!(job.wait(10_000), 0, "{}", job.events());
    assert_eq!(std::fs::read(root.join("big.bin")).unwrap(), d);
    assert!(pace_stats()[1] >= 1, "{:?}", pace_stats());
}

/// A hold during which no read-back read finishes is let go: the data goes on, the commit reads back
/// what the live read-back did not, and the job ends as it would have without the pacing.
#[test]
fn a_hold_with_no_read_finishing_is_let_go_and_the_commit_reads_the_rest() {
    let _k = Knobs;
    let t = tmp("pace-stuck");
    let root = t.join("dest");
    std::fs::create_dir_all(&root).unwrap();
    let d = data(14 * G + 1, 23);
    let m = Manifest {
        entries: vec![file("big.bin", d.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &root, gen::JF_READBACK, &m, 0);
    disk(c"rb_defer=0"); // hold the data, as 1.0.14 to 1.0.17 did
    unsafe {
        ava1_test_rb_pace(2 * GROUP, 300, 0);
        ava1_test_rb_hold(1); // the live reads never finish while this is set
    }
    send_groups(&job, 0, &d, &(0..8).collect::<Vec<_>>());
    wait_until("the hold", 10_000, || pace_stats()[0] == 1);
    let sent = pace_stats()[6];
    send_groups(&job, 0, &d, &(8..10).collect::<Vec<_>>()); // their credit is held
    wait_until("the hold let go", 10_000, || pace_stats()[3] == 1);
    wait_until("the credit back", 10_000, || pace_stats()[6] > sent);
    send_groups(&job, 0, &d, &(10..15).collect::<Vec<_>>());
    unsafe { ava1_test_rb_hold(0) };
    job.root(0, *blake3::hash(&d).as_bytes());
    assert_eq!(job.wait(10_000), 0, "{}", job.events());
    assert_eq!(std::fs::read(root.join("big.bin")).unwrap(), d);
    let st = rb_stats();
    assert_eq!(
        st[0] + st[1],
        d.len() as u64,
        "every byte read back once: {st:?}"
    );
    let line = summary();
    assert!(line.contains("let go with no read finishing"), "{line}");
}

/// A read-back that keeps up never holds the data.
#[test]
fn a_read_back_that_keeps_up_never_holds_the_data() {
    let _k = Knobs;
    let t = tmp("pace-none");
    let root = t.join("dest");
    std::fs::create_dir_all(&root).unwrap();
    let d = data(40 * G + 3, 24);
    let m = Manifest {
        entries: vec![file("big.bin", d.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &root, gen::JF_READBACK, &m, 0);
    send_large_paced(&job, 0, &d);
    assert_eq!(job.wait(10_000), 0, "{}", job.events());
    assert_eq!(std::fs::read(root.join("big.bin")).unwrap(), d);
    let p = pace_stats();
    assert_eq!((p[1], p[2]), (0, 0), "{p:?}");
}

/// #986: the live read-back reads in large pieces. It waits until enough durable bytes in a row (the
/// smallest piece) lie far enough behind the write front (the lag), so a file is read back in about
/// size / smallest piece reads, not one read per range a batch handed over; and it reads nothing within
/// the lag of the front until that reaches the file's end. Every byte is still read back once.
#[test]
fn a_file_is_read_back_live_in_few_large_pieces() {
    let _k = Knobs;
    let t = tmp("pieces");
    let root = t.join("dest");
    std::fs::create_dir_all(&root).unwrap();
    let d = data(96 * G + 5, 25);
    let size = d.len() as u64;
    let m = Manifest {
        entries: vec![file("big.bin", size)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &root, gen::JF_READBACK, &m, 0);
    unsafe { ava1_test_rb_live(4 * GROUP, 16 * GROUP) };
    // 64 groups in order, two at a time, each pair made durable by a batch of its own: the batches hand
    // over 32 small ranges (one read each, before 1.0.17)
    for w in 0..32usize {
        send_groups(&job, 0, &d, &[2 * w, 2 * w + 1]);
        wait_until("the pair durable", 10_000, || rb_stats()[9] > w as u64);
    }
    assert!(rb_stats()[9] >= 32, "{:?}", rb_stats());
    // the front is at 64 MiB, so the read-back may read up to 48 MiB: all of it but a piece too small
    wait_until("the live read-back up to its lag", 10_000, || {
        rb_stats()[0] >= 44 * GROUP
    });
    std::thread::sleep(std::time::Duration::from_millis(200));
    let st = rb_stats();
    assert!(
        st[0] <= 48 * GROUP,
        "read within the lag of the front: {st:?}"
    );
    for g in 64..97usize {
        let t0 = std::time::Instant::now();
        while job.try_chunk(0, (g * G) as u64, &d[g * G..((g + 1) * G).min(d.len())]) != 0 {
            assert!(t0.elapsed().as_secs() < 30, "the budget never freed");
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }
    job.root(0, *blake3::hash(&d).as_bytes());
    assert_eq!(job.wait(30_000), 0, "{}", job.events());
    assert_eq!(std::fs::read(root.join("big.bin")).unwrap(), d);
    let st = rb_stats();
    assert_eq!(st[0] + st[1], size, "every byte once, the end too: {st:?}");
    assert_eq!((st[2], st[3]), (1, 0), "{st:?}");
    assert!(
        st[7] <= size / (4 * GROUP) + 3,
        "{} live reads for {} MiB: {st:?}",
        st[7],
        size >> 20
    );
    assert!(st[7] * 2 <= st[9], "a read per range handed over: {st:?}");
    // every live read holds the smallest piece but the one before the cutoff and the file's last
    assert!(
        st[7] <= 2 || st[0] >= (st[7] - 2) * 4 * GROUP,
        "small live reads: {st:?}"
    );
    let line = summary();
    assert!(line.contains("MiB on average"), "{line}");
}

/// A writer that stops before the front is the lag ahead of anything durable: nothing is read live and
/// nothing waits for the read-back (no hold, no hang); once the rest arrives, the whole file is read back,
/// its end included. With the library's own sizes (a file smaller than the lag).
#[test]
fn a_writer_that_stalls_before_the_lag_is_reached_holds_nothing_and_the_file_is_read_back_whole() {
    let _k = Knobs;
    let t = tmp("stall");
    let root = t.join("dest");
    std::fs::create_dir_all(&root).unwrap();
    let d = data(24 * G + 7, 26);
    let size = d.len() as u64;
    let m = Manifest {
        entries: vec![file("big.bin", size)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &root, gen::JF_READBACK, &m, 0);
    unsafe {
        ava1_test_rb_live(u64::MAX, u64::MAX);
        ava1_test_rb_pace(2 * GROUP, 300, 0); // a hold would show at once
    }
    send_groups(&job, 0, &d, &(0..20).collect::<Vec<_>>());
    wait_until("the groups durable", 10_000, || rb_stats()[9] >= 1);
    std::thread::sleep(std::time::Duration::from_millis(800)); // the writer stalls
    let st = rb_stats();
    assert_eq!(
        (st[0], st[4], st[7]),
        (0, 0, 0),
        "nothing read live: {st:?}"
    );
    let p = pace_stats();
    assert_eq!((p[0], p[1]), (0, 0), "no hold: {p:?}");
    assert!(p[4] >= 20 * GROUP, "the lag counts what waits: {p:?}");
    send_groups(&job, 0, &d, &(20..25).collect::<Vec<_>>());
    job.root(0, *blake3::hash(&d).as_bytes());
    assert_eq!(job.wait(10_000), 0, "{}", job.events());
    assert_eq!(std::fs::read(root.join("big.bin")).unwrap(), d);
    let st = rb_stats();
    assert_eq!(st[0] + st[1], size, "every byte once: {st:?}");
    assert_eq!((st[2], st[3]), (1, 0), "{st:?}");
}

/// A byte changed on the drive in the middle of a file read back in large pieces is found, and the file
/// is sent again.
#[test]
fn a_byte_changed_mid_file_is_found_by_the_large_piece_read_back() {
    let _k = Knobs;
    let t = tmp("pieces-bad");
    let root = t.join("dest");
    std::fs::create_dir_all(&root).unwrap();
    let d = data(40 * G + 3, 27);
    let m = Manifest {
        entries: vec![file("big.bin", d.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &root, gen::JF_READBACK, &m, 0);
    unsafe {
        ava1_test_rb_live(4 * GROUP, 8 * GROUP);
        ava1_test_rb_corrupt(1, 13 * GROUP + 5);
    }
    send_large_paced(&job, 0, &d);
    job.wait_event("retry 0 1", 10_000);
    assert_eq!(rb_stats()[3], 1);
    assert!(!root.join("big.bin").exists(), "nothing was committed");
    send_large_paced(&job, 0, &d);
    assert_eq!(job.wait(10_000), 0, "{}", job.events());
    assert_eq!(std::fs::read(root.join("big.bin")).unwrap(), d);
}

/// The piece sizes can be set without a rebuild: AVA1_READBACK_MIN_MIB and AVA1_READBACK_LAG_MIB win over
/// the library's own, read when a job's read-back starts. 0 and 0 read every durable range at once.
#[test]
fn the_environment_sets_the_live_read_back_piece_sizes() {
    struct Env;
    impl Drop for Env {
        fn drop(&mut self) {
            std::env::remove_var("AVA1_READBACK_MIN_MIB");
            std::env::remove_var("AVA1_READBACK_LAG_MIB");
        }
    }
    let _k = Knobs;
    let _e = Env;
    let t = tmp("env");
    let root = t.join("dest");
    std::fs::create_dir_all(&root).unwrap();
    let d = data(12 * G + 9, 28);
    let m = Manifest {
        entries: vec![file("big.bin", d.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &root, gen::JF_READBACK, &m, 0);
    unsafe { ava1_test_rb_live(u64::MAX, u64::MAX) }; // 32 MiB pieces 256 MiB behind: none in this file
    std::env::set_var("AVA1_READBACK_MIN_MIB", "0");
    std::env::set_var("AVA1_READBACK_LAG_MIB", "0");
    send_groups(&job, 0, &d, &(0..8).collect::<Vec<_>>());
    wait_until("the live read-back", 10_000, || rb_stats()[0] == 8 * GROUP);
    send_groups(&job, 0, &d, &(8..13).collect::<Vec<_>>());
    job.root(0, *blake3::hash(&d).as_bytes());
    assert_eq!(job.wait(10_000), 0, "{}", job.events());
    let st = rb_stats();
    assert_eq!(st[0] + st[1], d.len() as u64, "{st:?}");
}

/// What a commit has left to read back is read by a few readers that take the next stretch in turn, so their
/// reads stay together on the drive; with `rb_readers=0` each reader has a far-apart share of its own.
#[test]
fn the_commits_reads_stay_together_on_the_drive() {
    for (words, together) in [
        (c"rb_defer=2 rb_readers=2 rb_window=8", true),
        (c"rb_defer=2 rb_readers=3 rb_window=8", true),
        (c"rb_defer=2 rb_readers=0", false),
    ] {
        let _k = Knobs;
        let t = tmp("together");
        let root = t.join("dest");
        std::fs::create_dir_all(&root).unwrap();
        let d = data(200 * G + 99, 31);
        let m = Manifest {
            entries: vec![file("big.bin", d.len() as u64)],
        };
        let job = CApplyJob::begin(&t.join("jobs"), &root, gen::JF_READBACK, &m, 0);
        disk(words);
        send_large_paced(&job, 0, &d);
        assert_eq!(job.wait(60_000), 0, "{}", job.events());
        assert!(std::fs::read(root.join("big.bin")).unwrap() == d);
        let st = rb_stats();
        assert_eq!(
            (st[0], st[1]),
            (0, d.len() as u64),
            "nothing live, every byte at the commit: {st:?}"
        );
        let far = unsafe { ava1_test_rb_far() };
        if together {
            assert!(
                far <= 4 * 8 * GROUP,
                "{words:?}: reads {} MiB apart",
                far >> 20
            );
        } else {
            assert!(far >= 60 * GROUP, "{words:?}: {} MiB", far >> 20);
        }
    }
}

/// The holes live reads left are swept too, each byte once, and of two changed bytes one is found.
#[test]
fn the_sweep_reads_what_live_reads_left_and_finds_a_changed_byte() {
    let _k = Knobs;
    let t = tmp("sweep-holes");
    let root = t.join("dest");
    std::fs::create_dir_all(&root).unwrap();
    let d = data(90 * G + 1, 32);
    let size = d.len() as u64;
    let m = Manifest {
        entries: vec![file("big.bin", size)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &root, gen::JF_READBACK, &m, 0);
    disk(c"rb_window=8");
    unsafe {
        ava1_test_rb_live(4 * GROUP, 8 * GROUP);
        ava1_test_rb_corrupt(1, size - 1);
    }
    send_large_paced(&job, 0, &d);
    job.wait_event("retry 0 1", 30_000);
    assert_eq!(rb_stats()[3], 1);
    send_large_paced(&job, 0, &d);
    assert_eq!(job.wait(30_000), 0, "{}", job.events());
    assert!(std::fs::read(root.join("big.bin")).unwrap() == d);
}

/// A read-back that falls behind the writes is left to the commit: no credit is ever held, the job's later
/// files are not read live either, and every byte is still read back.
#[test]
fn a_read_back_that_falls_behind_is_left_to_the_commit_and_holds_nothing() {
    let _k = Knobs;
    let t = tmp("defer");
    let root = t.join("dest");
    std::fs::create_dir_all(&root).unwrap();
    let (a, b) = (data(24 * G + 77, 33), data(12 * G + 5, 34));
    let m = Manifest {
        entries: vec![file("a.bin", a.len() as u64), file("b.bin", b.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &root, gen::JF_READBACK, &m, 0);
    unsafe {
        ava1_test_rb_pace(4 * GROUP, 60_000, 0);
        ava1_test_rb_hold(1); // the live reads take their groups and wait
    }
    send_groups(&job, 0, &a, &(0..10).collect::<Vec<_>>());
    wait_until("the file left to its commit", 10_000, || unsafe {
        ava1_test_rb_deferred() == 1
    });
    unsafe { ava1_test_rb_hold(0) };
    send_groups(&job, 0, &a, &(10..25).collect::<Vec<_>>());
    job.root(0, *blake3::hash(&a).as_bytes());
    let live = rb_stats()[4];
    send_groups(&job, 1, &b, &(0..13).collect::<Vec<_>>());
    job.root(1, *blake3::hash(&b).as_bytes());
    assert_eq!(job.wait(20_000), 0, "{}", job.events());
    assert!(std::fs::read(root.join("a.bin")).unwrap() == a);
    assert!(std::fs::read(root.join("b.bin")).unwrap() == b);
    let st = rb_stats();
    assert_eq!(
        st[0] + st[1],
        (a.len() + b.len()) as u64,
        "every byte once: {st:?}"
    );
    assert!(
        st[1] >= b.len() as u64,
        "the second file waited for its commit: {st:?}"
    );
    assert!(st[4] <= live + 1, "no live read of the second file: {st:?}");
    let p = pace_stats();
    assert_eq!((p[1], p[2]), (0, 0), "nothing was held: {p:?}");
    assert!(
        summary().contains("2 files left to their commit"),
        "{}",
        summary()
    );
}

/// A group written again after its file was left to the commit is read back with its new bytes.
#[test]
fn a_group_written_again_in_a_file_left_to_the_commit_is_judged_by_its_new_bytes() {
    let _k = Knobs;
    let t = tmp("defer-again");
    let root = t.join("dest");
    std::fs::create_dir_all(&root).unwrap();
    let d = data(10 * G + 5, 35);
    let mut wrong = d.clone();
    wrong[3 * G + 9] ^= 1;
    let m = Manifest {
        entries: vec![file("big.bin", d.len() as u64)],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &root, gen::JF_READBACK, &m, 0);
    disk(c"rb_defer=2");
    send_groups(&job, 0, &wrong, &(0..10).collect::<Vec<_>>());
    std::thread::sleep(std::time::Duration::from_millis(400)); // durable
    send_groups(&job, 0, &d, &[3, 10]);
    job.root(0, *blake3::hash(&d).as_bytes());
    assert_eq!(job.wait(10_000), 0, "{}", job.events());
    assert!(std::fs::read(root.join("big.bin")).unwrap() == d);
    assert_eq!(rb_stats()[3], 0);
}

/// One chunk of a file written at a time: the file is whole, and small files go past the chunks that wait.
#[test]
fn one_writer_per_file_writes_every_byte_and_lets_other_files_by() {
    let _k = Knobs;
    let t = tmp("writers");
    let root = t.join("dest");
    std::fs::create_dir_all(&root).unwrap();
    let (a, b, c) = (data(30 * G + 7, 36), data(20 * G, 37), data(100, 38));
    let m = Manifest {
        entries: vec![
            file("a.bin", a.len() as u64),
            file("b.bin", b.len() as u64),
            file("c.txt", c.len() as u64),
        ],
    };
    let job = CApplyJob::begin(&t.join("jobs"), &root, gen::JF_READBACK, &m, 0);
    disk(c"writers=1");
    unsafe { ava1_test_chunk_delay(5) };
    send_groups(&job, 0, &a, &(0..31).rev().collect::<Vec<_>>());
    job.record(2, &c, *blake3::hash(&c).as_bytes());
    send_groups(&job, 1, &b, &(0..20).collect::<Vec<_>>());
    job.root(0, *blake3::hash(&a).as_bytes());
    job.root(1, *blake3::hash(&b).as_bytes());
    assert_eq!(job.wait(30_000), 0, "{}", job.events());
    assert!(std::fs::read(root.join("a.bin")).unwrap() == a);
    assert!(std::fs::read(root.join("b.bin")).unwrap() == b);
    assert!(std::fs::read(root.join("c.txt")).unwrap() == c);
}
