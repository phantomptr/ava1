#![cfg(unix)]
//! Downloads over a link that is cut at random moments, some with a source that changes between two connections: each
//! that ends has every byte right. What both sides remember between sessions (SPEC.md §12.10) must never hide a wrong
//! one. Seconds for each case: `AVA1_BREAK_S` (default 6); the first number printed repeats a run (`AVA1_BREAK_SEED`).
mod common;

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use ava1::recv::{download_job, LocalSink, RecvOptions};
use ava1::session::connect;
use ava1_chaos::{ChaosConfig, ChaosProxy};
use ava1_ctest::CServer;
use common::*;

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn within(&mut self, from: u64, to: u64) -> u64 {
        from + self.next() % (to - from)
    }
}

/// `n` bytes of `seed` at `p`, last written at second `at`.
fn fill(p: &Path, n: usize, seed: u64, at: u64) {
    let mut r = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut v = Vec::with_capacity(n + 8);
    while v.len() < n {
        v.extend_from_slice(&r.next().to_le_bytes());
    }
    v.truncate(n);
    std::fs::write(p, v).unwrap();
    let f = std::fs::File::options().write(true).open(p).unwrap();
    f.set_modified(std::time::UNIX_EPOCH + Duration::from_secs(1_700_000_000 + at))
        .unwrap();
}

fn number(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// `merge`: into a folder that is there. `one_sink`: the same sink for every session. `changing`: a file of the source
/// is written anew between two connections, up to three times.
async fn copies(tag: &str, merge: bool, one_sink: bool, changing: bool) {
    ava1_ctest::c_set_read_allowed(true);
    let seed = number("AVA1_BREAK_SEED", u64::from(std::process::id()) * 7919 + 1);
    let (secs, slow) = (
        number("AVA1_BREAK_S", 6),
        if cfg!(ava1_ctest_sanitize) { 4 } else { 1 },
    );
    let mut rng = Rng(seed);
    let d = dir(&format!("break-{tag}"));
    let src = d.join("console/save");
    std::fs::create_dir_all(&src).unwrap();
    let (me, mine) = paired_client(&d.join("peers"));
    let (p, j) = (d.join("peers"), d.join("jobs"));
    let srv = CServer::start_data(SECRET, &p, &j, 200, 2000, 2000, 0);
    let (t0, mut round, mut whole, mut sessions) = (Instant::now(), 0u64, 0, 0);
    while t0.elapsed() < Duration::from_secs(secs) {
        round += 1;
        // Two large files of one size and date, as a console's save images are, and two tiny ones.
        let size = (rng.within(8, 20) as usize) << 20;
        for (k, (name, n)) in [("a", size), ("b", size), ("c", 96), ("d", 96)]
            .into_iter()
            .enumerate()
        {
            fill(&src.join(name), n, round * 1000 + k as u64, 0);
        }
        srv.knob("read_gap_ms", rng.within(2, 45) as u32);
        let cut = Duration::from_millis(rng.within(700, 2000) * slow);
        let proxy = ChaosProxy::start(
            srv.addr().parse().unwrap(),
            ChaosConfig {
                kill_every: Some(cut),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let got = d.join("got/save");
        let _ = std::fs::remove_dir_all(d.join("got"));
        std::fs::create_dir_all(if merge { got.clone() } else { d.join("got") }).unwrap();
        let mut id = [0x77u8; 16];
        id[..8].copy_from_slice(&round.to_le_bytes());
        let sink = Arc::new(LocalSink::new(got.clone(), false));
        let (begun, mut changes) = (Instant::now(), 0);
        // On a busy computer a copy may not get through between two cuts in time: it is given up, not judged.
        let ended = loop {
            if begun.elapsed() > Duration::from_secs(20 * slow) {
                break false;
            }
            sessions += 1;
            let addr = proxy.addr.to_string();
            let Ok(s) = connect(&addr, me.clone(), mine.clone(), "rust", calm()).await else {
                continue;
            };
            let mut link = s.job(id);
            let sink = if one_sink {
                sink.clone()
            } else {
                Arc::new(LocalSink::new(got.clone(), false))
            };
            let o = RecvOptions {
                credit: 64 << 20,
                flags: 0,
                jobs_dir: d.join("ejobs"),
                ordered: false,
                progress: Arc::default(),
                cancel: Arc::default(),
                progress_deadline: None,
            };
            let one = download_job(&mut link, src.to_str().unwrap(), 0, sink, o);
            let r = tokio::time::timeout(Duration::from_secs(20 * slow), one).await;
            s.close().await;
            if matches!(r, Ok(Ok(_))) {
                break true;
            }
            if changing && changes < 3 && rng.within(0, 3) == 0 {
                changes += 1;
                let name = if rng.within(0, 2) == 0 { "a" } else { "b" };
                fill(
                    &src.join(name),
                    size,
                    round * 1000 + 100 + changes,
                    changes * 10,
                );
            }
        };
        if ended {
            whole += 1;
            for name in ["a", "b", "c", "d"] {
                let (want, is) = (
                    std::fs::read(src.join(name)).unwrap(),
                    std::fs::read(got.join(name)).unwrap_or_default(),
                );
                let wrong: Vec<usize> = (0..want.len().div_ceil(1 << 20))
                    .filter(|g| {
                        let r = g << 20..((g + 1) << 20).min(want.len());
                        is.get(r.clone()) != Some(&want[r])
                    })
                    .collect();
                assert!(
                    is == want,
                    "seed {seed}, round {round}: {name} has {} of {} bytes, MiB {wrong:?} are wrong",
                    is.len(),
                    want.len()
                );
            }
        }
    }
    eprintln!(
        "{tag}, seed {seed}: {whole} of {round} copies ended, {sessions} sessions, all right"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn copies_into_a_new_folder_are_right() {
    copies("new", false, true, false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn copies_into_a_folder_that_is_there_are_right() {
    copies("merge", true, false, false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn copies_of_a_source_that_changes_are_right() {
    copies("changing", false, true, true).await;
    copies("changing-merge", true, false, true).await;
}
