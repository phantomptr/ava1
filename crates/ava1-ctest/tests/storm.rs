#![cfg(all(unix, ava1_ctest_storm))]
//! Uploads, downloads, copies and moves while the C library's system calls, allocations and thread starts fail at
//! random (`csrc/storm.h`): what ends as done has every byte right, a move never loses its source, and once the faults
//! are over every job can be finished. Build with `AVA1_CTEST_STORM=1`; `STORM_S` seconds (default 20), `STORM_SEED`
//! to begin where a printed round began, `STORM_KIND` for one kind of job only.
mod common;
#[path = "common/jobs.rs"]
mod jobs;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use ava1::gen;
use ava1::keys::Identity;
use ava1::peers::PeerStore;
use ava1::recv::LocalSink;
use ava1::session::{connect, Session};
use ava1_chaos::{ChaosConfig, ChaosProxy};
use ava1_ctest::{CServer, LogOpts};
use common::*;
use jobs::*;

extern "C" {
    fn storm_rate(op: i32, ppm: u32, arg: u32);
    fn storm_seed(seed: u64);
    fn storm_hits(op: i32) -> u64;
    fn ava1_budget_take(want: u64, min: u64) -> u64;
    fn ava1_budget_give(n: u64);
}
const OPS: [&str; 20] = [
    "open", "close", "read", "write", "fsync", "trunc", "alloc", "rename", "unlink", "mkdir",
    "opendir", "readdir", "stat", "mem", "thread", "accept", "send", "recv", "poll", "slow",
];
const SLOW: usize = 19;

fn calm_down() {
    for op in 0..OPS.len() {
        unsafe { storm_rate(op as i32, 0, 0) };
    }
}

fn open_files() -> Vec<String> {
    let mut v: Vec<String> = std::fs::read_dir("/proc/self/fd")
        .map(|d| {
            d.flatten()
                .filter_map(|e| std::fs::read_link(e.path()).ok())
                .map(|p| p.to_string_lossy().into_owned())
                .collect()
        })
        .unwrap_or_default();
    v.sort();
    v
}

async fn session(
    addr: &str,
    me: &Arc<Identity>,
    peers: &Arc<Mutex<PeerStore>>,
) -> Result<Session, String> {
    connect(addr, me.clone(), peers.clone(), "rust", calm())
        .await
        .map_err(|e| e.to_string())
}

#[tokio::test(flavor = "multi_thread")]
async fn jobs_end_right_while_calls_fail() {
    ava1_ctest::c_set_read_allowed(true);
    let secs = number("STORM_S", 20);
    let slow_run = if cfg!(ava1_ctest_sanitize) { 3 } else { 1 };
    let mut seed = number("STORM_SEED", u64::from(std::process::id()) * 7919 + 1);
    let only = std::env::var("STORM_KIND").ok();
    let d = dir("storm");
    let (me, mine) = paired_client(&d.join("peers"));
    let log = if number("STORM_LOG", 1) == 1 {
        LogOpts::ON
    } else {
        LogOpts::OFF
    };
    let mut srv = CServer::start_data_opts(
        SECRET,
        &d.join("peers"),
        &d.join("jobs"),
        200,
        2000,
        2000,
        0,
        0,
        log,
    );
    srv.stop_data_only();
    let files_before = open_files();
    srv.start_data_again();
    let whole_budget = unsafe { ava1_budget_take(u64::MAX, 0) };
    unsafe { ava1_budget_give(whole_budget) };
    let (t0, mut rounds, mut done_in_storm, mut faults) = (Instant::now(), 0u64, 0u64, 0u64);
    let mut problems: Vec<String> = Vec::new();
    while t0.elapsed() < Duration::from_secs(secs) {
        rounds += 1;
        seed = seed.wrapping_add(1);
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        for _ in 0..4 {
            rng.next();
        }
        unsafe { storm_seed(rng.next()) };
        let kind = match &only {
            Some(k) => *KINDS
                .iter()
                .find(|x| format!("{x:?}") == *k)
                .expect("STORM_KIND"),
            None => KINDS[rng.within(0, KINDS.len() as u64) as usize],
        };
        // The source: small files, some of them empty, some of more than 1 MiB, a folder with nothing in it.
        let top = d.join(format!("r{rounds}"));
        let src = if kind == Kind::UploadFile {
            top.join("from/one.bin")
        } else {
            top.join("from/data")
        };
        if kind == Kind::UploadFile {
            fill(&src, rng.within(0, 12 << 20) as usize, seed);
        } else {
            for i in 0..rng.within(1, 60) {
                let n = if rng.one_in(8) {
                    0
                } else {
                    rng.within(1, 60_000)
                };
                fill(
                    &src.join(format!("s{}/f{i:03}", i % 5)),
                    n as usize,
                    seed ^ i,
                );
            }
            for i in 0..rng.within(0, 5) {
                fill(
                    &src.join(format!("s{}/big{i}", i % 3)),
                    rng.within(1 << 20, 9 << 20) as usize,
                    seed ^ (i + 1000),
                );
            }
            std::fs::create_dir_all(src.join("empty/inner")).unwrap();
        }
        let dest = if kind == Kind::UploadFile {
            top.join("to/one.bin")
        } else {
            top.join("to/data")
        };
        std::fs::create_dir_all(top.join("to")).unwrap();
        let mut want = if kind == Kind::UploadFile {
            BTreeMap::from([("one.bin".to_string(), std::fs::read(&src).ok())])
        } else {
            tree(&src)
        };
        let source_before = want.clone();
        if matches!(kind, Kind::UploadInto | Kind::CopyInto) {
            // a folder that is there: a file of its own, and an old version of some of ours
            fill(&dest.join("mine/keep.txt"), 5000, seed ^ 77);
            for n in source_before
                .iter()
                .filter(|(_, v)| v.is_some())
                .map(|(n, _)| n)
                .step_by(7)
            {
                fill(&dest.join(n), 2222, seed ^ 78);
            }
            want.insert("mine".into(), None);
            want.insert(
                "mine/keep.txt".into(),
                std::fs::read(dest.join("mine/keep.txt")).ok(),
            );
        }
        let mut id = [0x5au8; 16];
        id[..8].copy_from_slice(&seed.to_le_bytes());
        let mut round = Round {
            kind,
            sink: Arc::new(LocalSink::new(dest.clone(), false)),
            src,
            dest: dest.clone(),
            ejobs: d.join("ejobs"),
            id,
            flags: if rng.one_in(4) { gen::JF_READBACK } else { 0 },
        };
        // One to four kinds of failure at a time, and now and then slow calls, which move the threads against each other.
        let mut rates: Vec<(usize, u32, u32)> = Vec::new();
        for _ in 0..rng.within(1, 5) {
            rates.push((
                rng.within(0, SLOW as u64) as usize,
                [1000, 5000, 20_000, 80_000, 250_000][rng.within(0, 5) as usize],
                0,
            ));
        }
        if rng.one_in(2) {
            rates.push((
                SLOW,
                rng.within(500, 30_000) as u32,
                rng.within(200, 15_000) as u32,
            ));
        }
        // A copy that has ended answers for the whole park time, so a client that lost the answer can still ask.
        let is_copy = matches!(kind, Kind::Copy | Kind::CopyInto | Kind::Move);
        let park = if is_copy {
            600_000
        } else {
            [300, 3000, 600_000][rng.within(0, 3) as usize]
        };
        srv.knob("park_ms", park);
        let proxy = ChaosProxy::start(
            srv.addr().parse().unwrap(),
            ChaosConfig {
                kill_every: rng
                    .one_in(3)
                    .then(|| Duration::from_millis(rng.within(150, 1500))),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let what = format!(
            "round {rounds} (STORM_SEED={}) {kind:?} flags {} {:?}",
            seed.wrapping_sub(1),
            round.flags,
            rates
                .iter()
                .map(|(o, p, a)| format!("{} {p}/{a}", OPS[*o]))
                .collect::<Vec<_>>()
        );
        for (o, ppm, arg) in &rates {
            unsafe { storm_rate(*o as i32, *ppm, *arg) };
        }
        let storm_for = Duration::from_millis(rng.within(300, 2500) * slow_run);
        let restart_at = rng
            .one_in(3)
            .then(|| Duration::from_millis(rng.within(50, 1500) * slow_run));
        let (begun, mut stormy, mut log, mut ended, mut restarted) =
            (Instant::now(), true, Vec::new(), false, false);
        let mut calm_since = Instant::now();
        let addr = proxy.addr.to_string();
        let mut trouble: Vec<String> = Vec::new();
        while !ended {
            if stormy && begun.elapsed() > storm_for {
                calm_down();
                stormy = false;
                calm_since = Instant::now();
            }
            if !stormy && calm_since.elapsed() > Duration::from_secs(25 * slow_run) {
                trouble.push(format!(
                    "never ended after the storm; the last answers: {:?}",
                    &log[log.len().saturating_sub(8)..]
                ));
                break;
            }
            if stormy && !restarted && restart_at.is_some_and(|t| begun.elapsed() > t) {
                restarted = true;
                tokio::task::block_in_place(|| srv.stop_data_only());
                calm_down();
                tokio::task::block_in_place(|| srv.start_data_again());
                srv.knob("park_ms", if is_copy { 600_000 } else { 3000 });
                for (o, ppm, arg) in &rates {
                    unsafe { storm_rate(*o as i32, *ppm, *arg) };
                }
            }
            // After the storm the link is good too: only the jobs themselves are in question.
            let at = if stormy { addr.clone() } else { srv.addr() };
            let s = match session(&at, &me, &mine).await {
                Ok(s) => s,
                Err(e) => {
                    log.push(format!("connect: {e}"));
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    continue;
                }
            };
            let limit = if stormy {
                storm_for.saturating_sub(begun.elapsed()) + Duration::from_millis(200)
            } else {
                Duration::from_secs(20 * slow_run)
            };
            let end = tokio::time::timeout(limit, attempt(&round, &s)).await;
            s.close().await;
            match end {
                Ok(End::Done) => {
                    done_in_storm += u64::from(stormy);
                    ended = true;
                }
                // The copy is whole then, and only the source could not go completely: nothing to try again.
                Ok(End::Failed(e)) if e.contains("source deletion left") => ended = true,
                Ok(End::Failed(e)) => {
                    log.push(format!("failed: {e}"));
                    if kind == Kind::Move {
                        let left = tree(&round.src);
                        let lost = differences(&source_before, &left);
                        if !lost.is_empty() {
                            trouble.push(format!("a failed move changed its source: {lost:?}"));
                            break;
                        }
                    }
                    if rng.one_in(2) {
                        round.id[15] = round.id[15].wrapping_add(1);
                    }
                }
                // It had ended, and the answer that said so was lost.
                Ok(End::Again(e))
                    if e.contains("already exists")
                        && differences(&want, &tree(&dest)).is_empty() =>
                {
                    ended = true
                }
                Ok(End::Again(e)) => {
                    log.push(e);
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                Err(_) if stormy => {}
                Err(_) => log.push(format!("no end in {limit:?}")),
            }
        }
        calm_down();
        faults += (0..SLOW)
            .map(|o| unsafe { storm_hits(o as i32) })
            .sum::<u64>();
        if ended {
            let is = tree(if kind == Kind::UploadFile {
                dest.parent().unwrap()
            } else {
                &dest
            });
            let wrong = differences(&want, &is);
            if !wrong.is_empty() {
                trouble.push(format!("done, but {wrong:?}"));
            }
        }
        if kind != Kind::Move
            && differences(
                &source_before,
                &if kind == Kind::UploadFile {
                    BTreeMap::from([("one.bin".to_string(), std::fs::read(&round.src).ok())])
                } else {
                    tree(&round.src)
                },
            ) != Vec::<String>::new()
        {
            trouble.push("the source is not what it was".into());
        }
        drop(proxy);
        if !trouble.is_empty() {
            let text = format!(
                "{what}: {trouble:?}\n   answers: {:?}",
                &log[log.len().saturating_sub(12)..]
            );
            eprintln!("STORM PROBLEM {text}");
            problems.push(text);
        }
        let _ = std::fs::remove_dir_all(&top);
        if rounds % 8 == 0 {
            // Nothing runs now: every byte of the shared budget is back, and no file stays open.
            let t = Instant::now();
            let mut free = 0;
            while t.elapsed() < Duration::from_secs(20 * slow_run) {
                free = unsafe { ava1_budget_take(u64::MAX, 0) };
                unsafe { ava1_budget_give(free) };
                if free == whole_budget {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            if free != whole_budget {
                eprintln!(
                    "STORM PROBLEM after round {rounds} ({what}): {} bytes of the budget are gone",
                    whole_budget - free
                );
                problems.push("budget".into());
            }
            tokio::task::block_in_place(|| srv.stop_data_only());
            let t = Instant::now();
            loop {
                let mut now = open_files();
                for f in &files_before {
                    if let Some(i) = now.iter().position(|x| x == f) {
                        now.remove(i);
                    }
                }
                now.retain(|f| {
                    !f.starts_with("socket:")
                        && !(cfg!(ava1_ctest_sanitize) && f.starts_with("pipe:"))
                });
                if now.is_empty() {
                    break;
                }
                if t.elapsed() > Duration::from_secs(5) {
                    eprintln!(
                        "STORM PROBLEM after round {rounds} ({what}): files left open: {now:?}"
                    );
                    problems.push("open files".into());
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            tokio::task::block_in_place(|| srv.start_data_again());
        }
    }
    calm_down();
    eprintln!("STORM: {rounds} rounds, {done_in_storm} ended in the storm, {faults} failures made, {} problems", problems.len());
    assert!(problems.is_empty(), "{} problems", problems.len());
}
