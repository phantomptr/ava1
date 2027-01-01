#![cfg(all(unix, ava1_ctest_storm))]
//! The power goes off in the middle of a job, at any point. Every change the C node makes on its drive is recorded
//! (`csrc/storm.c`), and the drive is built as it can look after a cut at some step: what was synced is there, and of the
//! rest anything may be missing, half there or zero, as on a real drive. The node starts on that drive, and
//! - what was reported as done is there with every byte right, before anybody asks again,
//! - an old file that was to be replaced is still the old one, or the new one,
//! - a file that was to be moved is whole in its old or its new place,
//! - and the job can be taken up and finished, with nothing left over.
//!
//! Build with `AVA1_CTEST_STORM=1`; `CUT_S` seconds (default 20), `CUT_SEED` to repeat a printed recording, `CUT_KIND`
//! for one kind of job only.
mod common;
#[path = "common/jobs.rs"]
mod jobs;

use std::collections::{BTreeMap, HashMap};
use std::ffi::CString;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant, UNIX_EPOCH};

use ava1::recv::LocalSink;
use ava1::session::connect;
use ava1_ctest::{CServer, LogOpts};
use common::*;
use jobs::*;

extern "C" {
    fn storm_record(prefix: *const std::ffi::c_char, log: *const std::ffi::c_char) -> i32;
    fn storm_note(what: u32);
    fn storm_rate(op: i32, ppm: u32, arg: u32);
}

enum Op {
    /// made: 0 it was there, 1 emptied, 2 new
    Open {
        handle: u32,
        made: u64,
        path: String,
    },
    Write {
        handle: u32,
        off: usize,
        data: Vec<u8>,
    },
    Size {
        handle: u32,
        size: usize,
    },
    Time {
        handle: u32,
        at: u64,
    },
    Sync {
        handle: u32,
    },
    Rename {
        from: String,
        to: String,
    },
    Remove {
        path: String,
    },
    Mkdir {
        path: String,
    },
    Done,
}

fn record_of(p: &Path) -> Vec<Op> {
    let b = std::fs::read(p).unwrap();
    let (mut at, mut ops) = (0, Vec::new());
    while at + 21 <= b.len() {
        let u32_at = |i: usize| u32::from_le_bytes(b[i..i + 4].try_into().unwrap());
        let (op, handle) = (b[at], u32_at(at + 1));
        let off = u64::from_le_bytes(b[at + 5..at + 13].try_into().unwrap());
        let (n1, n2) = (u32_at(at + 13) as usize, u32_at(at + 17) as usize);
        let one = &b[at + 21..at + 21 + n1];
        let two = &b[at + 21 + n1..at + 21 + n1 + n2];
        at += 21 + n1 + n2;
        let text = |b: &[u8]| String::from_utf8(b.to_vec()).unwrap();
        ops.push(match op {
            1 => Op::Open {
                handle,
                made: off,
                path: text(one),
            },
            2 => Op::Write {
                handle,
                off: off as usize,
                data: two.to_vec(),
            },
            3 => Op::Size {
                handle,
                size: off as usize,
            },
            4 => Op::Sync { handle },
            5 => Op::Rename {
                from: text(one),
                to: text(two),
            },
            6 => Op::Remove { path: text(one) },
            7 => Op::Mkdir { path: text(one) },
            9 => Op::Time { handle, at: off },
            _ => Op::Done,
        });
    }
    ops
}

/// A file or a folder, as programs see it now and as it is safe on the drive.
#[derive(Clone, Default)]
struct Node {
    dir: bool,
    now: BTreeMap<String, usize>,
    safe: BTreeMap<String, usize>,
    data: Vec<u8>,
    /// The time it was given last, when nothing was written since.
    time: Option<u64>,
    /// Changes of the folder (indexes of `Drive::metas`) or of the file since its last sync.
    waiting: Vec<usize>,
    writes: Vec<Change>,
}
#[derive(Clone)]
enum Change {
    Write(usize, Vec<u8>),
    Size(usize),
    Time(u64),
}
impl Change {
    fn to(&self, data: &mut Vec<u8>, time: &mut Option<u64>) {
        *time = None;
        match self {
            Change::Write(off, d) => {
                if data.len() < off + d.len() {
                    data.resize(off + d.len(), 0);
                }
                data[*off..off + d.len()].copy_from_slice(d);
            }
            Change::Size(n) => data.resize(*n, 0),
            Change::Time(at) => *time = Some(*at),
        }
    }
}
/// One change of folders (a new name, a rename, a removal): it happens on the drive as a whole or not at all.
#[derive(Clone)]
struct Meta {
    changes: Vec<(usize, String, Option<usize>)>,
    safe: bool,
}
struct Drive {
    top: String,
    nodes: Vec<Node>,
    metas: Vec<Meta>,
    handles: HashMap<u32, usize>,
}

#[derive(Clone, Copy, Debug)]
enum Cut {
    /// The program was killed: everything it did is there.
    Killed,
    /// Only what was synced.
    Synced,
    /// Names and sizes are there, the bytes that were not synced are zero.
    Zeros,
    /// Any part of what was not synced.
    Some,
}

impl Drive {
    /// The same start again.
    fn of_tree(_: &Path, d: &Drive) -> Drive {
        Drive {
            top: d.top.clone(),
            nodes: d.nodes.clone(),
            metas: d.metas.clone(),
            handles: d.handles.clone(),
        }
    }
    fn of(top: &Path) -> Drive {
        let mut d = Drive {
            top: top.to_str().unwrap().into(),
            nodes: vec![Node {
                dir: true,
                ..Node::default()
            }],
            metas: Vec::new(),
            handles: HashMap::new(),
        };
        for (path, data) in tree(top) {
            let (up, name) = path.rsplit_once('/').unwrap_or(("", &path));
            let parent = d.find(up).unwrap();
            let at = std::fs::metadata(top.join(&path)).unwrap().modified();
            d.nodes.push(Node {
                dir: data.is_none(),
                data: data.unwrap_or_default(),
                time: at
                    .ok()
                    .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                    .map(|t| t.as_secs()),
                ..Node::default()
            });
            let id = d.nodes.len() - 1;
            d.nodes[parent].now.insert(name.into(), id);
            d.nodes[parent].safe.insert(name.into(), id);
        }
        d
    }
    /// By its path below the top.
    fn find(&self, rel: &str) -> Option<usize> {
        rel.split('/')
            .filter(|c| !c.is_empty())
            .try_fold(0, |at, c| self.nodes[at].now.get(c).copied())
    }
    fn split<'a>(&self, abs: &'a str) -> (usize, &'a str) {
        let rel = abs[self.top.len()..].trim_start_matches('/');
        let (up, name) = rel.rsplit_once('/').unwrap_or(("", rel));
        (
            self.find(up)
                .unwrap_or_else(|| panic!("{abs}: its folder is not there")),
            name,
        )
    }
    fn at(&self, abs: &str) -> Option<usize> {
        self.find(abs[self.top.len()..].trim_start_matches('/'))
    }
    fn change(&mut self, changes: Vec<(usize, String, Option<usize>)>) {
        for (dir, name, to) in &changes {
            match to {
                Some(id) => self.nodes[*dir].now.insert(name.clone(), *id),
                None => self.nodes[*dir].now.remove(name),
            };
            let n = self.metas.len();
            if self.nodes[*dir].waiting.last() != Some(&n) {
                self.nodes[*dir].waiting.push(n);
            }
        }
        self.metas.push(Meta {
            changes,
            safe: false,
        });
    }
    fn new_node(&mut self, dir: bool) -> usize {
        self.nodes.push(Node {
            dir,
            ..Node::default()
        });
        self.nodes.len() - 1
    }
    fn step(&mut self, op: &Op) {
        match op {
            Op::Open { handle, made, path } => {
                if *made == 2 {
                    let (dir, name) = self.split(path);
                    let name = name.to_string();
                    let id = self.new_node(false);
                    self.change(vec![(dir, name, Some(id))]);
                }
                let Some(id) = self.at(path) else { return };
                if *made == 1 {
                    self.nodes[id].writes.push(Change::Size(0));
                }
                self.handles.insert(*handle, id);
            }
            Op::Write { handle, off, data } => {
                let id = self.handles[handle];
                self.nodes[id]
                    .writes
                    .push(Change::Write(*off, data.clone()));
            }
            Op::Size { handle, size } => {
                let id = self.handles[handle];
                self.nodes[id].writes.push(Change::Size(*size));
            }
            Op::Time { handle, at } => {
                let id = self.handles[handle];
                self.nodes[id].writes.push(Change::Time(*at));
            }
            Op::Sync { handle } => {
                let id = self.handles[handle];
                if self.nodes[id].dir {
                    for m in std::mem::take(&mut self.nodes[id].waiting) {
                        self.settle(m);
                    }
                } else {
                    let f = &mut self.nodes[id];
                    let w = std::mem::take(&mut f.writes);
                    w.iter().for_each(|c| c.to(&mut f.data, &mut f.time));
                }
            }
            Op::Rename { from, to } => {
                let Some(id) = self.at(from) else { return };
                let ((a, x), (b, y)) = (self.split(from), self.split(to));
                self.change(vec![(a, x.into(), None), (b, y.into(), Some(id))]);
            }
            Op::Remove { path } => {
                let (dir, name) = self.split(path);
                self.change(vec![(dir, name.into(), None)]);
            }
            Op::Mkdir { path } => {
                let id = self.new_node(true);
                let (dir, name) = self.split(path);
                self.change(vec![(dir, name.into(), Some(id))]);
            }
            Op::Done => {}
        }
    }
    fn settle(&mut self, m: usize) {
        if std::mem::replace(&mut self.metas[m].safe, true) {
            return;
        }
        for (dir, name, to) in self.metas[m].changes.clone() {
            match to {
                Some(id) => self.nodes[dir].safe.insert(name, id),
                None => self.nodes[dir].safe.remove(&name),
            };
        }
    }
    /// The drive after a cut now.
    fn cut(&self, how: Cut, rng: &mut Rng) -> (Tree, Times) {
        let mut names: Vec<BTreeMap<String, usize>> =
            self.nodes.iter().map(|n| n.safe.clone()).collect();
        // Of each folder's changes the first ones, up to some point: a drive writes them in order.
        let mut takes: Vec<bool> = vec![false; self.metas.len()];
        for n in &self.nodes {
            let upto = match how {
                Cut::Synced => 0,
                Cut::Killed | Cut::Zeros => n.waiting.len(),
                Cut::Some => rng.within(0, n.waiting.len() as u64 + 1) as usize,
            };
            n.waiting[..upto].iter().for_each(|m| takes[*m] = true);
        }
        for (m, take) in self.metas.iter().zip(takes) {
            if take && !m.safe {
                for (dir, name, to) in &m.changes {
                    match to {
                        Some(id) => names[*dir].insert(name.clone(), *id),
                        None => names[*dir].remove(name),
                    };
                }
            }
        }
        let (mut out, mut times) = (Tree::new(), Times::new());
        let mut todo = vec![(0usize, String::new())];
        while let Some((id, rel)) = todo.pop() {
            for (name, child) in &names[id] {
                let path = format!("{rel}{name}");
                let c = &self.nodes[*child];
                if c.dir {
                    todo.push((*child, format!("{path}/")));
                    out.insert(path, None);
                    continue;
                }
                let (mut data, mut time) = (c.data.clone(), c.time);
                for w in &c.writes {
                    match (how, w) {
                        (Cut::Synced, _) => {}
                        (Cut::Killed, w) => w.to(&mut data, &mut time),
                        (Cut::Zeros, Change::Write(off, d)) => {
                            let n = data.len().max(off + d.len());
                            data.resize(n, 0);
                            time = None;
                        }
                        (Cut::Zeros, w) => w.to(&mut data, &mut time),
                        (Cut::Some, Change::Write(off, d)) => match rng.within(0, 4) {
                            0 => {}
                            1 => Change::Write(
                                *off,
                                d[..rng.within(0, d.len() as u64 + 1) as usize].to_vec(),
                            )
                            .to(&mut data, &mut time),
                            2 => {
                                let n = data.len().max(off + d.len());
                                data.resize(n, 0);
                            }
                            _ => w.to(&mut data, &mut time),
                        },
                        (Cut::Some, w) => {
                            if !rng.one_in(3) {
                                w.to(&mut data, &mut time);
                            }
                        }
                    }
                }
                if let Some(at) = time {
                    times.insert(path.clone(), at);
                }
                out.insert(path, Some(data));
            }
        }
        (out, times)
    }
}

/// The dates of files that were given one (seconds since 1970); the others were written just now.
type Times = BTreeMap<String, u64>;

fn put(top: &Path, (t, times): &(Tree, Times)) {
    let _ = std::fs::remove_dir_all(top);
    std::fs::create_dir_all(top).unwrap();
    for (rel, data) in t {
        match data {
            None => std::fs::create_dir_all(top.join(rel)).unwrap(),
            Some(d) => std::fs::write(top.join(rel), d).unwrap(),
        }
    }
    for (rel, at) in times {
        let f = std::fs::File::options().write(true).open(top.join(rel));
        f.unwrap()
            .set_modified(UNIX_EPOCH + Duration::from_secs(*at))
            .unwrap();
    }
}

/// The part of `t` below `rel`, with paths from there.
fn below(t: &Tree, rel: &str) -> Tree {
    let head = format!("{rel}/");
    t.iter()
        .filter_map(|(p, d)| p.strip_prefix(&head).map(|p| (p.to_string(), d.clone())))
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_power_cut_at_any_point_loses_nothing_that_was_confirmed() {
    ava1_ctest::c_set_read_allowed(true);
    let secs = number("CUT_S", 20);
    let mut seed = number("CUT_SEED", u64::from(std::process::id()) * 7919 + 1);
    let only = std::env::var("CUT_KIND").ok();
    let each = number("CUT_EACH", 40);
    let d = dir("power");
    let disk = d.join("disk");
    let (me, mine) = paired_client(&d.join("peers"));
    let (t0, mut recordings, mut cuts) = (Instant::now(), 0u64, 0u64);
    let mut problems: Vec<String> = Vec::new();
    std::fs::create_dir_all(&disk).unwrap();
    while t0.elapsed() < Duration::from_secs(secs) && problems.len() < 10 {
        recordings += 1;
        seed = seed.wrapping_add(1);
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        for _ in 0..4 {
            rng.next();
        }
        let kinds = [
            Kind::UploadNew,
            Kind::UploadInto,
            Kind::UploadFile,
            Kind::Copy,
            Kind::CopyInto,
            Kind::Move,
        ];
        let kind = match &only {
            Some(k) => *kinds
                .iter()
                .find(|x| format!("{x:?}") == *k)
                .expect("CUT_KIND"),
            None => kinds[rng.within(0, kinds.len() as u64) as usize],
        };
        let on_console = matches!(kind, Kind::Copy | Kind::CopyInto | Kind::Move);
        let _ = std::fs::remove_dir_all(&disk);
        let _ = std::fs::remove_dir_all(d.join("pc"));
        std::fs::create_dir_all(disk.join("jobs")).unwrap();
        std::fs::create_dir_all(disk.join("to")).unwrap();
        let src = match kind {
            Kind::UploadFile => d.join("pc/one.bin"),
            _ if on_console => disk.join("from/data"),
            _ => d.join("pc/data"),
        };
        if kind == Kind::UploadFile {
            fill(&src, rng.within(0, 5 << 20) as usize, seed);
        } else {
            for i in 0..rng.within(1, 24) {
                let n = if rng.one_in(8) {
                    0
                } else {
                    rng.within(1, 30_000)
                };
                fill(
                    &src.join(format!("s{}/f{i:03}", i % 4)),
                    n as usize,
                    seed ^ i,
                );
            }
            for i in 0..rng.within(0, 3) {
                fill(
                    &src.join(format!("s{}/big{i}", i % 3)),
                    rng.within(300_000, 4 << 20) as usize,
                    seed ^ (i + 1000),
                );
            }
            std::fs::create_dir_all(src.join("empty")).unwrap();
        }
        let dest = disk.join(if kind == Kind::UploadFile {
            "to/one.bin"
        } else {
            "to/data"
        });
        let source = if kind == Kind::UploadFile {
            Tree::from([("one.bin".into(), std::fs::read(&src).ok())])
        } else {
            tree(&src)
        };
        // What must be below "to/" at the end, and what was there before.
        let place = |t: &Tree| -> Tree {
            if kind == Kind::UploadFile {
                return t.clone();
            }
            let mut out = Tree::from([("data".to_string(), None)]);
            out.extend(t.iter().map(|(p, d)| (format!("data/{p}"), d.clone())));
            out
        };
        let mut want = place(&source);
        if matches!(kind, Kind::UploadInto | Kind::CopyInto)
            || (kind == Kind::UploadFile && rng.one_in(2))
        {
            let olds: Vec<String> = source
                .iter()
                .filter(|(_, v)| v.is_some())
                .map(|(n, _)| n.clone())
                .collect();
            for n in olds.iter().step_by(3) {
                fill(
                    &if kind == Kind::UploadFile {
                        dest.clone()
                    } else {
                        dest.join(n)
                    },
                    2222,
                    seed ^ 78,
                );
            }
            if kind != Kind::UploadFile {
                fill(&dest.join("mine/keep.txt"), 5000, seed ^ 77);
                want.insert("data/mine".into(), None);
                want.insert(
                    "data/mine/keep.txt".into(),
                    std::fs::read(dest.join("mine/keep.txt")).ok(),
                );
            }
        }
        let before = tree(&disk.join("to"));
        let mut id = [0x9du8; 16];
        id[..8].copy_from_slice(&seed.to_le_bytes());
        let round = Round {
            kind,
            src: src.clone(),
            dest: dest.clone(),
            ejobs: d.join("ejobs"),
            id,
            flags: 0,
            sink: Arc::new(LocalSink::new(dest.clone(), false)),
        };
        // The recording: the job once from its beginning to its end, sometimes stopped and taken up in between.
        let mut drive = Drive::of(&disk);
        let log = d.join("record");
        let log_opts = LogOpts {
            sweep_age_ms: [200, 1500][rng.within(0, 2) as usize],
            ..if rng.one_in(4) {
                LogOpts::OFF
            } else {
                LogOpts::ON
            }
        };
        let mut srv = CServer::start_data_opts(
            SECRET,
            &d.join("peers"),
            &disk.join("jobs"),
            200,
            2000,
            2000,
            0,
            0,
            log_opts,
        );
        let (p, l) = (
            CString::new(disk.to_str().unwrap()).unwrap(),
            CString::new(log.to_str().unwrap()).unwrap(),
        );
        assert_eq!(unsafe { storm_record(p.as_ptr(), l.as_ptr()) }, 0);
        unsafe { storm_rate(SLOW_OP, 20_000, 3000) }; // threads against each other, a little
        let stop_after = rng
            .one_in(3)
            .then(|| Duration::from_millis(rng.within(30, 300)));
        if let Some(t) = stop_after {
            if let Ok(s) = connect(&srv.addr(), me.clone(), mine.clone(), "rust", calm()).await {
                let _ = tokio::time::timeout(t, attempt(&round, &s)).await;
                s.close().await;
            }
            if rng.one_in(2) {
                tokio::task::block_in_place(|| srv.restart_data());
            }
        }
        let mut answers = Vec::new();
        for _ in 0..200 {
            let Ok(s) = connect(&srv.addr(), me.clone(), mine.clone(), "rust", calm()).await else {
                continue;
            };
            let e = attempt(&round, &s).await;
            s.close().await;
            match e {
                End::Done => break,
                End::Failed(e) | End::Again(e) => answers.push(e),
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        unsafe { storm_note(1) };
        tokio::time::sleep(Duration::from_millis(
            [20, 600, 2500][rng.within(0, 3) as usize],
        ))
        .await; // files still settle
        unsafe { storm_rate(SLOW_OP, 0, 0) };
        tokio::task::block_in_place(|| srv.stop_data_only());
        unsafe { storm_record(std::ptr::null(), std::ptr::null()) };
        let lost = differences(&want, &tree(&disk.join("to")));
        let what = format!("CUT_SEED={} {kind:?} {log_opts:?}", seed.wrapping_sub(1));
        if !lost.is_empty() {
            problems.push(format!("{what}: without any cut: {lost:?}; {answers:?}"));
            eprintln!("CUT PROBLEM {}", problems.last().unwrap());
            tokio::task::block_in_place(|| srv.start_data_again());
            drop(srv);
            continue;
        }
        let ops = record_of(&log);
        let done_at = ops.iter().position(|o| matches!(o, Op::Done)).unwrap();
        // The model itself: with every step applied and nothing lost it is the drive as it is now.
        {
            let mut all = Drive::of_tree(&disk, &drive);
            ops.iter().for_each(|o| all.step(o));
            let (model, real) = (all.cut(Cut::Killed, &mut rng).0, tree(&disk));
            let off = differences(&real, &model);
            assert!(
                off.is_empty(),
                "{what}: the model is not the drive: {off:?}"
            );
        }
        // The cuts: at any step, more of them where something was synced or renamed than between two writes.
        let mut at: Vec<usize> = (0..each)
            .map(|_| rng.within(1, ops.len() as u64 + 1) as usize)
            .collect();
        let edges: Vec<usize> = ops
            .iter()
            .enumerate()
            .filter(|(_, o)| !matches!(o, Op::Write { .. } | Op::Open { made: 0, .. }))
            .map(|(i, _)| i + 1)
            .collect();
        at.extend((0..each).map(|_| edges[rng.within(0, edges.len() as u64) as usize]));
        at.sort_unstable();
        at.dedup();
        let mut upto = 0;
        for k in at {
            while upto < k {
                drive.step(&ops[upto]);
                upto += 1;
            }
            let how = [Cut::Killed, Cut::Synced, Cut::Zeros, Cut::Some, Cut::Some]
                [rng.within(0, 5) as usize];
            let state = drive.cut(how, &mut rng);
            put(&disk, &state);
            let state = state.0;
            cuts += 1;
            let mut wrong: Vec<String> = Vec::new();
            let there = below(&state, "to");
            // Moved files: whole at one of the two places, whatever happens next.
            if kind == Kind::Move {
                let old = below(&state, "from/data");
                for (n, data) in source.iter().filter(|(_, v)| v.is_some()) {
                    if old.get(n) != Some(data) && there.get(&format!("data/{n}")) != Some(data) {
                        let log = below(&state, "jobs").keys().any(|k| k.contains("/pack."));
                        wrong.push(format!("{n} is whole nowhere (a log: {log})"));
                    }
                }
            }
            tokio::task::block_in_place(|| srv.start_data_again());
            if k > done_at {
                // It was reported as done: it is there, at the latest when the node has gone through its log.
                let t = Instant::now();
                loop {
                    let gone = differences(&want, &tree(&disk.join("to")));
                    if gone.is_empty() {
                        break;
                    }
                    if t.elapsed() > Duration::from_secs(4) {
                        wrong.push(format!("reported as done, then {gone:?}"));
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            } else {
                // Files that were there before are the old or the new ones.
                for (n, old) in before.iter().filter(|(_, v)| v.is_some()) {
                    let is = there.get(n);
                    // A small file is written in place, with its bytes in the log; that is only right after the log was gone through.
                    let small = want[n].as_ref().is_some_and(|w| w.len() < 256 << 10);
                    if is != Some(old) && is != want.get(n) && !small {
                        wrong.push(format!("the old {n} is neither old nor new"));
                    }
                }
            }
            // The job goes on, or says that it had ended.
            let t = Instant::now();
            let mut last = String::new();
            loop {
                if t.elapsed() > Duration::from_secs(20) {
                    wrong.push(format!("it cannot be finished: {last}"));
                    break;
                }
                let Ok(s) = connect(&srv.addr(), me.clone(), mine.clone(), "rust", calm()).await
                else {
                    continue;
                };
                let e = tokio::time::timeout(Duration::from_secs(15), attempt(&round, &s)).await;
                s.close().await;
                match e {
                    Ok(End::Done) => break,
                    // A move that had copied everything and was deleting its source: a new job.copy finds the destination.
                    Ok(End::Failed(e) | End::Again(e)) => {
                        let is = tree(&disk.join("to"));
                        if on_console
                            && differences(&want, &is).is_empty()
                            && (e.contains("already exists")
                                || e.contains("cannot read")
                                || kind == Kind::Move)
                        {
                            break;
                        }
                        last = e;
                    }
                    Err(_) => last = "nothing for 15 s".into(),
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let t = Instant::now();
            loop {
                let end = differences(&want, &tree(&disk.join("to")));
                if end.is_empty() {
                    break;
                }
                if t.elapsed() > Duration::from_secs(4) {
                    wrong.push(format!("finished, but {end:?}"));
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            tokio::task::block_in_place(|| srv.stop_data_only());
            if !wrong.is_empty() {
                let near: Vec<String> = ops[k.saturating_sub(6)..k]
                    .iter()
                    .map(|o| short(o, &disk))
                    .collect();
                let text = format!("{what}: {how:?} after step {k} of {} (done at {done_at}): {wrong:?}\n   last steps: {near:?}", ops.len());
                eprintln!("CUT PROBLEM {text}");
                problems.push(text);
                if problems.len() >= 10 {
                    break;
                }
            }
        }
        tokio::task::block_in_place(|| srv.start_data_again());
        drop(srv);
    }
    eprintln!(
        "CUTS: {recordings} recordings, {cuts} cuts, {} problems",
        problems.len()
    );
    assert!(problems.is_empty(), "{} problems", problems.len());
}

const SLOW_OP: i32 = 19;

fn short(o: &Op, disk: &Path) -> String {
    let cut = |p: &str| p.replace(disk.to_str().unwrap(), "");
    match o {
        Op::Open { handle, made, path } => format!(
            "open#{handle} {} {}",
            ["", "empty", "new"][*made as usize],
            cut(path)
        ),
        Op::Write { handle, off, data } => format!("write#{handle} {off}+{}", data.len()),
        Op::Size { handle, size } => format!("size#{handle} {size}"),
        Op::Time { handle, .. } => format!("time#{handle}"),
        Op::Sync { handle } => format!("sync#{handle}"),
        Op::Rename { from, to } => format!("rename {} -> {}", cut(from), cut(to)),
        Op::Remove { path } => format!("remove {}", cut(path)),
        Op::Mkdir { path } => format!("mkdir {}", cut(path)),
        Op::Done => "DONE".into(),
    }
}
