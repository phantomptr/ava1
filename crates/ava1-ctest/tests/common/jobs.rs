//! What `storm.rs` and `power_cut.rs` share: one job of any kind against the C node, and trees to compare.
#![allow(dead_code)]
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use ava1::gen::{self, JobCopy, JobRef, Status};
use ava1::manifest;
use ava1::recv::{download_job, LocalSink, RecvOptions};
use ava1::send::{send_job, SendOptions};
use ava1::session::Session;
use ava1::source::LocalSource;
use ava1::wire::Message;

/// Every file with its bytes and every folder (None), by its path below the top.
pub type Tree = BTreeMap<String, Option<Vec<u8>>>;

pub struct Rng(pub u64);
impl Rng {
    pub fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    pub fn within(&mut self, from: u64, to: u64) -> u64 {
        from + (self.next() >> 7) % (to - from)
    }
    pub fn one_in(&mut self, n: u64) -> bool {
        self.within(0, n) == 0
    }
}

pub fn number(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

pub fn fill(p: &Path, n: usize, seed: u64) {
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    let mut r = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut v = Vec::with_capacity(n + 8);
    while v.len() < n {
        v.extend_from_slice(&r.next().to_le_bytes());
    }
    v.truncate(n);
    std::fs::write(p, v).unwrap();
}

/// Every file with its bytes and every folder (None) below `d`.
pub fn tree(d: &Path) -> Tree {
    fn go(d: &Path, rel: &str, out: &mut Tree) {
        let Ok(rd) = std::fs::read_dir(d) else { return };
        for e in rd.flatten() {
            let name = format!("{rel}{}", e.file_name().to_string_lossy());
            if e.file_type().unwrap().is_dir() {
                out.insert(name.clone(), None);
                go(&e.path(), &format!("{name}/"), out);
            } else {
                out.insert(name, std::fs::read(e.path()).ok());
            }
        }
    }
    let mut out = Tree::new();
    go(d, "", &mut out);
    out
}

/// What `want` has that `is` has not, and the other way round; empty when equal.
pub fn differences(want: &Tree, is: &Tree) -> Vec<String> {
    let mut d = Vec::new();
    for (n, w) in want {
        match is.get(n) {
            None => d.push(format!("{n} is missing")),
            Some(i) if i != w => {
                let (wl, il) = (w.as_ref().map(Vec::len), i.as_ref().map(Vec::len));
                d.push(format!("{n} is wrong ({il:?} of {wl:?} bytes)"));
            }
            _ => {}
        }
    }
    d.extend(
        is.keys()
            .filter(|n| !want.contains_key(*n))
            .map(|n| format!("{n} should not be there")),
    );
    d.truncate(12);
    d
}

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Kind {
    UploadNew,
    UploadInto,
    UploadFile,
    Download,
    Copy,
    CopyInto,
    Move,
}
pub const KINDS: [Kind; 7] = [
    Kind::UploadNew,
    Kind::UploadInto,
    Kind::UploadFile,
    Kind::Download,
    Kind::Copy,
    Kind::CopyInto,
    Kind::Move,
];

pub struct Round {
    pub kind: Kind,
    pub src: PathBuf,
    pub dest: PathBuf,
    pub ejobs: PathBuf,
    pub id: [u8; 16],
    pub flags: u32,
    pub sink: Arc<LocalSink>,
}

pub enum End {
    Done,
    /// A copy that the console ended as failed.
    Failed(String),
    /// Try again.
    Again(String),
}

pub async fn rpc_ref(s: &Session, method: u16, id: [u8; 16]) -> Result<(u16, Vec<u8>), String> {
    let r = s
        .rpc(method, &JobRef { job_id: id }.to_bytes().unwrap())
        .await
        .map_err(|e| e.to_string())?;
    Ok((r.status, r.body.to_vec()))
}

pub async fn attempt(r: &Round, s: &Session) -> End {
    match r.kind {
        Kind::UploadNew | Kind::UploadInto | Kind::UploadFile => {
            let single = r.kind == Kind::UploadFile;
            let base = if single {
                r.src.parent().unwrap()
            } else {
                &r.src
            };
            let source = LocalSource::new(base.to_path_buf());
            let m = if single {
                manifest::single(&source, r.src.file_name().unwrap().to_str().unwrap()).unwrap()
            } else {
                manifest::walk(&source, &|_: &str| false).unwrap()
            };
            let mut o = SendOptions::upload(r.dest.to_str().unwrap());
            o.flags = r.flags | if single { gen::JF_SINGLE_FILE } else { 0 };
            let mut link = s.job(r.id);
            match send_job(&mut link, Arc::new(m), Arc::new(source), o).await {
                Ok(d) if d.status == 0 => End::Done,
                Ok(d) => End::Again(format!("ended ({}): {:?}", d.status, d.message)),
                Err(e) => End::Again(e.to_string()),
            }
        }
        Kind::Download => {
            let o = RecvOptions {
                credit: 64 << 20,
                flags: 0,
                jobs_dir: r.ejobs.clone(),
                ordered: false,
                progress: Arc::default(),
                cancel: Arc::default(),
                progress_deadline: None,
            };
            let mut link = s.job(r.id);
            match download_job(&mut link, r.src.to_str().unwrap(), 0, r.sink.clone(), o).await {
                Ok(_) => End::Done,
                Err(e) => End::Again(e.to_string()),
            }
        }
        Kind::Copy | Kind::CopyInto | Kind::Move => {
            let body = JobCopy {
                job_id: r.id,
                src: r.src.to_str().unwrap().into(),
                dest: r.dest.to_str().unwrap().into(),
                flags: match r.kind {
                    Kind::Move => gen::JF_MOVE,
                    Kind::CopyInto => gen::JF_OVERWRITE,
                    _ => 0,
                },
            };
            let a = match s.rpc(gen::METHOD_JOB_COPY, &body.to_bytes().unwrap()).await {
                Ok(a) => a,
                Err(e) => return End::Again(format!("job.copy: {e}")),
            };
            if a.status != 0 {
                return End::Again(format!(
                    "job.copy ({}): {}",
                    a.status,
                    String::from_utf8_lossy(&a.body)
                ));
            }
            loop {
                match rpc_ref(s, gen::METHOD_JOB_STATUS, r.id).await {
                    Ok((0, b)) => {
                        let st = Status::decode(&b).unwrap();
                        match st.state.unwrap_or(0) {
                            1 => return End::Done,
                            2 => return End::Failed(format!("({:?}) {:?}", st.code, st.current)),
                            _ => {}
                        }
                    }
                    Ok((c, b)) => {
                        return End::Again(format!(
                            "job.status ({c}) {}",
                            String::from_utf8_lossy(&b)
                        ))
                    }
                    Err(e) => return End::Again(format!("job.status: {e}")),
                }
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        }
    }
}
