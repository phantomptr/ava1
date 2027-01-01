//! A Rust job host: uploads into, and downloads from, one shared folder (engine↔engine,
//! and the tests). Which folders to share, and with whom, is left to the application.
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use crate::conn::Frame;
use crate::gen::{self, JobOpen, JobOpenAck};
use crate::journal::{self, Journal, State};
use crate::manifest;
use crate::recv::{receive_job, refuse_links, resume_job, LocalSink, RecvOptions};
use crate::router::{JobHost, JobLink};
use crate::send::{serve_download, SendOptions};
use crate::source::LocalSource;
use crate::wire::FrameMessage;

/// Serves uploads into `root/<JobOpen.root relative>` and downloads from it. A
/// `JobOpen.root` that escapes `root` (absolute, `..`, any non-normal component) is
/// refused with `ERR_PATH`. This is the engine↔engine host minus its policy and UI
/// (deferred).
pub struct FolderHost {
    /// The shared folder: every job's root is resolved inside it.
    pub root: PathBuf,
    /// Where uploads keep their job directories (journal, manifest, outboards; SPEC.md §14.3).
    pub jobs_dir: PathBuf,
}

/// `rel` inside `root`, or None when it would escape (absolute, `..`, any non-normal
/// component). SPEC.md §11.2 — checked before anything touches the filesystem.
fn inside(root: &Path, rel: &str) -> Option<PathBuf> {
    if rel.is_empty() {
        return Some(root.to_path_buf()); // check_path's documented exception: the root itself
    }
    // `check_path` splits on '/', but Windows treats '\\' as a separator too, so
    // "a\\..\\..\\x" would pass the check and `root.join` would let it escape the share
    // on a Windows host. A JobOpen.root is a peer-chosen console/engine path — a
    // backslash is never a legitimate component of one — so refuse it outright.
    if rel.contains('\\') {
        return None;
    }
    // `plain_relative` also refuses a drive letter or stream name ("C:/x", "a:b") on Windows, where
    // joining one replaces `root`.
    if manifest::check_path(rel).is_err() || !crate::recv::plain_relative(rel) {
        return None;
    }
    Some(root.join(rel))
}

/// The destinations uploads are writing to right now, in this process (SPEC.md §11.7).
static WRITING: Mutex<Vec<(PathBuf, [u8; 16])>> = Mutex::new(Vec::new());

/// One upload's entry in [`WRITING`], given up when its task ends.
struct Writing(PathBuf, [u8; 16]);

impl Writing {
    /// None when another job writes to `dest`, to a folder it is in, or below it. The same job may
    /// claim it again: a retry waits for the run it replaces (`recv::run`'s directory lock).
    fn claim(dest: &Path, job: [u8; 16]) -> Option<Self> {
        // Windows and macOS drives usually fold case: two spellings are one folder there.
        let key = if cfg!(any(windows, target_os = "macos")) {
            PathBuf::from(dest.to_string_lossy().to_lowercase())
        } else {
            dest.to_path_buf()
        };
        let mut w = WRITING.lock().unwrap();
        let taken =
            |(p, j): &(PathBuf, [u8; 16])| *j != job && (p.starts_with(&key) || key.starts_with(p));
        if w.iter().any(taken) {
            return None;
        }
        w.push((key.clone(), job));
        Some(Self(key, job))
    }
}

impl Drop for Writing {
    fn drop(&mut self) {
        let mut w = WRITING.lock().unwrap();
        if let Some(i) = w.iter().position(|(p, j)| *p == self.0 && *j == self.1) {
            w.swap_remove(i);
        }
    }
}

async fn refuse_open(link: &JobLink, status: u16, why: &str) {
    let _ = link
        .control
        .send(&JobOpenAck {
            job_id: link.job_id,
            status,
            credit: 0,
            staged: 0,
            workers: 0,
            message: Some(why.into()),
            run: link.run,
        })
        .await;
}

/// The folders a job's root leads through: with `JF_SINGLE_FILE` its last name is the file's, and the sink sees to that one.
fn folders_of(rel: &str, flags: u32) -> PathBuf {
    let rel = Path::new(rel);
    match rel.parent() {
        Some(up) if flags & gen::JF_SINGLE_FILE != 0 => up.to_path_buf(),
        _ => rel.to_path_buf(),
    }
}

/// File work, beside the runtime's own threads.
async fn aside<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> T {
    match tokio::task::spawn_blocking(work).await {
        Ok(t) => t,
        Err(e) => std::panic::resume_unwind(e.into_panic()),
    }
}

impl JobHost for FolderHost {
    fn accept(&self, mut link: JobLink, first: Frame, peer: [u8; 32]) {
        let (root, jobs) = (self.root.clone(), self.jobs_dir.clone());
        tokio::spawn(async move {
            if first.ty == gen::Resume::TYPE {
                if let Ok(r) = first.decode::<gen::Resume>() {
                    answer_resume(&mut link, r, &root, &jobs, peer).await;
                }
                return; // a malformed Resume is dropped like any malformed frame
            }
            let Ok(open) = first.decode::<JobOpen>() else {
                return; // a malformed open: nothing this host serves
            };
            let Some(path) = inside(&root, &open.root) else {
                return refuse_open(&link, gen::ERR_PATH, "outside the shared folder").await;
            };
            if crate::recv::refuse_unknown_flags(&mut link, &open).await {
                return;
            }
            // The names are plain, but a link in the share may lead out of it (SECURITY.md). File work goes beside the
            // runtime, which has the heartbeats: a drive may sleep.
            let (share, rel) = (root.clone(), folders_of(&open.root, open.flags));
            let links = aside(move || refuse_links(&share, &rel, &mut HashSet::new())).await;
            if let (gen::JOB_UPLOAD, Err(e)) = (open.kind, links) {
                return refuse_open(&link, gen::ERR_PATH, &e.to_string()).await;
            }
            match open.kind {
                gen::JOB_UPLOAD => {
                    let single = open.flags & gen::JF_SINGLE_FILE != 0;
                    // Its part file would be written beside the folder: outside the share, for the share itself.
                    if single && (open.root.is_empty() || path.is_dir()) {
                        let why = "a folder is there, not a file";
                        return refuse_open(&link, gen::ERR_PROTOCOL, why).await;
                    }
                    let (jobs2, job) = (jobs.clone(), open.job_id);
                    match aside(move || bind_peer(&jobs2, &job, &peer)).await {
                        Ok(true) => {}
                        Ok(false) => {
                            let why = "this job belongs to another device";
                            return refuse_open(&link, gen::ERR_UNKNOWN_JOB, why).await;
                        }
                        Err(e) => {
                            let why = format!("the job's folder cannot be written: {e}");
                            return refuse_open(&link, gen::ERR_IO, &why).await;
                        }
                    }
                    let Some(_writing) = Writing::claim(&path, open.job_id) else {
                        let why = "another transfer is writing to this destination";
                        return refuse_open(&link, gen::ERR_BUSY, why).await;
                    };
                    // A parked job is not in WRITING, and its unfinished folder may be the one this job would use.
                    if !single && !path.exists() {
                        let (jobs2, me) =
                            (jobs.clone(), crate::journal::job_dir(&jobs, &open.job_id));
                        let dest = path.clone();
                        let why = match aside(move || make_room(&jobs2, &me, &dest, &peer)).await {
                            Ok(true) => None,
                            Ok(false) => {
                                Some("an unfinished upload of another device still has files there")
                            }
                            _ => Some(
                                "the record of another upload cannot be used right now; try again",
                            ),
                        };
                        if let Some(why) = why {
                            return refuse_open(&link, gen::ERR_BUSY, why).await;
                        }
                    }
                    let sink = Arc::new(LocalSink::new(path, single));
                    let o = RecvOptions {
                        credit: 64 << 20,
                        flags: open.flags, // Q4: the journal's Open records the job's flags
                        jobs_dir: jobs,
                        ordered: open.flags & gen::JF_ORDERED != 0,
                        progress: Arc::default(),
                        cancel: Arc::default(),
                        progress_deadline: None,
                    };
                    let _ = receive_job(&mut link, open, sink, o).await;
                }
                gen::JOB_DOWNLOAD => {
                    // The peer-chosen root was checked above: walk/single emit
                    // only checked paths, so nothing peer-chosen reaches LocalSource
                    // unvalidated.
                    if open.flags & gen::JF_SINGLE_FILE != 0 && path.is_dir() {
                        let why = "a folder is there, not a file";
                        return refuse_open(&link, gen::ERR_PROTOCOL, why).await;
                    }
                    let listed = aside(move || {
                        if path.is_dir() {
                            let s = LocalSource::new(path);
                            return manifest::walk(&s, &|_: &str| false).map(|m| (m, s));
                        }
                        let s =
                            LocalSource::new(path.parent().unwrap_or(Path::new("/")).to_path_buf());
                        let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
                        manifest::single(&s, name).map(|m| (m, s))
                    });
                    let (m, src) = match listed.await {
                        Ok(got) => got,
                        // The walk failed (a changed or unreadable source): refuse before
                        // any pages, so the opener's read_manifest ends instead of hanging.
                        Err(e) => {
                            let why = format!("the source cannot be read: {e}");
                            return refuse_open(&link, gen::ERR_IO, &why).await;
                        }
                    };
                    let mut o = SendOptions::upload("");
                    o.flags = open.flags;
                    let _ = serve_download(&mut link, open, Arc::new(m), Arc::new(src), o).await;
                }
                _ => {}
            }
        });
    }
}

/// The key of the peer that opened a job, kept beside its journal (SPEC.md §11.1: only that
/// key may resume it). Written once, when the job directory first exists.
const PEER_FILE: &str = "peer";

/// False when the job is another key's. A file that is no key (cut short by a full drive or a power cut)
/// names nobody. Written whole or not at all.
fn bind_peer(jobs: &Path, job: &[u8; 16], peer: &[u8; 32]) -> std::io::Result<bool> {
    let dir = journal::job_dir(jobs, job);
    let file = dir.join(PEER_FILE);
    match std::fs::read(&file) {
        Ok(owner) if owner.len() == peer.len() => return Ok(owner.as_slice() == peer),
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    std::fs::create_dir_all(&dir)?;
    // A name of its own: another open of this job may be at this at the same moment (a retry).
    let tmp = crate::fslock::TmpGuard::new(crate::fslock::unique_tmp(&file));
    let mut f = std::fs::File::create(tmp.path())?;
    std::io::Write::write_all(&mut f, peer)?;
    f.sync_all()?;
    drop(f);
    tmp.place(&file)?;
    Ok(true)
}

/// A new folder for `peer`'s job `me`: what its own earlier uploads, which it never finished, left in the unfinished folder of
/// `dest` goes. (It began a new one, and this node has no `job.discard` to ask it to.) `false`: another device has files there.
fn make_room(jobs: &Path, me: &Path, dest: &Path, peer: &[u8; 32]) -> std::io::Result<bool> {
    let there = crate::claim::unfinished_there(jobs, me, dest)?;
    let own = |d: &PathBuf| std::fs::read(d.join(PEER_FILE)).is_ok_and(|p| p.as_slice() == peer);
    if !there.iter().all(own) {
        return Ok(false);
    }
    for d in &there {
        crate::recv::drop_job(d, dest)?;
    }
    Ok(true)
}

/// SPEC.md §11.5: `Resume` for a parked upload of this peer whose stored manifest hashes to
/// `manifest_hash` continues the job (its `JobMap` goes out and data follows); anything else —
/// no journal, another peer's job, another manifest, a root outside the share — is
/// `JobMap{status = ERR_UNKNOWN_JOB}` (the two causes are not told apart), and the sender
/// falls back to `JobOpen`.
///
/// The parked upload's journal carries `JnlOpen.kind = JOB_DOWNLOAD`: the Rust receiver records
/// every job it receives that way (this node takes the bytes), whichever side opened it, and its
/// replay (`recv::run`) keeps only such a journal, so any other kind would be started over.
/// (The C node records the kind of the `JobOpen` it received, `JOB_UPLOAD`; neither side
/// resumes the other's journals.)
async fn answer_resume(
    link: &mut JobLink,
    r: gen::Resume,
    root: &Path,
    jobs: &Path,
    peer: [u8; 32],
) {
    let dir = journal::job_dir(jobs, &r.job_id);
    let (root, want) = (root.to_path_buf(), r.manifest_hash);
    let known = aside(move || {
        if std::fs::read(dir.join(PEER_FILE)).ok()?.as_slice() != peer {
            return None;
        }
        let m = journal::read_manifest(&dir).ok()?;
        if m.hash() != want {
            return None;
        }
        let recs = Journal::read(&dir).ok()?; // the run it replaces may still be writing it
        let mut st = State::default();
        for rec in &recs {
            st.apply(rec);
        }
        let jo = st.open?;
        if jo.kind != gen::JOB_DOWNLOAD || jo.manifest_hash != want {
            return None;
        }
        let dest = PathBuf::from(&jo.root);
        let rel = folders_of(dest.strip_prefix(&root).ok()?.to_str()?, jo.flags);
        refuse_links(&root, &rel, &mut HashSet::new()).ok()?;
        Some((m, jo, dest))
    })
    .await;
    let Some((m, jo, dest)) = known else {
        let _ = link
            .control
            .send(&gen::JobMap {
                job_id: r.job_id,
                status: gen::ERR_UNKNOWN_JOB,
                last: 1,
                done: vec![],
                partial: vec![],
                message: None,
                held: None,
            })
            .await;
        return;
    };
    let Some(_writing) = Writing::claim(&dest, r.job_id) else {
        let _ = link
            .control
            .send(&gen::JobMap {
                job_id: r.job_id,
                status: gen::ERR_BUSY,
                last: 1,
                message: Some("another transfer is writing to this destination".into()),
                ..Default::default()
            })
            .await;
        return;
    };
    let single = jo.flags & gen::JF_SINGLE_FILE != 0;
    let o = RecvOptions {
        credit: 64 << 20,
        flags: jo.flags,
        jobs_dir: jobs.to_path_buf(),
        ordered: jo.flags & gen::JF_ORDERED != 0,
        progress: Arc::default(),
        cancel: Arc::default(),
        progress_deadline: None,
    };
    let _ = resume_job(link, m, Arc::new(LocalSink::new(dest, single)), o).await;
}
