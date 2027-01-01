//! The receiver on an engine (SPEC.md §12–§15): downloads, relays, the folder host.
//!
//! The Rust mirror of the payload's C receiver (ava1_recv.c, ava1_apply.c), simplified
//! by a normal OS underneath: blocking writes on `spawn_blocking`, one sync batch every
//! 250 ms run on a task of its own — the run loop keeps draining its inbox and answering
//! the peer while the batch's fsyncs run — the same journal (SPEC.md §14)
//! and outboards, the same on-disk layout. (The formats are shared, the journals are not:
//! each side resumes only the jobs it journaled itself; see `run_loop`.)
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::gen::{
    self, Bundle, Chunk, Credit, Durable, FileRange, FileRoot, JnlBatch, JnlOpen, JobCancel,
    JobDone, JobOpen, JobOpenAck, ManifestEnd, ManifestPage, Received, RootItem,
};
use crate::journal::{self, Journal, Record, State};
use crate::manifest::{self, Manifest};
use crate::packlog::{Loc, LoggedGroup, PackLog, PackOpts};
use crate::ranges::{runs, Need, RangeSet};
use crate::router::{ConnTx, Inbound, JobLink};
use crate::send::{next_ctl, Progress, SendError, RECEIVER_SILENT_FATAL};
use crate::verify::{self, Outboard, GROUP};
use crate::wire::FrameMessage;

/// The time a file has at the sender, if it has one.
fn mtime_of(e: &manifest::Entry) -> Option<std::time::SystemTime> {
    let at = e.mtime as i64; // a time before 1970 comes as the C node casts it
    let far = Duration::from_secs(at.unsigned_abs());
    match at {
        0 => None,
        1.. => std::time::UNIX_EPOCH.checked_add(far),
        _ => std::time::UNIX_EPOCH.checked_sub(far),
    }
}

/// Where a received job's bytes land. One implementation today (`LocalSink`); a relay
/// and the zip sink implement their own.
///
/// A sink that wraps another must forward **every** method, the ones with a default too: a
/// default answers for a sink that keeps nothing (`missing` misses no file, `discard_staged`
/// removes none, `recover_log` finds none), so one left out compiles and silently turns that
/// part of the inner sink off. Look for new ones at each update of this crate.
pub trait Sink: Send + Sync {
    /// Called once per attempt with the manifest, before any data (create directories, decide staging).
    /// A sink used for several attempts of a job forgets here what it still has open: the manifest may be
    /// another one, and the files of the attempt before may be gone.
    fn prepare(&self, m: &Manifest) -> io::Result<()>;
    /// The checks of `m` that need nothing from the disk, run before anything of the job is
    /// written (its journal and stored manifest included): a manifest this sink refuses leaves
    /// no trace. `prepare` runs them again. The default refuses nothing.
    fn check(&self, _m: &Manifest) -> io::Result<()> {
        Ok(())
    }
    /// Bytes of a large file at `off` (group-aligned, whole groups unless it ends the file).
    fn write_at(&self, id: u32, off: u64, data: &[u8]) -> io::Result<()>;
    /// A whole small file (its root was checked when it arrived).
    fn write_whole(&self, id: u32, data: &[u8]) -> io::Result<()>;
    /// `write_whole` when the caller already holds the file's BLAKE3 root (the pack log records it
    /// and need not hash the bytes again).
    fn write_whole_root(&self, id: u32, _root: &[u8; 32], data: &[u8]) -> io::Result<()> {
        self.write_whole(id, data)
    }
    /// Durability: the bytes of every file in `ids` must reach the disk before the return.
    fn sync(&self, ids: &[u32]) -> io::Result<()>;
    /// Durable-by-log (SPEC.md §15.7): turns the pack log on in the job directory `dir`. Called
    /// once, before any data. A sink with no log ignores it.
    fn enable_log(&self, _dir: &Path) {}
    /// One batch's durability: the large files `large` as in `sync`, and for the small files
    /// `small` either the same (an empty answer) or, with the log on, one fsync of the log and one
    /// group per pack segment the batch's records sit in, for the journal's pack extension.
    fn sync_batch(&self, small: &[u32], large: &[u32]) -> io::Result<Vec<LoggedGroup>> {
        let all: Vec<u32> = small.iter().chain(large).copied().collect();
        self.sync(&all)?;
        Ok(Vec::new())
    }
    /// The batch's records are in the journal: its files are done and wait for the sweep.
    fn batch_journaled(&self, _groups: &[LoggedGroup]) {}
    /// Files done but not yet durable in place.
    fn unswept(&self) -> usize {
        0
    }
    /// The unswept cap is reached: the next batch sweeps everything.
    fn log_pressure(&self) -> bool {
        false
    }
    /// Makes the logged files that are due (every one when `force`) durable in place; their ids.
    fn sweep(&self, _force: bool) -> io::Result<Vec<u32>> {
        Ok(Vec::new())
    }
    /// The `JnlSweep` for `ids` is durable: they stop holding their pack segments.
    fn sweep_journaled(&self, _ids: &[u32]) {}
    /// Crash recovery: re-makes the files `st` calls unswept from the pack and queues them for the
    /// sweep. Returns the files whose record could not be found (they are reset and resent).
    fn recover_log(&self, _st: &State) -> io::Result<Vec<u32>> {
        Ok(Vec::new())
    }
    /// Nothing is unswept: removes the pack files.
    fn log_cleanup(&self) {}
    /// A resume: the files of `done` (the journal calls them finished) that are no longer there,
    /// because someone deleted them since. They are sent again. A file that is there counts,
    /// whatever it holds now: it is its owner's to change. In a staged tree, which is the job's alone
    /// until its rename, one of the wrong size is missing too, and it is asked once more before
    /// `finish`: what is missing then ends the job with an error. The default misses none.
    fn missing(&self, _done: &BTreeSet<u32>) -> Vec<u32> {
        Vec::new()
    }
    /// The resume check's read (SPEC.md §13.4).
    fn read_at(&self, id: u32, off: u64, buf: &mut [u8]) -> io::Result<usize>;
    /// Whether the unfinished file `id` was last written to by this run of the program, through a sink of this
    /// kind. Then a resume does not read again what this run has already checked of it. The default says no: all
    /// of it is read, which on a large file takes minutes at every reconnect. A sink that passes its calls on to a
    /// [`LocalSink`] should pass this one on too.
    ///
    /// [`LocalSink`] goes by the file's times of last write and last change, its size and which file it is. A drive
    /// with coarse times (exFAT: up to 2 s) hides a change of the same size made right after this run's last write.
    fn untouched(&self, _id: u32) -> bool {
        false
    }
    /// A relay keeps no durable bytes. Its need hint comes from the destination
    /// receiver, which verifies the complete file; this receiver only forwards.
    fn transient_relay(&self) -> bool {
        false
    }
    /// A complete file: part → final, same directory.
    fn commit(&self, id: u32) -> io::Result<()>;
    /// Every file of `ids` has been committed (renamed into place): makes the new names durable
    /// (their directories fsynced) before the journal record that calls them done.
    /// A sink with no directories ignores it.
    fn sync_committed(&self, _ids: &[u32]) -> io::Result<()> {
        Ok(())
    }
    /// The whole job: staging → final.
    fn finish(&self) -> io::Result<()>;
    /// What the journal's Open records (SPEC.md §14): (destination root, staged). `None`
    /// for a sink with nothing resumable on disk. LocalSink returns the C receiver's rule
    /// (`staged = !single_file && !root.exists()`).
    fn resume_key(&self) -> Option<(String, bool)> {
        None
    }
    /// The job starts over (its manifest changed) and what an earlier run staged is this job's alone: it
    /// goes, or the final rename would deliver files the new manifest does not have. Before `prepare`.
    ///
    /// The receiver calls it only for what a journal of this job names. An application that starts a new job
    /// where an earlier one, whose job directory is gone, may have left `<root>.ava-part` calls it itself,
    /// before the job: otherwise those files end up in the finished folder.
    fn discard_staged(&self) -> io::Result<()> {
        Ok(())
    }
    /// A resume, before `prepare`: `journaled` is the staging decision the journal's Open
    /// recorded, `all_done` whether the journal calls every file done. The sink settles its
    /// own decision (taken when it was built, possibly before an earlier run's final rename)
    /// on the journal's, so a job is staged, or not, the same way on every run of it.
    fn resume_staged(&self, _journaled: bool, _all_done: bool) {}
    /// Called once per run, after `prepare` and the §13.4 re-check and before the map goes
    /// out, with what the journal says is durable: the finished files and the partial
    /// files' ranges. A sink whose bytes live in one ordered stream (the Stored zip) cuts
    /// that stream back to exactly this state here, so what the sender is told matches
    /// what the sink holds. An `Err` means the sink cannot honour it: the receiver drops
    /// the journal, starts the job over and calls this again with nothing durable (which
    /// must then succeed). Not called for a relay (it keeps no durable bytes).
    fn position(
        &self,
        _done: &BTreeSet<u32>,
        _partial: &BTreeMap<u32, RangeSet>,
    ) -> io::Result<()> {
        Ok(())
    }
}

/// The file at `p` was changed after its record was logged (`logged`, the log's last write): by the user, or
/// by a newer transfer to the same place, and is not ours to write over (SPEC.md §15.7). A file a crash
/// damaged was last touched before that, whatever its bytes are now. 2 s: exFAT counts in steps of two.
/// `ours`: the time this receiver gives the file. One that still has it was not changed, whatever the clock of
/// the drive it is on says (a network folder has a clock of its own).
fn changed_since(
    p: &Path,
    logged: Option<std::time::SystemTime>,
    ours: Option<std::time::SystemTime>,
) -> bool {
    let (Some(logged), Ok(md)) = (logged, std::fs::symlink_metadata(p)) else {
        return false;
    };
    if !md.is_file() {
        return false;
    }
    if let (Some(ours), Ok(is)) = (ours, md.modified()) {
        let apart = is.duration_since(ours).unwrap_or_else(|e| e.duration());
        if apart < Duration::from_secs(2) {
            return false;
        }
    }
    let after = |t: std::time::SystemTime| {
        t.duration_since(logged)
            .is_ok_and(|d| d > Duration::from_secs(2))
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let changed = u64::try_from(md.ctime()).unwrap_or(0);
        if after(std::time::UNIX_EPOCH + Duration::from_secs(changed)) {
            return true;
        }
    }
    md.modified().is_ok_and(after)
}

/// The root of a file of at most one group, as the sink now holds it. A zero-length file is the
/// empty root with nothing to read back: no sink is asked to read a file that has no bytes (a
/// zip sink cannot, and a local one would look for a part file that never existed).
fn one_group_root(sink: &dyn Sink, id: u32, size: u64) -> Option<[u8; 32]> {
    if size == 0 {
        return Some(*blake3::hash(&[]).as_bytes());
    }
    let mut buf = vec![0u8; size as usize];
    sink.read_at(id, 0, &mut buf)
        .ok()
        .map(|_| *blake3::hash(&buf).as_bytes())
}

/// Whether a `LocalSink` takes the durable-by-log path unless told otherwise. The environment decides
/// (`AVA1_LOG_SMALL=1` / `0`); with no setting it is on everywhere but macOS, where a plain
/// fsync never reaches the drive (one `F_FULLFSYNC` per batch already covers the files) so the log
/// only adds a second write: measured on loopback, 2,000 tiny files download at ~2,300 files/s with
/// the log against ~2,900 without. The log is for drives where a per-file fsync costs (the console's,
/// Linux and Windows disks).
fn log_small_default() -> bool {
    match std::env::var("AVA1_LOG_SMALL") {
        Ok(v) => v != "0",
        Err(_) => !cfg!(target_vendor = "apple"),
    }
}

/// Files under `root` on this computer: new folders staged in `<root>.ava-part`, large
/// files through `<name>.ava-part`, one rename each at the end.
pub struct LocalSink {
    root: PathBuf,
    single: bool,
    /// The staging decision, taken once at construction — the C receiver's rule
    /// (`staged = !single_file && !root.exists()`, ava1_recv.c:380-430). It is stable
    /// across a crash because the only transition is the atomic part→final rename, so
    /// `root absent ⟺ part present` on every run. A resume settles it on the
    /// journal's (`resume_staged`).
    staged: AtomicBool,
    st: Mutex<LocalState>,
    /// Durable-by-log: whether small files go through the pack log (default on; the environment's
    /// `AVA1_LOG_SMALL=0` keeps the per-file fsync path), its options, and the log itself
    /// once `enable_log` has set it up.
    log: bool,
    pack_opts: PackOpts,
    pack: Mutex<Option<PackLog>>,
    /// The job directory, from `enable_log`: whose bytes this sink writes.
    job: Mutex<PathBuf>,
    /// Test seam: runs inside `commit` after the state lock is released, where the fsync and the
    /// rename happen.
    #[cfg(test)]
    commit_hook: Mutex<Option<CommitHook>>,
}

#[cfg(test)]
type CommitHook = Box<dyn Fn(u32) + Send + Sync>;

#[derive(Default)]
struct LocalState {
    m: Option<Arc<Manifest>>,
    open: HashMap<u32, std::fs::File>,
    /// Final paths whose commit (fsync + rename) is running with the lock released: a second
    /// commit of the same path is refused instead of racing the first.
    committing: BTreeSet<PathBuf>,
    /// Large files that have bytes in their part files.
    begun: HashSet<u32>,
}

/// An unfinished file this run of the program has written to ([`Sink::untouched`]).
struct Written {
    part: PathBuf,
    /// Which file has that name: its inode number, elsewhere the time it was made.
    is: Option<u128>,
    /// This run's last write. `None`: another file took the name in between, so what was written before is not in it.
    last: Option<PartState>,
    /// The job (its directory) that wrote it last. To another one it is a file somebody else has written to.
    job: PathBuf,
}

/// The time of last write, of last change (Unix; it moves also when somebody sets the first one back), and the size.
/// Of one file that is only written to, a later state is the greater one.
type PartState = (std::time::SystemTime, (i64, i64), u64);

fn part_state(m: &std::fs::Metadata) -> Option<PartState> {
    #[cfg(unix)]
    let changed = {
        use std::os::unix::fs::MetadataExt;
        (m.ctime(), m.ctime_nsec())
    };
    #[cfg(not(unix))]
    let changed = (0, 0);
    Some((m.modified().ok()?, changed, m.len()))
}

/// The latest last.
static WRITTEN: Mutex<VecDeque<Written>> = Mutex::new(VecDeque::new());
/// Ranges of unfinished files that this run has checked, written or read back, by job directory and file id.
static CHECKED: Mutex<VecDeque<(PathBuf, u32, RangeSet)>> = Mutex::new(VecDeque::new());
/// So many files of each are remembered, and none smaller than this many groups: it is read soon enough.
const REMEMBERED: usize = 64;
const REMEMBERED_GROUPS_MIN: u64 = 8;

fn which_file(m: &std::fs::Metadata) -> Option<u128> {
    #[cfg(unix)]
    return Some(u128::from(std::os::unix::fs::MetadataExt::ino(m)));
    #[cfg(not(unix))]
    m.created()
        .ok()?
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .map(|d| d.as_nanos())
}

/// This run has just written to the file at `p`. Of two writes at the same time the later counts.
fn note_written(p: &Path, f: &std::fs::File, job: &Path) {
    let Ok(m) = f.metadata() else {
        return;
    };
    let mut new = Written {
        part: p.into(),
        is: which_file(&m),
        last: part_state(&m),
        job: job.into(),
    };
    let mut w = WRITTEN.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(old) = w.iter().position(|e| e.part == p).and_then(|i| w.remove(i)) {
        new.last = match (old.last, new.last) {
            // Another job's until now: what this one had in it before is to be read again.
            _ if old.job != new.job => None,
            (Some(a), Some(b)) if old.is == new.is => Some(a.max(b)),
            _ => None,
        };
    }
    w.push_back(new);
    while w.len() > REMEMBERED {
        w.pop_front();
    }
}

/// What is in `r` of file `id` has been checked by this run.
fn note_checked(dir: &Path, id: u32, r: impl IntoIterator<Item = (u64, u64)>) {
    let mut c = CHECKED.lock().unwrap_or_else(|e| e.into_inner());
    let mut set = match c.iter().position(|(d, i, _)| d == dir && *i == id) {
        Some(i) => c.remove(i).map(|(_, _, s)| s).unwrap_or_default(),
        None => RangeSet::new(),
    };
    for (s, e) in r {
        set.insert(s, e);
    }
    c.push_back((dir.into(), id, set));
    while c.len() > REMEMBERED {
        c.pop_front();
    }
}

/// What a resume need not read again of file `id`: checked by this run, and nobody else has written to it since.
fn checked_before(sink: &dyn Sink, dir: &Path, id: u32) -> RangeSet {
    if !sink.untouched(id) {
        return RangeSet::new();
    }
    let c = CHECKED.lock().unwrap_or_else(|e| e.into_inner());
    c.iter()
        .find(|(d, i, _)| d == dir && *i == id)
        .map_or_else(RangeSet::new, |(_, _, s)| s.clone())
}

/// Frees a path of `LocalState::committing` when its commit ends, however it ends.
struct CommitGuard<'a> {
    sink: &'a LocalSink,
    fin: PathBuf,
}

impl Drop for CommitGuard<'_> {
    fn drop(&mut self) {
        self.sink
            .st
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .committing
            .remove(&self.fin);
    }
}

/// `<p>.ava-part`, beside `p`.
pub(crate) fn part_of(p: &Path) -> PathBuf {
    let mut name = p.as_os_str().to_owned();
    name.push(manifest::PART_SUFFIX);
    PathBuf::from(name)
}

impl LocalSink {
    /// A sink that writes the job under `root`. With `single_file`, `root` is the one file the
    /// job writes (`JF_SINGLE_FILE`). Otherwise the job is staged in `<root>.ava-part` when
    /// `root` does not exist yet, a decision taken here, once (SPEC.md §11.6).
    pub fn new(root: PathBuf, single_file: bool) -> Self {
        // Without a slash at its end: `x/.ava-part` would lie in the destination, not beside it.
        let root: PathBuf = root.components().collect();
        let staged = AtomicBool::new(!single_file && !root.exists());
        Self {
            root,
            single: single_file,
            staged,
            st: Mutex::default(),
            log: log_small_default(),
            pack_opts: PackOpts::default(),
            pack: Mutex::new(None),
            job: Mutex::default(),
            #[cfg(test)]
            commit_hook: Mutex::new(None),
        }
    }

    /// Chooses the durable-by-log path explicitly (tests, and the fallback switch).
    pub fn with_log(mut self, on: bool, opts: PackOpts) -> Self {
        self.log = on;
        self.pack_opts = opts;
        self
    }

    /// The small file's bytes in place, no fsync and no descriptor kept (the log holds them).
    fn make_file(&self, id: u32, data: &[u8]) -> io::Result<()> {
        let p = {
            let st = self.st.lock().unwrap();
            self.path(&st, id, false)
        };
        self.parents_for(&p)?;
        let fill = |f: std::fs::File| -> io::Result<()> {
            #[cfg(test)]
            tests::audit_1036::drive_gets_full(&p, &f, data)?;
            verify::write_all_at(&f, data, 0)?;
            f.set_len(data.len() as u64)?;
            self.set_time(id, &f);
            Ok(())
        };
        let write = || -> io::Result<()> {
            // In a tree of our own nobody else has a file.
            let ours = !self.single && !self.merging();
            let mut new = std::fs::OpenOptions::new();
            new.write(true)
                .create(ours)
                .truncate(ours)
                .create_new(!ours);
            match open_nofollow(&mut new, &p) {
                Err(e) if !ours && e.kind() == io::ErrorKind::AlreadyExists => {}
                // One that could not be finished is not left under a name it does not deserve.
                f => return fill(f?).inspect_err(|_| drop(std::fs::remove_file(&p))),
            }
            // Somebody's file has the name. It stays until the new one can take its place in one step, so a full drive
            // or a stop leaves the old one or the new one; and one that may not be written to stays for good.
            let old = open_nofollow(std::fs::OpenOptions::new().write(true), &p)?;
            let beside = part_of(&p);
            let mut new = std::fs::OpenOptions::new();
            let f = open_nofollow(new.write(true).create(true).truncate(true), &beside)?;
            #[cfg(unix)]
            if let Ok(m) = old.metadata() {
                use std::os::unix::fs::PermissionsExt;
                let mode = std::fs::Permissions::from_mode(m.permissions().mode() & 0o777);
                let _ = f.set_permissions(mode);
            }
            drop(old);
            fill(f)
                .and_then(|()| std::fs::rename(&beside, &p))
                .inspect_err(|_| drop(std::fs::remove_file(&beside)))
        };
        write().map_err(|e| at_file(&p, e))
    }

    /// Gives a file the time it has at the sender (SPEC.md §15.2, §15.3). A drive that cannot take it keeps its own.
    fn set_time(&self, id: u32, f: &std::fs::File) {
        if let Some(t) = self.time_of(id) {
            let _ = f.set_modified(t);
        }
    }

    fn time_of(&self, id: u32) -> Option<std::time::SystemTime> {
        let st = self.st.lock().unwrap();
        mtime_of(st.m.as_ref()?.entry(id)?)
    }

    /// The finished small file at `p` is somebody else's by now (`logged`: the log's last write), so the log's bytes
    /// are not put in its place. Never in the job's own unfinished folder.
    fn theirs(&self, id: u32, p: &Path, logged: Option<std::time::SystemTime>) -> bool {
        (self.single || self.merging()) && changed_since(p, logged, self.time_of(id))
    }

    fn write_logged(&self, id: u32, root: [u8; 32], data: &[u8]) -> io::Result<()> {
        let rec = gen::BundleRecord {
            file_id: id,
            root,
            data: data.to_vec(),
        };
        let loc = {
            let mut g = self.pack.lock().unwrap();
            let pack = g.as_mut().expect("checked by the caller");
            // The jobs folder may be on another drive than the files.
            pack.append(&rec)
                .map_err(|e| at_file(&self.job.lock().unwrap(), e))?
        };
        let r = self.make_file(id, data);
        if r.is_err() {
            if let Some(p) = self.pack.lock().unwrap().as_mut() {
                p.forget(loc);
            }
        }
        r
    }

    /// Makes the files of `due` right in place and durable: re-made from their record when missing
    /// or the wrong size, fsynced, one drive-cache flush, their directories synced.
    fn sweep_files(&self, due: &[Loc]) -> io::Result<()> {
        let m = self
            .st
            .lock()
            .unwrap()
            .m
            .clone()
            .ok_or_else(|| io::Error::other("sweep before prepare"))?;
        // A file that is in the log twice counts once, as it came last.
        let mut seen = std::collections::HashSet::new();
        let mut files: Vec<&Loc> = due.iter().rev().filter(|l| seen.insert(l.id)).collect();
        files.reverse();
        sync_each(&files, |l| {
            let p = {
                let st = self.st.lock().unwrap();
                self.path(&st, l.id, false)
            };
            let size = m.entry(l.id).map_or(0, |e| e.size);
            Ok((self.sweep_one(l, &p, size)?, p))
        })
    }

    /// Syncs one logged file, made again from the log when it is not there in its size.
    fn sweep_one(&self, l: &Loc, p: &Path, size: u64) -> io::Result<std::fs::File> {
        let open = || open_nofollow(std::fs::OpenOptions::new().write(true), p);
        let f = match open() {
            Ok(f) if f.metadata().map(|md| md.len() == size).unwrap_or(false) => f,
            other => {
                let (rec, logged) = {
                    let g = self.pack.lock().unwrap();
                    let p = g.as_ref().ok_or_else(|| io::Error::other("no pack log"))?;
                    (p.read(l)?, p.logged_at(l))
                };
                match other {
                    Ok(f) if self.theirs(l.id, p, logged) => f, // synced as it is
                    _ => {
                        self.make_file(l.id, &rec.data)?;
                        open()?
                    }
                }
            }
        };
        if let Err(e) = sys_fsync(&f) {
            // What had not reached the drive counts as written from now on, and the next fsync would succeed: the file is
            // made again from the log first. (Not one that is somebody else's by now.)
            let (rec, logged) = {
                let g = self.pack.lock().unwrap();
                let p = g.as_ref().ok_or_else(|| io::Error::other("no pack log"))?;
                (p.read(l)?, p.logged_at(l))
            };
            if self.theirs(l.id, p, logged) {
                return Err(e);
            }
            self.make_file(l.id, &rec.data)?;
            let f = open()?;
            sys_fsync(&f)?;
            return Ok(f);
        }
        Ok(f)
    }

    /// The folder in which the drive is asked about names: beside a new folder, so that nothing of it can ever arrive with that.
    fn probe(&self) -> PathBuf {
        let up = self.root.parent().filter(|u| !u.as_os_str().is_empty());
        let at = match self.merging() {
            true => &self.root,
            false => up.unwrap_or(Path::new(".")),
        };
        let job = self.job.lock().unwrap();
        let tag = job
            .file_name()
            .map_or("job".into(), |n| n.to_string_lossy());
        at.join(format!(".ava1-names-{tag}"))
    }

    fn base(&self) -> PathBuf {
        if self.staged.load(Ordering::Relaxed) {
            part_of(&self.root)
        } else {
            self.root.clone()
        }
    }

    /// A finished file of a staged tree is there in its size. The tree is this job's alone until it is
    /// renamed, so anything else is damage (in a merge a finished file is its owner's to change).
    fn staged_whole(&self, st: &LocalState, id: u32) -> bool {
        let size = st.m.as_ref().and_then(|m| m.entry(id)).map(|e| e.size);
        std::fs::symlink_metadata(self.path(st, id, false))
            .is_ok_and(|md| md.is_file() && Some(md.len()) == size)
    }

    /// Whether the folders the job writes into may already hold someone else's entries: a
    /// merge into an existing folder. A staged tree and a single file's own path are this job's.
    fn merging(&self) -> bool {
        !self.single && !self.staged.load(Ordering::Relaxed)
    }

    /// Makes the parent folders of `p` (a path under `base()`), first refusing, in a merge, any
    /// existing one that is a symlink or not a folder. A manifest need not list a file's parent
    /// folders, so `prepare` cannot have seen them all, and `create_dir_all` and the open would
    /// follow a symlink out of the destination.
    fn parents_for(&self, p: &Path) -> io::Result<()> {
        let Some(parent) = p.parent() else {
            return Ok(());
        };
        if self.merging() {
            // Only `prepare` makes the destination itself. Made anew here, it would lack all that was received before,
            // and the job would end well (a drive that went away, a folder somebody moved).
            if !self.base().is_dir() {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("the destination {} is no longer there", self.root.display()),
                ));
            }
            if let Ok(rel) = parent.strip_prefix(self.base()) {
                refuse_links(&self.base(), rel, &mut HashSet::new())?;
            }
        }
        std::fs::create_dir_all(parent)
    }

    /// The path for `id`, part or final. Every `.ava-part` path is derived from the final
    /// path's own parent, so the part→final renames are same-directory by construction and
    /// can never cross a device (the placement is the guard: the C node also checks
    /// `st_dev`, and a host OS returns EXDEV).
    fn path(&self, st: &LocalState, id: u32, part: bool) -> PathBuf {
        if self.single {
            return if part {
                part_of(&self.root)
            } else {
                self.root.clone()
            };
        }
        let rel = &st
            .m
            .as_ref()
            .expect("prepare runs before any data")
            .entry(id)
            .expect("an id the receiver validated against the manifest")
            .path;
        let p = self.base().join(rel);
        if part && !self.staged.load(Ordering::Relaxed) {
            part_of(&p)
        } else {
            p
        }
    }

    /// The part file of the large file `id`, made when nothing of it is there yet. One that had bytes and is gone is
    /// not made again: what it had would be zeros now, and nobody would notice.
    fn part_file(&self, id: u32) -> io::Result<std::fs::File> {
        let mut st = self.st.lock().unwrap();
        if let Some(f) = st.open.get(&id) {
            return f.try_clone();
        }
        let p = self.path(&st, id, true);
        self.parents_for(&p)?;
        let mut how = std::fs::OpenOptions::new();
        how.write(true).read(true).create(!st.begun.contains(&id));
        let mut open = || open_nofollow(&mut how, &p);
        // Descriptors are bounded: past the cap the cache drops its other entries (their data is
        // fsynced later through a reopen, see `sync`), and the process running out anyway is
        // answered the same way once before the error is reported.
        if st.open.len() >= MAX_OPEN {
            st.open.clear();
        }
        let f = match open() {
            Err(e) if is_fd_exhausted(&e) => {
                st.open.clear();
                open()?
            }
            r => r?,
        };
        st.begun.insert(id);
        st.open.insert(id, f.try_clone()?);
        Ok(f)
    }

    /// A descriptor for `id` to fsync: the cached one, or the file reopened by path (its part
    /// file, else its final place) when it was written whole or evicted from the cache.
    fn reopen(&self, id: u32) -> io::Result<(std::fs::File, PathBuf)> {
        let (fin, part) = {
            let st = self.st.lock().unwrap();
            if let Some(f) = st.open.get(&id) {
                let p = self.path(&st, id, true);
                return Ok((f.try_clone()?, p));
            }
            let (fin, part) = (self.path(&st, id, false), self.path(&st, id, true));
            // A small file is written whole under its own name. A part file beside it is what an earlier list left, when
            // the file was a large one.
            let small =
                st.m.as_ref()
                    .and_then(|m| m.entry(id))
                    .is_some_and(|e| e.size < u64::from(gen::LARGE_CUTOFF));
            if small && !self.single && std::fs::symlink_metadata(&fin).is_ok() {
                (fin.clone(), fin)
            } else {
                (fin, part)
            }
        };
        let open = |p: &Path| open_nofollow(std::fs::OpenOptions::new().write(true), p);
        // The part file first: a large file mid-write lives there, while a small file written
        // whole has no part file and is at its final path.
        match open(&part) {
            Ok(f) => Ok((f, part)),
            Err(e) if e.kind() == io::ErrorKind::NotFound && part != fin => {
                open(&fin).map(|f| (f, fin))
            }
            Err(e) => Err(e),
        }
    }
}

/// A path the receiver will not write through (SPEC.md §15.5): the job ends `ERR_PATH`.
#[derive(Debug)]
struct PathRefused(String);

impl std::fmt::Display for PathRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for PathRefused {}

/// `e` with the file it is about, of the same kind. Two are kept as they are, since what waits for them looks at the
/// error itself: no descriptor left, and a refused path (which says the name already).
fn at_file(p: &Path, e: io::Error) -> io::Error {
    if is_fd_exhausted(&e) || is_path_refused(&e) {
        return e;
    }
    io::Error::new(e.kind(), format!("{}: {e}", p.display()))
}

fn path_refused(why: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, PathRefused(why))
}

/// Whether `e` is a refused path, which the run reports to the sender as `ERR_PATH`.
fn is_path_refused(e: &io::Error) -> bool {
    e.get_ref().is_some_and(|i| i.is::<PathRefused>())
}

/// Whether a manifest path, joined onto the destination, stays below it: only plain names, no
/// root, prefix, `.` or `..`. `manifest::check_path` splits on '/' only, which is the whole
/// story on unix; on Windows '\\' is a separator too, `C:` a drive and `name:stream` an
/// alternate data stream, so a path holding either character is refused there outright.
pub(crate) fn plain_relative(rel: &str) -> bool {
    // Windows drops a trailing dot or space from a name, so `x.` would be written over `x`.
    #[cfg(windows)]
    if rel.contains(['\\', ':'])
        || rel
            .split('/')
            .any(|c| c.ends_with(['.', ' ']) || names_a_device(c))
    {
        return false;
    }
    !rel.is_empty()
        && Path::new(rel)
            .components()
            .all(|c| matches!(c, std::path::Component::Normal(_)))
}

/// Whether Windows opens a device instead of a file of this name (`NUL`, `com1.txt`), in any folder.
#[cfg(any(windows, test))]
fn names_a_device(name: &str) -> bool {
    let stem = name
        .split('.')
        .next()
        .unwrap_or("")
        .trim_end()
        .to_ascii_uppercase();
    match stem.as_str() {
        "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$" => true,
        s => ["COM", "LPT"].iter().any(|k| {
            s.strip_prefix(k).is_some_and(|n| {
                matches!(
                    n,
                    "0" | "1"
                        | "2"
                        | "3"
                        | "4"
                        | "5"
                        | "6"
                        | "7"
                        | "8"
                        | "9"
                        | "\u{b9}"
                        | "\u{b2}"
                        | "\u{b3}"
                )
            })
        }),
    }
}

/// Whether the drive `dir` is on takes two spellings of a name for one: a file made under one is there
/// under the other.
fn folds_case(dir: &Path) -> io::Result<bool> {
    let tag = format!("{}-{:?}", std::process::id(), std::thread::current().id());
    let probe = dir.join(format!(".ava1-Case-{tag}"));
    drop(std::fs::File::create(&probe)?);
    let folds = dir.join(format!(".ava1-cASE-{tag}")).exists();
    std::fs::remove_file(&probe)?;
    Ok(folds)
}

/// `name` without what drives write differently: most characters beyond ASCII, and the letters that carry an accent of
/// their own (`e` and a combining accent are one character elsewhere). Two spellings of one name have the same rest. Chinese
/// characters are never spelled in two ways (`ideographs`: but for a few compatibility forms, which no name of the folder has),
/// Korean syllables only as their letters, and a Japanese kana only with or without its mark: so much of them is kept that a
/// folder full of such names costs no questions.
fn skeleton(name: &str, ideographs: bool) -> String {
    let mark = |c: char| {
        matches!(c, '\u{300}'..='\u{36f}' | '\u{1ab0}'..='\u{1aff}' | '\u{1dc0}'..='\u{1dff}'
            | '\u{20d0}'..='\u{20ff}' | '\u{fe20}'..='\u{fe2f}')
    };
    let (mut out, mut letter) = (String::new(), false);
    for c in name.chars() {
        let n = c as u32;
        match c {
            _ if c.is_ascii() => out.push(c.to_ascii_lowercase()),
            _ if mark(c) && letter => {
                out.pop();
            }
            '\u{4e00}'..='\u{9fff}' | '\u{3400}'..='\u{4dbf}' | '\u{20000}'..='\u{2f7ff}'
                if ideographs =>
            {
                out.push(c)
            }
            '\u{ac00}'..='\u{d7a3}' => {
                let s = n - 0xac00;
                out.extend(
                    [0x1100 + s / 588, 0x1161 + s % 588 / 28]
                        .map(|j| char::from_u32(j).unwrap_or(' ')),
                );
                out.extend(
                    Some(s % 28)
                        .filter(|t| *t > 0)
                        .and_then(|t| char::from_u32(0x11a7 + t)),
                );
            }
            '\u{1100}'..='\u{11ff}' => out.push(c),
            '\u{3041}'..='\u{3096}' | '\u{30a1}'..='\u{30fa}' => {
                // The row of the table it is in, which it shares with its marked forms. (Those of `u` and `wa` lie apart.)
                const ROWS: [u32; 7] = [0x0a, 0x14, 0x1e, 0x29, 0x2e, 0x3d, 0x42];
                let first = if n < 0x30a1 { 0x3041 } else { 0x30a1 };
                let row = ROWS.iter().filter(|r| n - first >= **r).count() as u32 % 7;
                out.extend(char::from_u32(first + row));
            }
            _ => {}
        }
        letter = c.is_ascii();
    }
    out
}

/// Two names of one folder of `m` that the drive `base` is on takes for one, though they differ in more than the case of
/// their letters (macOS and Android take é and e + accent for the same, Windows both forms of the Greek s). One would be
/// written over the other. The drive itself is asked, in a folder made for it: first which of this it does at all (most do
/// nothing of it), and then only about names that can be alike.
/// `probe`: that folder; what an attempt that was cut off left there goes.
fn alike_on_drive(probe: &Path, m: &Manifest) -> io::Result<Option<(String, String)>> {
    /// Lists that were found right, each with its probe: a job asks once, not at every reconnect.
    static RIGHT: Mutex<Vec<([u8; 32], PathBuf)>> = Mutex::new(Vec::new());
    let mut folders: HashMap<&str, Vec<&str>> = HashMap::new();
    for e in &m.entries {
        let (up, name) = e.path.rsplit_once('/').unwrap_or(("", &e.path));
        if !name.is_ascii() {
            folders.entry(up).or_default().push(name);
        }
    }
    let by = |key: &dyn Fn(bool, &str) -> String| {
        let mut groups: HashMap<(&str, String), Vec<&str>> = HashMap::new();
        for (up, names) in &folders {
            let odd = |c: char| matches!(c, '\u{f900}'..='\u{faff}' | '\u{2f800}'..='\u{2fa1f}');
            let compat = names.iter().any(|n| n.contains(odd));
            for n in names {
                groups.entry((up, key(compat, n))).or_default().push(n);
            }
        }
        groups.retain(|_, names| names.len() > 1);
        groups
    };
    let spelled = by(&|compat, n| skeleton(n, !compat));
    if spelled.is_empty() {
        return Ok(None);
    }
    let this = (m.hash(), probe.to_path_buf());
    if RIGHT.lock().unwrap().contains(&this) {
        return Ok(None);
    }
    let right = || {
        let mut r = RIGHT.lock().unwrap();
        if r.len() >= 16 {
            r.remove(0);
        }
        r.push(this);
        Ok(None)
    };
    if probe.exists() {
        std::fs::remove_dir_all(probe)?;
    }
    // The first two names of `names` that are one there, by their places.
    let ask = |names: &[&str]| -> io::Result<Option<(usize, usize)>> {
        std::fs::create_dir_all(probe)?;
        let alike = names.iter().position(|n| {
            let made = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(probe.join(n));
            // A name it cannot hold at all fails later, with its own error.
            made.is_err_and(|e| e.kind() == io::ErrorKind::AlreadyExists)
        });
        let hit = alike.map(|i| {
            // Which of the ones before it: the one whose file goes when this one is deleted.
            let _ = std::fs::remove_file(probe.join(names[i]));
            let gone = |p: &&str| std::fs::symlink_metadata(probe.join(p)).is_err();
            (names[..i].iter().position(gone).unwrap_or(0), i)
        });
        std::fs::remove_dir_all(probe)?;
        Ok(hit)
    };
    let groups = if ask(&["\u{e9}", "e\u{301}"])?.is_some() {
        spelled
    } else if ask(&["\u{e9}", "\u{c9}"])?.is_some() || ask(&["\u{3c2}", "\u{3c3}"])?.is_some() {
        by(&|_, n| n.to_uppercase()) // only the case of letters
    } else {
        return right();
    };
    for ((up, _), names) in groups {
        if let Some((a, b)) = ask(&names)? {
            let full = |n: &str| {
                if up.is_empty() {
                    n.to_string()
                } else {
                    format!("{up}/{n}")
                }
            };
            return Ok(Some((full(names[a]), full(names[b]))));
        }
    }
    right()
}

/// Refuses `rel` (a folder path under `base`) when any of its folders that already exists is a
/// symlink or not a folder; one that does not exist yet ends the walk (nothing exists below
/// it). `seen` holds the folders already found sound, so a manifest's shared parents are
/// looked at once.
pub(crate) fn refuse_links(base: &Path, rel: &Path, seen: &mut HashSet<PathBuf>) -> io::Result<()> {
    let mut at = PathBuf::new();
    for c in rel.components() {
        at.push(c);
        if seen.contains(&at) {
            continue;
        }
        match std::fs::symlink_metadata(base.join(&at)) {
            Ok(md) if md.file_type().is_symlink() => {
                return Err(path_refused(format!(
                    "{:.100} is a symbolic link",
                    at.display()
                )))
            }
            Ok(md) if !md.is_dir() => {
                return Err(path_refused(format!(
                    "{:.100} is not a folder",
                    at.display()
                )))
            }
            Ok(_) => {
                seen.insert(at.clone());
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Opens a job file without following a symlink at its last component (SPEC.md §15.2:
/// `O_NOFOLLOW`): a link planted where a file goes must not lead the write outside the
/// destination. Such a link is a refused path, not an I/O error, and so is what is no file: a pipe
/// would wait for its other end for good.
fn open_nofollow(o: &mut std::fs::OpenOptions, p: &Path) -> io::Result<std::fs::File> {
    let refused = |what: &str| path_refused(format!("{} is {what}", p.display()));
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        o.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    }
    // Windows has no such flag that would still open a file kept in a cloud folder, so there the link is looked for
    // first (SECURITY.md: not in one step with the open).
    #[cfg(not(unix))]
    if std::fs::symlink_metadata(p).is_ok_and(|md| md.file_type().is_symlink()) {
        return Err(refused("a symbolic link"));
    }
    match o.open(p) {
        Ok(f) if f.metadata()?.is_file() => Ok(f),
        Ok(_) => Err(refused("not a file")),
        Err(e) if is_fd_exhausted(&e) => Err(e),
        Err(e) => match std::fs::symlink_metadata(p).map(|m| m.file_type()) {
            Ok(t) if t.is_symlink() => Err(refused("a symbolic link")),
            Ok(t) if !t.is_file() && !t.is_dir() => Err(refused("not a file")),
            _ => Err(e),
        },
    }
}

/// The most files a `LocalSink` keeps open at once (large files being written; a small file's
/// descriptor is closed as soon as its bytes are written).
const MAX_OPEN: usize = 64;

/// Whether `e` is the process or the system running out of file descriptors. That is a
/// condition to wait out and retry, not a verdict on the download.
pub fn is_fd_exhausted(e: &io::Error) -> bool {
    #[cfg(unix)]
    {
        // EMFILE, ENFILE
        matches!(e.raw_os_error(), Some(24) | Some(23))
    }
    #[cfg(windows)]
    {
        // ERROR_TOO_MANY_OPEN_FILES
        matches!(e.raw_os_error(), Some(4))
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = e;
        false
    }
}

/// Plain `fsync(2)`: on macOS it hands the data to the drive without flushing the drive's
/// own cache (that is `flush_drive_cache`'s one call per batch); elsewhere it is the full
/// durable sync.
#[cfg(unix)]
pub(crate) fn sys_fsync(f: &std::fs::File) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    extern "C" {
        fn fsync(fd: i32) -> i32;
    }
    #[cfg(test)]
    if let Some(e) = tests::audit_1036::failed_fsync(f) {
        return Err(e);
    }
    loop {
        // SAFETY: fsync on a descriptor this File owns for the duration of the call.
        if unsafe { fsync(f.as_raw_fd()) } == 0 {
            return Ok(());
        }
        let e = io::Error::last_os_error();
        if e.kind() != io::ErrorKind::Interrupted {
            return Err(e);
        }
    }
}

#[cfg(not(unix))]
pub(crate) fn sys_fsync(f: &std::fs::File) -> io::Result<()> {
    f.sync_data()
}

/// macOS only: `F_FULLFSYNC` flushes the drive's write cache for everything fsync'd before
/// it, so one call per batch makes the whole batch durable. A no-op where fsync already is.
#[cfg(target_vendor = "apple")]
fn flush_drive_cache(f: &std::fs::File) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    extern "C" {
        fn fcntl(fd: i32, cmd: i32, ...) -> i32;
    }
    const F_FULLFSYNC: i32 = 51;
    // SAFETY: fcntl(F_FULLFSYNC) takes no argument and only reads the descriptor.
    if unsafe { fcntl(f.as_raw_fd(), F_FULLFSYNC) } == 0 {
        return Ok(());
    }
    // A network folder and some other drives have no such call. The fsync before it went well: more is not to be had.
    match io::Error::last_os_error() {
        e if matches!(e.raw_os_error(), Some(22 | 25 | 45 | 102)) => Ok(()), // EINVAL, ENOTTY, ENOTSUP, EOPNOTSUPP
        e => Err(e),
    }
}

#[cfg(not(target_vendor = "apple"))]
fn flush_drive_cache(_f: &std::fs::File) -> io::Result<()> {
    Ok(())
}

/// The folder was made, or written to, a moment ago. Its name may not be safe on the drive yet: a run that was stopped makes a
/// folder and does not come to sync it. (Every system writes out by itself what is older.)
fn just_made(m: &std::fs::Metadata) -> bool {
    let new = |t: io::Result<std::time::SystemTime>| {
        t.is_ok_and(|t| {
            t.elapsed().is_ok_and(|d| d < Duration::from_secs(600)) || t.elapsed().is_err()
        })
    };
    new(m.modified()) || new(m.created())
}

/// Makes the folder `p` of the job's folder `base` with those in between. `new`: the folders that have a new name in them, to be
/// synced before any file counts as durable.
fn make_dirs(p: &Path, base: &Path, new: &mut BTreeSet<PathBuf>) -> io::Result<()> {
    for a in p.ancestors().take_while(|a| *a != base) {
        let there = std::fs::metadata(a).is_ok_and(|m| m.is_dir() && !just_made(&m));
        if there || !a.parent().is_some_and(|up| new.insert(up.to_path_buf())) {
            break;
        }
    }
    std::fs::create_dir_all(p)
}

/// Makes the folder a job goes to, with those around it, and their names durable.
fn make_base(base: &Path) -> io::Result<()> {
    let is_dir = |a: &Path| std::fs::metadata(a).is_ok_and(|m| m.is_dir());
    let made: Vec<&Path> = base.ancestors().take_while(|a| !is_dir(a)).collect();
    std::fs::create_dir_all(base)?;
    let around = |a: &Path| {
        let up = a.parent()?;
        Some(if up.as_os_str().is_empty() {
            PathBuf::from(".")
        } else {
            up.to_path_buf()
        })
    };
    let new = made.into_iter().filter(|a| !a.as_os_str().is_empty());
    let mut names: BTreeSet<PathBuf> = new.filter_map(around).collect();
    if names.is_empty() && std::fs::metadata(base).is_ok_and(|m| just_made(&m)) {
        names.extend(around(base));
    }
    match sync_dirs(&names) {
        // A folder one may write to and not read cannot be synced.
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => Ok(()),
        r => r,
    }
}

/// So many files, or folders, a save makes durable at the same time.
const SYNC_PAR: usize = 8;

/// `one` for each of `items`, several at the same time: a drive takes many syncs in one go, while one after the other each
/// waits for the one before (on a busy drive ten times as long). The first error, when all have stopped. Short of
/// descriptors, it goes one by one.
fn abreast<T: Sync>(items: &[T], one: impl Fn(&T) -> io::Result<()> + Sync) -> io::Result<()> {
    let run = |ways: usize| {
        let next = std::sync::atomic::AtomicUsize::new(0);
        let work = || -> io::Result<()> {
            while let Some(t) = items.get(next.fetch_add(1, Ordering::Relaxed)) {
                one(t).inspect_err(|_| next.store(items.len(), Ordering::Relaxed))?;
            }
            Ok(())
        };
        std::thread::scope(|s| {
            let others: Vec<_> = (1..ways.min(items.len()))
                .map_while(|_| std::thread::Builder::new().spawn_scoped(s, work).ok())
                .collect();
            let mine = work();
            others
                .into_iter()
                .map(|h| h.join().expect("a sync thread panicked"))
                .fold(mine, |a, b| a.and(b))
        })
    };
    match run(SYNC_PAR) {
        Err(e) if is_fd_exhausted(&e) => run(1),
        r => r,
    }
}

/// `one` syncs an item's file and says where it is; then one drive-cache flush covers them all, and their directories are
/// synced.
fn sync_each<T: Sync>(
    items: &[T],
    one: impl Fn(&T) -> io::Result<(std::fs::File, PathBuf)> + Sync,
) -> io::Result<()> {
    let (dirs, last) = (Mutex::new(BTreeSet::new()), Mutex::new(None));
    abreast(items, |t| {
        let (f, p) = one(t)?;
        if let Some(parent) = p.parent() {
            dirs.lock().unwrap().insert(parent.to_path_buf());
        }
        *last.lock().unwrap() = Some(f);
        Ok(())
    })?;
    if let Some(f) = &*last.lock().unwrap() {
        flush_drive_cache(f)?;
    }
    let dirs = dirs.into_inner().unwrap();
    sync_dirs(&dirs)
}

/// fsyncs each directory, so that the new names in it are durable.
#[cfg(unix)] // a directory cannot be opened for sync on Windows
fn sync_dirs(dirs: &BTreeSet<PathBuf>) -> io::Result<()> {
    let list: Vec<&PathBuf> = dirs.iter().collect();
    // Some drives cannot sync a folder (a virtual machine's shared folder): SPEC.md §12.6 takes that for no error.
    abreast(&list, |d| match sys_fsync(&std::fs::File::open(d)?) {
        Err(e) if matches!(e.raw_os_error(), Some(libc::EINVAL | libc::ENOTSUP)) => Ok(()),
        r => r,
    })
}

#[cfg(not(unix))]
fn sync_dirs(_dirs: &BTreeSet<PathBuf>) -> io::Result<()> {
    Ok(())
}

impl Sink for LocalSink {
    fn check(&self, m: &Manifest) -> io::Result<()> {
        if self.single {
            return Ok(());
        }
        for e in &m.entries {
            if !plain_relative(&e.path) {
                return Err(path_refused(format!(
                    "{:.100} is not a plain relative path here",
                    e.path
                )));
            }
        }
        // A merge writes each file through `<path>.ava-part` beside it (`path`): an entry of that
        // name would share it with the file's part, and either one's bytes would land in the other.
        if self.merging() {
            if let Some((f, q)) = manifest::part_name_clash(m) {
                return Err(path_refused(format!(
                    "{:.100} is the name {:.100} is written under until it is complete",
                    m.entries[q as usize].path, m.entries[f as usize].path
                )));
            }
        }
        Ok(())
    }

    fn prepare(&self, m: &Manifest) -> io::Result<()> {
        self.check(m)?;
        let mut st = self.st.lock().unwrap();
        // What an earlier attempt on this sink had open is not this one's: the ids may name other
        // files now, and the files may have been deleted (`discard_staged`, or by someone else). A
        // write into such a handle goes nowhere, or into another file, and nothing would say so.
        st.open.clear();
        st.begun.clear();
        st.m = Some(Arc::new(m.clone()));
        if !self.single {
            let base = self.base();
            // A merge into an existing folder (SPEC.md §15.5): a manifest folder, or a file's
            // parent folder, that already exists as a symlink or as something other than a
            // folder is refused before anything is created through it.
            if self.merging() {
                let mut seen = HashSet::new();
                for e in &m.entries {
                    let rel = Path::new(&e.path);
                    let dirs = if e.kind == gen::ENTRY_DIR {
                        Some(rel)
                    } else {
                        rel.parent()
                    };
                    if let Some(d) = dirs {
                        refuse_links(&base, d, &mut seen)?;
                    }
                }
            }
            make_base(&base)?;
            if let Some((a, b)) = manifest::name_clash(&m.entries, str::to_lowercase) {
                if folds_case(&base)? {
                    return Err(path_refused(format!(
                        "{:.100} and {:.100} are the same name on this drive",
                        m.entries[a as usize].path, m.entries[b as usize].path
                    )));
                }
            }
            if let Some((a, b)) = alike_on_drive(&self.probe(), m)? {
                return Err(path_refused(format!(
                    "{a:.100} and {b:.100} are written differently but are the same name on this drive"
                )));
            }
            let mut new = BTreeSet::new();
            for e in m.entries.iter().filter(|e| e.kind == gen::ENTRY_DIR) {
                make_dirs(&base.join(&e.path), &base, &mut new)?;
            }
            sync_dirs(&new)?;
        } else if let Some(up) = self.root.parent().filter(|u| !u.as_os_str().is_empty()) {
            // Now, before anybody looks for the part file: on a drive that is not there it is not gone.
            make_base(up)?;
        }
        Ok(())
    }

    fn write_whole_root(&self, id: u32, root: &[u8; 32], data: &[u8]) -> io::Result<()> {
        if self.log && self.pack.lock().unwrap().is_some() {
            return self.write_logged(id, *root, data);
        }
        self.write_whole(id, data)
    }

    fn write_at(&self, id: u32, off: u64, data: &[u8]) -> io::Result<()> {
        let name = |e| at_file(&self.path(&self.st.lock().unwrap(), id, true), e);
        let f = self.part_file(id).map_err(name)?;
        verify::write_all_at(&f, data, off).map_err(name)?;
        let part = {
            let st = self.st.lock().unwrap();
            let size =
                st.m.as_ref()
                    .and_then(|m| m.entry(id))
                    .map_or(0, |e| e.size);
            (size >= REMEMBERED_GROUPS_MIN * GROUP).then(|| self.path(&st, id, true))
        };
        if let Some(p) = part {
            note_written(&p, &f, &self.job.lock().unwrap());
        }
        Ok(())
    }

    fn untouched(&self, id: u32) -> bool {
        let p = {
            let st = self.st.lock().unwrap();
            self.path(&st, id, true)
        };
        let Ok(m) = std::fs::symlink_metadata(&p) else {
            return false;
        };
        let (is, now) = (which_file(&m), part_state(&m));
        let w = WRITTEN.lock().unwrap_or_else(|e| e.into_inner());
        m.is_file()
            && w.iter().any(|e| {
                e.part == p
                    && e.is == is
                    && e.last.is_some()
                    && e.last == now
                    && e.job == *self.job.lock().unwrap()
            })
    }

    fn write_whole(&self, id: u32, data: &[u8]) -> io::Result<()> {
        if self.log && self.pack.lock().unwrap().is_some() {
            return self.write_logged(id, *blake3::hash(data).as_bytes(), data);
        }
        // Not cached: a folder of tens of thousands of small files must not hold a descriptor
        // each. `sync` reopens the file to fsync it.
        self.st.lock().unwrap().open.remove(&id);
        self.make_file(id, data)
    }

    fn sync(&self, ids: &[u32]) -> io::Result<()> {
        // One sync per batch, not one drive flush per file (T28): every file gets the
        // cheap fsync, then ONE drive-cache flush covers them all, then the directories
        // (so the new names are durable too). std's `sync_data` is F_FULLFSYNC on macOS —
        // ~15 ms a file, which capped a 2,000-file download at 56 files/s. Each file is
        // reopened (or its cached descriptor used) and dropped before the next, so a batch of
        // any size holds only a few descriptors of its own.
        sync_each(ids, |&id| {
            let (f, p) = self.reopen(id)?;
            sys_fsync(&f)?;
            Ok((f, p))
        })
    }

    fn enable_log(&self, dir: &Path) {
        // Always: recovery of a journal that replays unswept files needs the log's files whatever this
        // run does with new ones. `self.log` decides only whether small files are written to it.
        *self.pack.lock().unwrap() = Some(PackLog::new(dir, self.pack_opts));
        *self.job.lock().unwrap() = dir.to_path_buf();
    }

    fn sync_batch(&self, small: &[u32], large: &[u32]) -> io::Result<Vec<LoggedGroup>> {
        if !self.log || self.pack.lock().unwrap().is_none() {
            let all: Vec<u32> = small.iter().chain(large).copied().collect();
            self.sync(&all)?;
            return Ok(Vec::new());
        }
        // Large files: their data and the directory entries of their part files, as before.
        if !large.is_empty() {
            self.sync(large)?;
        }
        // Small files: one fsync of the log. No file and no directory is synced here (the sweep does).
        let (fds, groups) = self
            .pack
            .lock()
            .unwrap()
            .as_mut()
            .expect("checked above")
            .take_batch(small)?;
        for f in &fds {
            sys_fsync(f)?;
        }
        if let Some(f) = fds.last() {
            flush_drive_cache(f)?;
        }
        Ok(groups)
    }

    fn batch_journaled(&self, groups: &[LoggedGroup]) {
        if let Some(p) = self.pack.lock().unwrap().as_mut() {
            p.journaled(groups);
        }
    }

    fn unswept(&self) -> usize {
        self.pack
            .lock()
            .unwrap()
            .as_ref()
            .map_or(0, |p| p.unswept())
    }

    fn log_pressure(&self) -> bool {
        self.pack
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|p| p.unswept_bytes() >= p.opts().max_unswept)
    }

    fn sweep(&self, force: bool) -> io::Result<Vec<u32>> {
        let due = match self.pack.lock().unwrap().as_mut() {
            Some(p) => p.due(force, 512),
            None => return Ok(Vec::new()),
        };
        if due.is_empty() {
            return Ok(Vec::new());
        }
        match self.sweep_files(&due) {
            Ok(()) => Ok(due.iter().map(|l| l.id).collect()),
            Err(e) => {
                if let Some(p) = self.pack.lock().unwrap().as_mut() {
                    p.due_failed(&due);
                }
                Err(e)
            }
        }
    }

    fn sweep_journaled(&self, ids: &[u32]) {
        if let Some(p) = self.pack.lock().unwrap().as_mut() {
            p.swept(ids);
        }
    }

    fn recover_log(&self, st: &State) -> io::Result<Vec<u32>> {
        let m = self.st.lock().unwrap().m.clone();
        let mut g = self.pack.lock().unwrap();
        let Some(p) = g.as_mut() else {
            return Ok(Vec::new());
        };
        let m = m.ok_or_else(|| io::Error::other("recovery before prepare"))?;
        p.recover(st, |rec, logged| {
            let Some(e) = m.entry(rec.file_id) else {
                return Ok(false);
            };
            if e.size != rec.data.len() as u64 {
                return Ok(false);
            }
            let path = {
                let st = self.st.lock().unwrap();
                self.path(&st, rec.file_id, false)
            };
            let same = open_nofollow(std::fs::OpenOptions::new().read(true), &path)
                .and_then(|mut f| {
                    let mut b = Vec::new();
                    io::Read::read_to_end(&mut f, &mut b).map(|_| b)
                })
                .map(|b| *blake3::hash(&b).as_bytes() == rec.root)
                .unwrap_or(false);
            if !same && !self.theirs(rec.file_id, &path, logged) {
                self.make_file(rec.file_id, &rec.data)?;
            }
            Ok(true)
        })
    }

    fn log_cleanup(&self) {
        if let Some(p) = self.pack.lock().unwrap().as_mut() {
            p.cleanup();
        }
    }

    fn missing(&self, done: &BTreeSet<u32>) -> Vec<u32> {
        let st = self.st.lock().unwrap();
        done.iter()
            .copied()
            .filter(|&id| {
                if !self.single && self.staged.load(Ordering::Relaxed) {
                    return !self.staged_whole(&st, id);
                }
                std::fs::symlink_metadata(self.path(&st, id, false)).is_err_and(|e| {
                    matches!(
                        e.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                    )
                })
            })
            .collect()
    }

    fn read_at(&self, id: u32, off: u64, buf: &mut [u8]) -> io::Result<usize> {
        let p = {
            let st = self.st.lock().unwrap();
            self.path(&st, id, true)
        };
        let f = open_nofollow(std::fs::OpenOptions::new().read(true), &p)?;
        verify::read_exact_at(&f, buf, off).map(|_| buf.len())
    }

    fn commit(&self, id: u32) -> io::Result<()> {
        // The state lock is held only to take the descriptor and name the paths: the fsync and the
        // rename of one large file must not stall every other sink call (writes of other files,
        // `sync`, reads). Nothing reads `st.open[id]` once the file is removed from it; a second
        // commit of the same path is refused while this one runs (`committing`).
        let (size, part, fin, cached, _guard) = {
            let mut st = self.st.lock().unwrap();
            let size =
                st.m.as_ref()
                    .expect("prepare runs before any data")
                    .entry(id)
                    .expect("an id the receiver validated against the manifest")
                    .size;
            let (part, fin) = (self.path(&st, id, true), self.path(&st, id, false));
            if !st.committing.insert(fin.clone()) {
                return Err(io::Error::other(format!(
                    "a commit of {} is already in flight",
                    fin.display()
                )));
            }
            let guard = CommitGuard {
                sink: self,
                fin: fin.clone(),
            };
            (size, part, fin, st.open.remove(&id), guard)
        };
        #[cfg(test)]
        if let Some(h) = self.commit_hook.lock().unwrap().as_ref() {
            h(id);
        }
        // The cached descriptor, or (the cache having been trimmed) the part file reopened.
        let f = match cached {
            Some(f) => Some(f),
            None => match open_nofollow(std::fs::OpenOptions::new().write(true), &part) {
                Ok(f) => Some(f),
                Err(e) if e.kind() == io::ErrorKind::NotFound => None,
                Err(e) => return Err(e),
            },
        };
        if let Some(f) = f {
            f.set_len(size)?;
            self.set_time(id, &f);
            // Cheap fsync only: the batch's journal append (sync_all) flushes the drive cache
            // once for every file this batch committed.
            sys_fsync(&f)?;
        }
        if part != fin {
            std::fs::rename(&part, &fin)?; // same directory by construction
        }
        Ok(())
    }

    fn sync_committed(&self, ids: &[u32]) -> io::Result<()> {
        let dirs: BTreeSet<PathBuf> = {
            let st = self.st.lock().unwrap();
            ids.iter()
                .filter_map(|&id| self.path(&st, id, false).parent().map(Path::to_path_buf))
                .collect()
        };
        sync_dirs(&dirs)
    }

    fn finish(&self) -> io::Result<()> {
        let mut st = self.st.lock().unwrap();
        st.open.clear(); // small files were synced in their batches
        if self.staged.load(Ordering::Relaxed) {
            if self.root.exists() {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    format!(
                        "{} appeared during the download; the files are in .ava-part",
                        self.root.display()
                    ),
                ));
            }
            std::fs::rename(self.base(), &self.root)?; // same directory by construction
        }
        // The rename, and the folders made on the way: a file's own folder was synced with its batch, the
        // names of new folders in theirs were not, and the journal is about to say all of it is durable.
        let mut dirs: BTreeSet<PathBuf> = BTreeSet::new();
        dirs.extend(self.root.parent().map(Path::to_path_buf));
        if let (false, Some(m)) = (self.single, &st.m) {
            for e in &m.entries {
                let mut at = Path::new(&e.path);
                if e.kind != gen::ENTRY_DIR {
                    at = at.parent().unwrap_or(Path::new(""));
                }
                while let Some(up) = at.parent() {
                    if !dirs.insert(self.root.join(up)) {
                        break; // and so are the ones above it
                    }
                    at = up;
                }
            }
        }
        dirs.retain(|d| !d.as_os_str().is_empty());
        sync_dirs(&dirs)
    }

    fn position(&self, _done: &BTreeSet<u32>, partial: &BTreeMap<u32, RangeSet>) -> io::Result<()> {
        self.st.lock().unwrap().begun = partial.keys().copied().collect();
        Ok(())
    }

    fn resume_key(&self) -> Option<(String, bool)> {
        Some((
            self.root.to_string_lossy().into_owned(),
            self.staged.load(Ordering::Relaxed),
        ))
    }

    fn discard_staged(&self) -> io::Result<()> {
        if self.single {
            return Ok(());
        }
        self.st.lock().unwrap().open.clear(); // of the files deleted here
        let part = part_of(&self.root);
        match std::fs::symlink_metadata(&part) {
            Ok(md) if md.is_dir() => std::fs::remove_dir_all(&part),
            _ => Ok(()),
        }
    }

    fn resume_staged(&self, journaled: bool, all_done: bool) {
        if self.single {
            return;
        }
        // The journal's decision stands, but for one case: a staged job whose tree is no longer
        // in `.ava-part` while the root is there and every file is done was renamed into place
        // by an earlier run that ended before it could say so (the Done record, or the JobDone,
        // lost to a crash or a dropped session): it is finished in place. A root that appeared
        // with the tree still in `.ava-part` stays staged, so the finish refuses it (ERR_EXISTS)
        // as the C receiver does, instead of calling files done where they are not.
        let part = part_of(&self.root);
        // (The C receiver's `staged_tree_landed`.)
        let renamed = all_done && self.root.is_dir() && !part.exists();
        self.staged.store(journaled && !renamed, Ordering::Relaxed);
    }
}

/// How one receive runs: the grant, the job's flags, where its journal lives, and the
/// caller's progress counters and cancel switch.
pub struct RecvOptions {
    /// The job's credit grant in bytes (SPEC.md §12.4): sent in the `JobOpenAck` of an upload,
    /// as `JobOpen` ext `credit` for a download, or as a `Credit` frame for a `Resume`.
    pub credit: u64,
    /// The job's flags; recorded in the journal's Open so a job reopened with different
    /// flags is refused/replaced exactly as the C receiver does.
    pub flags: u32,
    /// The jobs directory (SPEC.md §14.3); the job's own directory is
    /// [`journal::job_dir`] inside it.
    pub jobs_dir: PathBuf,
    /// Must equal `flags & JF_ORDERED != 0`.
    pub ordered: bool,
    /// Counters the receive loop updates as the job runs, for the caller to read.
    pub progress: Arc<Progress>,
    /// Set to true to cancel: the receive loop sends `JobCancel(ERR_CANCELLED)` and returns
    /// [`SendError::Cancelled`].
    pub cancel: Arc<AtomicBool>,
    /// How long a job may go without any progress (a data frame, a root, a finished disk
    /// batch or write) while the sender still owes bytes before the receiver ends it with
    /// `ERR_STALLED`. `None` = `PROGRESS_DEADLINE` (3 x the default
    /// `dead_after`), or `RESUME_PROGRESS_DEADLINE` for a resumed job. When set, it is also how
    /// long a `receive_job` waits between manifest pages (else `RECEIVER_SILENT_FATAL`).
    pub progress_deadline: Option<Duration>,
}

/// What a finished receive reports.
#[derive(Debug, Clone)]
pub struct RecvReport {
    /// The number of files in the job's manifest.
    pub files: u32,
    /// The total size of the manifest's files, in bytes.
    pub bytes: u64,
    /// The job's manifest.
    pub manifest: Arc<Manifest>,
}

fn proto(e: impl std::fmt::Display) -> SendError {
    SendError::Protocol(e.to_string())
}

/// `PathError` → wire mapping (documented in `manifest.rs`): a gap is a
/// malformed manifest (`ERR_PROTOCOL`); every other variant is an invalid path
/// (`ERR_PATH`). Used for manifest validation on the receiver path.
fn wire_path(e: manifest::PathError) -> SendError {
    let status = match e {
        manifest::PathError::Gap(_)
        | manifest::PathError::SizeOverflow
        | manifest::PathError::TooMany => gen::ERR_PROTOCOL,
        _ => gen::ERR_PATH,
    };
    SendError::Refused {
        status,
        message: e.to_string(),
    }
}

/// The next inbox event: the session ending is an error (a job that stops reading is the
/// backpressure; an ended session ends the job).
async fn next(link: &mut JobLink) -> Result<Inbound, SendError> {
    match link.rx.recv().await {
        Some(Inbound::Closed(why)) => Err(SendError::Disconnected(why)),
        None => Err(SendError::Disconnected("the session ended".into())),
        Some(ev) => Ok(ev),
    }
}

/// Collects manifest pages until ManifestEnd; checks the end. The receiver learns the
/// manifest from the peer every time — the on-disk `manifest` file is written for the C
/// side's resume, never read back by Rust. The responder acks before its
/// pages, the opener's ack confirms the open, so a JobOpenAck may come first either way.
///
/// Each page is checked as it arrives (ids consecutive, at most `MAX_ENTRIES` in all,
/// SPEC.md §11.7), so an endless manifest is refused instead of buffered. A `JobCancel` ends
/// the job as it does in the data phase, and a peer that sends no page (or ack) for `silent`
/// is stalled: it is told `JobCancel(ERR_STALLED)` and the job ends, so it cannot hold the
/// job (and its destination) for the whole life of a session it keeps alive with pings.
/// With `after_ack`, that clock starts only at the `JobOpenAck`: a download's sender walks its
/// source before it acks, for as long as that takes, and the link's own liveness covers a peer
/// that is gone meanwhile.
async fn read_manifest(
    link: &mut JobLink,
    silent: Duration,
    after_ack: bool,
    cancel: Option<&AtomicBool>,
) -> Result<Manifest, SendError> {
    let mut pages = Vec::new();
    let mut entries = 0usize;
    // Entries of a list that is not this run's, see below.
    let mut passed = 0usize;
    // The sender has answered this run's `JobOpen`. What it sent before that may be about the run before, its whole list
    // included, and only an older node sends this run's list that early: that one is kept until the answer.
    let mut answered = !after_ack;
    let mut early: Option<(Manifest, Option<u32>)> = None;
    let far = tokio::time::Instant::now() + Duration::from_secs(365 * 24 * 3600);
    let mut deadline = if after_ack {
        far
    } else {
        tokio::time::Instant::now() + silent
    };
    loop {
        let got = tokio::select! {
            f = tokio::time::timeout_at(deadline, next_ctl(link)) => Some(f),
            () = cancelled(cancel) => None,
        };
        let Some(got) = got else {
            let _ = tokio::time::timeout(
                Duration::from_secs(2),
                link.control.send(&JobCancel {
                    job_id: link.job_id,
                    reason: gen::ERR_CANCELLED,
                }),
            )
            .await;
            return Err(SendError::Cancelled);
        };
        let Ok(f) = got else {
            let why = format!(
                "the manifest stalled: nothing for {:.1} s while the sender is still connected",
                silent.as_secs_f64()
            );
            let _ = tokio::time::timeout(
                Duration::from_secs(2),
                link.control.send(&JobCancel {
                    job_id: link.job_id,
                    reason: gen::ERR_STALLED,
                }),
            )
            .await;
            return Err(SendError::Disconnected(why));
        };
        let f = f?;
        match f.ty {
            ManifestPage::TYPE => {
                let p = f.decode::<ManifestPage>().map_err(proto)?;
                // An empty folder's list is one page without entries. More of them say nothing, without end.
                if p.entries.is_empty() && !pages.is_empty() {
                    return Err(SendError::Protocol(
                        "a manifest page without entries".into(),
                    ));
                }
                // Stopped while its list was on the way and opened again on the same session, a download still gets the
                // rest of that list before its own, which begins with file 0. (A newer node's answer, which comes first,
                // tells them apart; an older one's does not.)
                let first = p.entries.first().map_or(0, |e| e.file_id);
                if after_ack && first == 0 {
                    pages.clear();
                    entries = 0;
                } else if after_ack && pages.is_empty() {
                    passed += p.entries.len();
                    if passed <= manifest::MAX_ENTRIES {
                        continue; // without a new deadline: it must not go on for ever
                    }
                }
                entries = manifest::page_continues(entries, &p).map_err(wire_path)?;
                pages.push(p);
                deadline = tokio::time::Instant::now() + silent;
            }
            ManifestEnd::TYPE => {
                let e: ManifestEnd = f.decode().map_err(proto)?;
                if passed > 0 && pages.is_empty() && e.files > 0 {
                    continue; // that list's end
                }
                let m = Manifest::from_pages(std::mem::take(&mut pages)).map_err(wire_path)?;
                let fits =
                    m.files() == e.files && m.bytes() == e.bytes && m.hash() == e.manifest_hash;
                if !answered {
                    (entries, passed) = (0, 0);
                    early = fits.then_some((m, e.first_seq));
                    continue;
                }
                if !fits {
                    return Err(SendError::Protocol(
                        "the manifest does not match its end".into(),
                    ));
                }
                // Both would be written to one file, and both reported received.
                if m.has_twins() {
                    return Err(SendError::Protocol(
                        "the manifest names a path twice".into(),
                    ));
                }
                link.first_seq = e.first_seq;
                return Ok(m);
            }
            JobOpenAck::TYPE => {
                let a: JobOpenAck = f.decode().map_err(proto)?;
                if !link.answers(&a) {
                    continue;
                }
                answered = true;
                if a.run.is_some() {
                    pages.clear(); // what came before it was an earlier run's
                    (entries, passed) = (0, 0);
                    early = None;
                }
                if a.status != gen::STATUS_OK {
                    return Err(SendError::Refused {
                        status: a.status,
                        message: a.message.unwrap_or_default(),
                    });
                }
                if let Some((m, first_seq)) = early.take() {
                    if m.has_twins() {
                        return Err(SendError::Protocol(
                            "the manifest names a path twice".into(),
                        ));
                    }
                    link.first_seq = first_seq;
                    return Ok(m);
                }
                deadline = tokio::time::Instant::now() + silent;
            }
            // (One before the answer is about the run before, as in `open_upload`.)
            JobCancel::TYPE | JobDone::TYPE if answered => {
                if let Some(e) = ended_by_sender(&f)? {
                    return Err(e);
                }
            }
            _ => {}
        }
    }
}

/// Returns once `cancel` is set (never without one). Polled, as the data phase does each tick.
async fn cancelled(cancel: Option<&AtomicBool>) {
    let Some(c) = cancel else {
        return std::future::pending().await;
    };
    while !c.load(Ordering::Relaxed) {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// How the sender ended the job: a `JobCancel` with its reason, or a `JobDone` that is not OK (the C
/// sender's way to say it could not read the source).
fn ended_by_sender(f: &crate::conn::Frame) -> Result<Option<SendError>, SendError> {
    if f.ty == JobDone::TYPE {
        let d: JobDone = f.decode().map_err(proto)?;
        return Ok((d.status != gen::STATUS_OK).then(|| SendError::Refused {
            status: d.status,
            message: d
                .message
                .unwrap_or_else(|| "the sender ended the job".into()),
        }));
    }
    let c: JobCancel = f.decode().map_err(proto)?;
    Ok(Some(match c.reason {
        gen::STATUS_OK | gen::ERR_CANCELLED => SendError::Refused {
            status: gen::ERR_CANCELLED,
            message: "the sender cancelled".into(),
        },
        status => SendError::Refused {
            status,
            message: "the sender ended the job".into(),
        },
    }))
}

/// The opener side of a download (SPEC.md §11.5): JobOpen{JOB_DOWNLOAD, root = the source
/// on the peer, ext credit = the grant} → manifest. The lanes are joined first, so they
/// are already up when the responder adopts them.
pub async fn download_open(
    link: &mut JobLink,
    src_root: &str,
    flags: u32,
    credit: u64,
) -> Result<Arc<Manifest>, SendError> {
    download_open_until(link, src_root, flags, credit, None).await
}

/// `download_open` that a `cancel` ends too: the other side may take long to walk its source.
async fn download_open_until(
    link: &mut JobLink,
    src_root: &str,
    flags: u32,
    credit: u64,
    cancel: Option<&AtomicBool>,
) -> Result<Arc<Manifest>, SendError> {
    link.only_when_paired()?;
    if let Some(op) = link.opener().cloned() {
        while link.lanes().len() < crate::governor::START_LANES as usize {
            op.open()
                .await
                .map_err(|e| SendError::Disconnected(e.to_string()))?;
        }
    }
    link.expect_credit(credit);
    let run = link.begin();
    let mut farewell = link.farewell();
    link.control
        .send(&JobOpen {
            job_id: link.job_id,
            kind: gen::JOB_DOWNLOAD,
            policy: 0,
            flags,
            root: src_root.into(),
            src: None,
            credit: Some(credit),
            run,
        })
        .await
        .map_err(|e| SendError::Disconnected(e.to_string()))?;
    let m = read_manifest(link, RECEIVER_SILENT_FATAL, true, cancel).await;
    farewell.over = knows(&m); // `download_run` goes on from here
    Ok(Arc::new(m?))
}

/// The opener side of a download, data phase: the map is answered, then `run`.
pub async fn download_run(
    link: &mut JobLink,
    manifest: Arc<Manifest>,
    need: Option<Need>,
    sink: Arc<dyn Sink>,
    o: RecvOptions,
) -> Result<RecvReport, SendError> {
    let mut farewell = link.farewell();
    let report = run(link, manifest, need, sink, o).await;
    farewell.over = knows(&report);
    report
}

/// The other side knows how this ended: well, by its own word, or cancelled here, which it has been told.
fn knows<T>(r: &Result<T, SendError>) -> bool {
    matches!(
        r,
        Ok(_) | Err(SendError::Cancelled | SendError::Refused { .. })
    )
}

/// One download from open to report: `download_open` then `download_run(None)`.
pub async fn download_job(
    link: &mut JobLink,
    src_root: &str,
    flags: u32,
    sink: Arc<dyn Sink>,
    mut o: RecvOptions,
) -> Result<RecvReport, SendError> {
    let credit = o.credit;
    let t0 = Instant::now();
    let m = download_open_until(link, src_root, flags, credit, Some(&o.cancel)).await?;
    if std::env::var_os("AVA1_TIMING").is_some() {
        crate::diag::line(format_args!(
            "ava1 download open (lanes, JobOpen, manifest): {:.0}ms",
            t0.elapsed().as_secs_f64() * 1000.0
        ));
    }
    o.flags = flags; // `run` reads only `o.flags`
    download_run(link, m, None, sink, o).await
}

/// The `JobOpen` flags this implementation knows (SPEC.md §11.8). `JF_OVERWRITE` is a `job.copy`
/// flag and `JF_READBACK` needs `CAP_READBACK`, which this receiver does not advertise.
pub(crate) const KNOWN_OPEN_FLAGS: u32 =
    gen::JF_SINGLE_FILE | gen::JF_ORDERED | gen::JF_UNSAFE_READ | gen::JF_MOVE;

/// Answers a `JobOpen` that carries a flag this receiver does not know with
/// `JobOpenAck{ERR_PROTOCOL}` (SPEC.md §11.8). `true` when it refused.
pub(crate) async fn refuse_unknown_flags(link: &mut JobLink, open: &JobOpen) -> bool {
    if open.flags & !KNOWN_OPEN_FLAGS == 0 {
        return false;
    }
    let _ = link
        .control
        .send(&JobOpenAck {
            job_id: open.job_id,
            status: gen::ERR_PROTOCOL,
            credit: 0,
            staged: 0,
            workers: 0,
            message: Some("unknown job flags".into()),
            run: open.run,
        })
        .await;
    true
}

/// The responder side of an upload (a host for uploads): the JobOpen already arrived.
/// The ack carries the job's absolute grant (the extra credit note: `Credit` frames are
/// incremental; only the ack sets the sender's window).
/// A `JobOpen` with a flag this receiver does not know is refused with `ERR_PROTOCOL` (§11.8).
pub async fn receive_job(
    link: &mut JobLink,
    open: JobOpen,
    sink: Arc<dyn Sink>,
    mut o: RecvOptions,
) -> Result<RecvReport, SendError> {
    if refuse_unknown_flags(link, &open).await {
        return Err(SendError::Refused {
            status: gen::ERR_PROTOCOL,
            message: "unknown job flags".into(),
        });
    }
    o.flags = open.flags; // The journal's Open records the job's flags
    link.expect_credit(o.credit);
    link.control
        .send(&JobOpenAck {
            job_id: link.job_id,
            status: gen::STATUS_OK,
            credit: o.credit,
            staged: 0,
            workers: 4,
            message: None,
            run: open.run,
        })
        .await
        .map_err(|e| SendError::Disconnected(e.to_string()))?;
    let mut farewell = link.farewell();
    // The manifest phase's silence limit: the caller's progress deadline when it set one (tests),
    // else the sender's own limit for a silent receiver.
    let silent = o.progress_deadline.unwrap_or(RECEIVER_SILENT_FATAL);
    let m = match read_manifest(link, silent, false, Some(&o.cancel)).await {
        Ok(m) => m,
        Err(e) => {
            farewell.over = true; // it hears the reason, here or from `read_manifest`
                                  // The ack is already out; the sender learns about a bad manifest through the
                                  // JobDone (its open loop reads both), not a second ack. A cancel (the sender's
                                  // own) or a stall (already answered with JobCancel) needs no JobDone.
            let status = match &e {
                SendError::Refused { status, .. } if *status == gen::ERR_CANCELLED => {
                    return Err(e)
                }
                SendError::Disconnected(_) | SendError::Cancelled => return Err(e),
                SendError::Refused { status, .. } => *status,
                _ => gen::ERR_PROTOCOL,
            };
            let _ = link
                .control
                .send(&JobDone {
                    job_id: link.job_id,
                    status,
                    files: 0,
                    bytes: 0,
                    message: Some(e.to_string()),
                    settling: None,
                })
                .await;
            return Err(e);
        }
    };
    let report = run(link, Arc::new(m), None, sink, o).await;
    farewell.over = true; // `run` has said how it ended
    report
}

/// The responder side of a `Resume` (SPEC.md §11.5): the stored manifest is already in hand, so
/// there is no ack or manifest exchange — the job's `JobMap` goes out and the job continues
/// exactly as a `JobOpen` resume would (journal replay, §13.4 re-check, map, data).
pub async fn resume_job(
    link: &mut JobLink,
    manifest: Manifest,
    sink: Arc<dyn Sink>,
    o: RecvOptions,
) -> Result<RecvReport, SendError> {
    // No ack carries the grant on this path, so it goes out as a `Credit` (SPEC.md §11.5).
    link.expect_credit(o.credit);
    link.control
        .send(&Credit {
            job_id: link.job_id,
            bytes: o.credit,
        })
        .await
        .map_err(|e| SendError::Disconnected(e.to_string()))?;
    run(link, Arc::new(manifest), None, sink, o).await
}

struct Large {
    /// The group CVs, shared with the sync batch: the batch syncs the very instance the
    /// loop puts CVs into (the outboard's shadow-rename model forbids a second instance
    /// of the same path), so puts and the batch's sync serialize behind this lock.
    hasher_cvs: Option<Arc<Mutex<Outboard>>>,
    written: RangeSet,
    durable: RangeSet,
    /// Every range taken since the file (re)started, durable ones included. `written` and `durable`
    /// leave out what a running batch holds, so only this tells a late duplicate.
    taken: RangeSet,
    root: Option<[u8; 32]>,
    /// A relay's root of a one-group file, hashed from the chunk as it passed through (nothing
    /// is kept to read back).
    single: Option<[u8; 32]>,
    /// Part of the file arrived damaged and was asked for again (SPEC.md §13.6). The sender sends the
    /// root again after it: `root` may be the one from before.
    asked: bool,
    /// `root` is from the journal, sent in an earlier session. It may finish the file; one that does not
    /// match is dropped, and the file waits for this session's.
    root_saved: bool,
    /// The root that did not match while a newer one may still come, and since when.
    old_root: Option<([u8; 32], Instant)>,
}

/// The outboard for a file of `groups` groups. Running out of descriptors is an error to
/// retry (it must not look like a missing outboard, which fails the commit for good); any other
/// failure leaves the file without one, as before.
fn open_outboard(path: &std::path::Path, groups: u64) -> Result<Option<Outboard>, SendError> {
    match Outboard::open(path, groups) {
        Ok(ob) => Ok(Some(ob)),
        Err(e) if is_fd_exhausted(&e) => Err(SendError::Source(e)),
        Err(_) => Ok(None),
    }
}

/// The state of the large file `id`, made when there is none yet.
fn large_of<'a>(
    large: &'a mut HashMap<u32, Large>,
    dir: &std::path::Path,
    m: &Manifest,
    id: u32,
) -> Result<&'a mut Large, SendError> {
    if !large.contains_key(&id) {
        let l = new_large(dir, m, id, large)?;
        large.insert(id, l);
    }
    Ok(large.get_mut(&id).expect("inserted above"))
}

/// The hashes of the files on the way are in memory, 32 bytes for each MiB. Room for this many groups of all of them
/// together (8 TiB) is more than any sender needs at once.
const MAX_HELD_GROUPS: usize = 2 * verify::MAX_OUTBOARD_GROUPS as usize;

fn new_large(
    dir: &std::path::Path,
    m: &Manifest,
    id: u32,
    held: &HashMap<u32, Large>,
) -> Result<Large, SendError> {
    let size = m
        .entry(id)
        .expect("an id the receiver validated against the manifest")
        .size;
    let in_memory: usize = held
        .values()
        .filter_map(|l| l.hasher_cvs.as_ref())
        .map(|ob| ob.lock().unwrap().in_memory())
        .sum();
    if in_memory > MAX_HELD_GROUPS {
        return Err(SendError::Protocol(
            "the sender has more bytes of large files on the way than a receiver keeps track of"
                .into(),
        ));
    }
    let hasher_cvs = if verify::groups(size) >= 2 {
        open_outboard(&dir.join(format!("{id}.ob")), verify::groups(size))?
            .map(|ob| Arc::new(Mutex::new(ob)))
    } else {
        None
    };
    Ok(Large {
        hasher_cvs,
        written: RangeSet::new(),
        durable: RangeSet::new(),
        taken: RangeSet::new(),
        root: None,
        single: None,
        asked: false,
        root_saved: false,
        old_root: None,
    })
}

/// A chunk of `len` bytes at `off` of a file of `size` must be group-aligned, inside the
/// file, and whole groups unless it ends the file.
fn check_chunk_range(size: u64, off: u64, len: u64) -> Result<(), SendError> {
    // An empty chunk carries nothing and describes nothing (an empty file has no chunks):
    // refused, or a peer could buffer one per aligned offset for free.
    if len == 0 && size > 0 {
        return Err(SendError::Protocol("an empty chunk".into()));
    }
    if !off.is_multiple_of(GROUP)
        || off > size
        || len > size - off
        || (!len.is_multiple_of(GROUP) && off + len != size)
    {
        return Err(SendError::Protocol("a chunk outside its file".into()));
    }
    Ok(())
}

/// What the ordered receiver does with a data frame about to enter its reorder buffer.
#[derive(Debug, PartialEq, Eq)]
enum Admit {
    Keep,
    /// Behind the cursor or already buffered: the bytes are of no use (credit still returns).
    Drop,
}

/// The most the ordered reorder buffer may hold, in credit windows. The sender writes in order,
/// so what waits here is what arrived ahead of a slower lane's frame; a peer that keeps sending
/// ahead of a frame it never sends would otherwise grow it without end (the credit is returned
/// on receipt).
const REORDER_WINDOWS: u64 = 4;

/// What one buffered entry costs against the cap: its bytes plus a fixed overhead for the map
/// node, so entries cannot be free whatever their size.
fn held_cost(len: u64) -> u64 {
    len.saturating_add(64)
}

/// Validates the key of a data frame before it is buffered: the file
/// must be a file of the manifest, the range inside it, the key at or past the cursor (or, for
/// a file reset behind the cursor, at or past that file's own next offset in `behind`) and not
/// already held, and the buffer within `REORDER_WINDOWS` of credit.
#[allow(clippy::too_many_arguments)]
fn admit_ordered(
    m: &Manifest,
    cursor: (u32, u64),
    behind: &BTreeMap<u32, u64>,
    held: &BTreeMap<(u32, u64), Held>,
    held_bytes: u64,
    credit: u64,
    file_id: u32,
    off: u64,
    len: u64,
    whole: bool,
) -> Result<Admit, SendError> {
    let e = m
        .entry(file_id)
        .filter(|e| e.kind == gen::ENTRY_FILE)
        .ok_or_else(|| {
            SendError::Protocol(format!("a frame names {file_id}, which is not a file here"))
        })?;
    if whole {
        if off != 0 || len != e.size {
            return Err(SendError::Protocol(
                "a bundled file of the wrong size".into(),
            ));
        }
    } else {
        check_chunk_range(e.size, off, len)?;
    }
    let passed = match behind.get(&file_id) {
        Some(&next) => off < next,
        None => (file_id, off) < cursor,
    };
    if passed || held.contains_key(&(file_id, off)) {
        return Ok(Admit::Drop);
    }
    if held_bytes.saturating_add(held_cost(len)) > credit.saturating_mul(REORDER_WINDOWS) {
        return Err(SendError::Protocol(
            "the ordered sender ran too far ahead of a frame it has not sent".into(),
        ));
    }
    Ok(Admit::Keep)
}

/// A chunk (SPEC.md §12.2, the C receiver's ava1_apply_chunk): inside the file, group
/// aligned, whole groups unless it ends the file. A wire-supplied id the manifest does
/// not carry is a protocol error — never a panic.
#[allow(clippy::too_many_arguments)]
async fn apply_chunk(
    hold: &DirLock,
    sink: &Arc<dyn Sink>,
    m: &Arc<Manifest>,
    dir: &std::path::Path,
    large: &mut HashMap<u32, Large>,
    id: u32,
    off: u64,
    data: Vec<u8>,
    hashes: Option<Hashes>,
) -> Result<(), SendError> {
    let len = data.len() as u64;
    let size = chunk_file(m, id, off, len)?;
    let l = large_of(large, dir, m, id)?;
    // A late duplicate (a sender requeues the frames of a dead lane, though they may have arrived).
    // The batch that holds the first copy may be renaming the part file: written again, the chunk
    // would leave a new part file beside the finished one.
    if !sink.transient_relay() && l.taken.covers(off, off + len) {
        return Ok(());
    }
    let s2 = sink.clone();
    let data = Arc::new(data);
    let d2 = data.clone();
    blocking(hold, move || s2.write_at(id, off, &d2))
        .await
        .map_err(proto)??;
    // The CVs are hashed before the outboard's lock is taken (BLAKE3 is the slow part);
    // the batch task's sync holds the lock only for the shadow rename, never for a hash.
    let hashes = hashes.unwrap_or_else(|| verify::group_hashes(size, off, &data));
    if let Some(ob) = l.hasher_cvs.as_ref() {
        let mut ob = ob.lock().unwrap();
        for (k, cv) in hashes.iter().enumerate() {
            ob.put(off / GROUP + k as u64, cv)?;
        }
    }
    if sink.transient_relay() && verify::groups(size) < 2 && off == 0 && len == size {
        l.single = hashes.first().copied();
    }
    l.written.insert(off, off + len);
    l.taken.insert(off, off + len);
    Ok(())
}

/// The size of the file a chunk is of, once the chunk is known to be a whole-group range inside it.
fn chunk_file(m: &Manifest, id: u32, off: u64, len: u64) -> Result<u64, SendError> {
    let Some(e) = m.entry(id) else {
        return Err(SendError::Protocol(format!(
            "a chunk names file {id}, which this manifest has none of"
        )));
    };
    if e.kind != gen::ENTRY_FILE {
        return Err(SendError::Protocol(format!(
            "a chunk names {id}, which is not a file"
        )));
    }
    check_chunk_range(e.size, off, len)?;
    Ok(e.size)
}

/// What each group of some bytes hashes to.
type Hashes = Vec<[u8; 32]>;

/// A run of a chunk's groups that all arrived whole, or all damaged.
struct Run {
    off: u64,
    len: u64,
    /// The bytes and what each group hashes to (unknown when the chunk carried no hashes); `None`: damaged.
    whole: Option<(Vec<u8>, Option<Hashes>)>,
}

/// Compares a chunk with the hashes it carries (SPEC.md §13.6). A chunk without them, from an older sender or
/// one that cannot read a range again, is one whole run: its file is checked at the commit.
fn check_chunk(m: &Manifest, c: Chunk) -> Result<Vec<Run>, SendError> {
    let (off, len) = (c.offset, c.data.len() as u64);
    let size = chunk_file(m, c.file_id, off, len)?;
    let Some(sent) = c.cvs else {
        let whole = Some((c.data, None));
        return Ok(vec![Run { off, len, whole }]);
    };
    let here = verify::group_hashes(size, off, &c.data);
    if sent.len() != here.len() * 32 {
        return Err(SendError::Protocol(format!(
            "a chunk of {} groups carries {} bytes of hashes",
            here.len(),
            sent.len()
        )));
    }
    let good: Vec<bool> = here
        .iter()
        .zip(sent.chunks(32))
        .map(|(h, s)| h == s)
        .collect();
    if good.iter().all(|g| *g) {
        let whole = Some((c.data, Some(here)));
        return Ok(vec![Run { off, len, whole }]);
    }
    let mut runs = Vec::new();
    let mut from = 0;
    while from < good.len() {
        let n = good[from..]
            .iter()
            .take_while(|g| **g == good[from])
            .count();
        let (a, b) = (
            from * GROUP as usize,
            ((from + n) * GROUP as usize).min(c.data.len()),
        );
        runs.push(Run {
            off: off + a as u64,
            len: (b - a) as u64,
            whole: good[from].then(|| (c.data[a..b].to_vec(), Some(here[from..from + n].to_vec()))),
        });
        from += n;
    }
    Ok(runs)
}

/// Asks the sender for bytes that arrived damaged, and only for them (SPEC.md §13.6).
async fn ask_again(
    control: &ConnTx,
    job_id: [u8; 16],
    m: &Manifest,
    pg: &Progress,
    id: u32,
    off: u64,
    len: u64,
) -> Result<(), SendError> {
    let blocks = len.div_ceil(GROUP);
    let all = pg.damaged_blocks.fetch_add(blocks, Ordering::Relaxed) + blocks;
    let tries = pg.damage.lock().unwrap().blocks_damaged(id, off, len);
    let path = m.entry(id).map_or("", |e| e.path.as_str());
    let over = tries >= crate::damage::BLOCK_TRIES;
    if over || crate::damage::logged(all) {
        crate::diag::line(format_args!(
            "[ava1] receiver: job {}: {path} (file {id}) arrived damaged at bytes {off}..{} (time {tries} \
             in a row, {all} blocks in this job)",
            crate::hex::encode(&job_id[..4]),
            off + len
        ));
    }
    if over {
        pg.damage.lock().unwrap().file_done(id);
        return Err(SendError::Refused {
            status: gen::ERR_VERIFY,
            message: crate::damage::block_gives_up(path, off),
        });
    }
    control
        .send(&gen::FileRetry {
            job_id,
            file_id: id,
            reason: gen::RETRY_VERIFY,
            offset: Some(off),
            len: Some(len),
        })
        .await
        .map_err(|e| SendError::Disconnected(e.to_string()))
}

/// Asks the sender for a whole file again. A file that never matches its hash ends the job here: the
/// counts are the caller's ([`Progress::damage`]), so a sender that starts anew does not start them over.
async fn ask_whole(
    control: &ConnTx,
    job_id: [u8; 16],
    m: &Manifest,
    pg: &Progress,
    id: u32,
    reason: u16,
) -> Result<(), SendError> {
    let all = pg.files_restarted.fetch_add(1, Ordering::Relaxed) + 1;
    let (path, size) = m.entry(id).map_or(("", 0), |e| (e.path.as_str(), e.size));
    pg.unchanged(path);
    let failed = if reason == gen::RETRY_VERIFY {
        pg.damage.lock().unwrap().file_failed(id)
    } else {
        0
    };
    let over = failed >= crate::damage::FILE_TRIES;
    if over || crate::damage::logged(all) {
        crate::diag::line(format_args!(
            "[ava1] receiver: job {}: {path} (file {id}, {size} bytes) starts over: {} ({all} files in this job)",
            crate::hex::encode(&job_id[..4]),
            if reason == gen::RETRY_VERIFY {
                format!("what arrived does not match its hash (time {failed})")
            } else {
                "its length is not the listed one".to_string()
            }
        ));
    }
    if over {
        pg.damage.lock().unwrap().file_done(id);
        return Err(SendError::Refused {
            status: gen::ERR_VERIFY,
            message: crate::damage::file_gives_up(path),
        });
    }
    control
        .send(&gen::FileRetry {
            job_id,
            file_id: id,
            reason,
            offset: None,
            len: None,
        })
        .await
        .map_err(|e| SendError::Disconnected(e.to_string()))
}

/// One entry of the ordered reorder buffer: a chunk (with its groups' hashes, when they were checked on
/// arrival) or, `whole`, a bundle record.
struct Held {
    whole: bool,
    data: Vec<u8>,
    hashes: Option<Hashes>,
}

/// Feeds one entry of the ordered reorder buffer to the sink: a chunk, or a bundle record
/// (`whole`) whose root was checked when it arrived, so the whole-file write is sound without
/// the chunk machinery.
#[allow(clippy::too_many_arguments)]
async fn feed_ordered(
    hold: &DirLock,
    sink: &Arc<dyn Sink>,
    m: &Arc<Manifest>,
    dir: &Path,
    large: &mut HashMap<u32, Large>,
    pending_small: &mut Vec<u32>,
    small_held: &mut HashSet<u32>,
    (fid, off): (u32, u64),
    Held {
        whole,
        data,
        hashes,
    }: Held,
) -> Result<(), SendError> {
    if whole {
        let s2 = sink.clone();
        blocking(hold, move || s2.write_whole(fid, &data))
            .await
            .map_err(proto)??;
        pending_small.push(fid);
        small_held.insert(fid);
        Ok(())
    } else {
        apply_chunk(hold, sink, m, dir, large, fid, off, data, hashes).await
    }
}

/// Starts a large file over once a batch has journaled its Reset (a root mismatch), and only
/// then asks the sender for it again: whatever the sender resends lands in the fresh state, as
/// in the C receiver (`ava1_apply_reset` clears the file, then emits the retry). In an ordered
/// job the cursor has passed the file, so its resend is admitted and fed through `behind`.
#[allow(clippy::too_many_arguments)]
async fn reset_large(
    control: &ConnTx,
    job_id: [u8; 16],
    m: &Manifest,
    pg: &Progress,
    large: &mut HashMap<u32, Large>,
    ordered: bool,
    cursor: &mut (u32, u64),
    behind: &mut BTreeMap<u32, u64>,
    id: u32,
) -> Result<(), SendError> {
    large.remove(&id);
    if ordered {
        if cursor.0 == id {
            *cursor = (id, 0);
        } else if (id, 0) < *cursor {
            behind.insert(id, 0);
        }
    }
    ask_whole(control, job_id, m, pg, id, gen::RETRY_VERIFY).await
}

/// What a relay holds as the root of a finished file, to compare with the root the source
/// announced: the root of the chunks that passed through it (the CVs of a file of several
/// groups, the hash of a one-group file) or, when part of the file never passed through here
/// (the destination already had it), the announced root itself, which the destination checks
/// over the complete file.
fn relay_root(
    groups: u64,
    cvs: Option<Vec<[u8; 32]>>,
    single: Option<[u8; 32]>,
    announced: [u8; 32],
) -> [u8; 32] {
    if groups >= 2 {
        cvs.map_or(announced, |c| verify::root_from_cvs(&c))
    } else {
        single.unwrap_or(announced)
    }
}

/// From here on both sides are identical: journal, map, apply, sync, commit, finish
/// (SPEC.md §12.6, §13, §14).
///
/// The loop runs in `run_loop`; this wrapper joins the sync batch on every exit path.
/// A dropped handle detaches the task, and a detached batch keeps appending to the
/// job's journal after the job is gone — two writers against the journal's
/// single-writer directory if the peer reopens the same job id. Joining
/// cannot deadlock: the batch awaits only its own `spawn_blocking` I/O and the
/// control outbox, whose sends fail as soon as the session's writer task ends
/// (bounded by `dead_after`), never anything the run loop holds.
async fn run(
    link: &mut JobLink,
    m: Arc<Manifest>,
    need_hint: Option<Need>,
    sink: Arc<dyn Sink>,
    o: RecvOptions,
) -> Result<RecvReport, SendError> {
    // One receiver per job directory at a time. A retry that arrives while the run
    // it replaces is still in its end sequence (a session that dropped as the job finished;
    // a host's job task outlives its session) waits for it here, then replays the journal it
    // leaves — never two writers on one journal, and never one staging rename racing another
    // run's view of the destination.
    let dir = journal::job_dir(&o.jobs_dir, &link.job_id);
    let _running = Running::new(&dir);
    let (id, cancel) = (link.job_id, o.cancel.clone());
    let in_process = patiently(
        job_dir_lock(&dir).lock_owned(),
        &link.control,
        id,
        Some(&cancel),
    )
    .await?;
    // Then the advisory lock for other processes on the same jobs directory (a blocking wait,
    // so on the blocking pool), taken only by whoever holds the in-process one.
    let other = tokio::task::spawn_blocking(move || crate::fslock::lock(&dir.join("run")));
    let across = match patiently(other, &link.control, id, Some(&cancel))
        .await?
        .map_err(proto)?
    {
        Ok(l) => l,
        Err(e) => {
            let why = format!("the job's folder cannot be used: {e}");
            let e = SendError::Source(io::Error::new(e.kind(), why));
            tell_failure(link, &e).await;
            return Err(e);
        }
    };
    let dir_lock = Arc::new(DirHold {
        _across: across,
        _in_process: in_process,
    });
    let mut batch_handle: Option<tokio::task::JoinHandle<Result<BatchDone, SendError>>> = None;
    let mut peer_ended = false;
    let outcome = run_loop(
        link,
        m,
        need_hint,
        sink,
        o,
        &mut batch_handle,
        &dir_lock,
        &mut peer_ended,
    )
    .await;
    if let Some(h) = batch_handle.take() {
        let _ = h.await;
    }
    let Err(e) = outcome else { return outcome };
    if !peer_ended {
        tell_failure(link, &e).await;
    }
    Err(match e {
        // A path the sink will not write through (a symlink or a non-folder in the way, a path that is
        // not plain here), as for a bad manifest path.
        SendError::Source(e) if is_path_refused(&e) => SendError::Refused {
            status: gen::ERR_PATH,
            message: e.to_string(),
        },
        e => e,
    })
}

/// Why this side ended the job is the sender's to hear about: a JobDone with the cause, not a session that just goes quiet
/// until the sender gives up on it.
async fn tell_failure(link: &JobLink, e: &SendError) {
    let Some(status) = own_failure(e) else {
        return;
    };
    let done = JobDone {
        job_id: link.job_id,
        status,
        files: 0,
        bytes: 0,
        message: Some(match e {
            SendError::Refused { message, .. } => message.clone(),
            SendError::Source(e) => e.to_string(),
            e => e.to_string(),
        }),
        settling: None,
    };
    // Bounded: a peer that has stopped reading must not hold the job's directory.
    let _ = tokio::time::timeout(Duration::from_secs(2), link.control.send(&done)).await;
}

/// The status a failure of this side is reported under; `None` when the session or the caller ended it.
fn own_failure(e: &SendError) -> Option<u16> {
    match e {
        SendError::Source(e) if is_path_refused(e) => Some(gen::ERR_PATH),
        SendError::Source(e) if e.kind() == io::ErrorKind::StorageFull => Some(gen::ERR_NO_SPACE),
        SendError::Source(_) => Some(gen::ERR_IO),
        SendError::Protocol(_) => Some(gen::ERR_PROTOCOL),
        SendError::Refused { status, .. } => Some(*status),
        _ => None,
    }
}

/// The job directories whose runs have not returned yet. A directory's lock can be held for longer: by the file work that a
/// run left behind ([`patiently`]).
static RUNNING: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// A run's entry in [`RUNNING`].
struct Running(PathBuf);

impl Running {
    fn new(dir: &Path) -> Self {
        RUNNING.lock().unwrap().push(dir.into());
        Self(dir.into())
    }
    fn is(dir: &Path) -> bool {
        RUNNING.lock().unwrap().iter().any(|d| d == dir)
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let mut r = RUNNING.lock().unwrap();
        if let Some(i) = r.iter().position(|d| *d == self.0) {
            r.swap_remove(i);
        }
    }
}

/// Whether the job of directory `d` runs now, in this program or in another one that shares the jobs folder. `me` asks,
/// which is about to write where that job does. Work that a stopped run of it has left is waited for, as it may
/// still write there; but only as long as `me` runs itself, so no two can wait for each other.
fn runs_now(d: &Path, me: &Path) -> io::Result<bool> {
    while job_dir_lock(d).try_lock().is_err() {
        if Running::is(d) {
            return Ok(true);
        }
        if !Running::is(me) {
            return Err(io::Error::other("the run that asked has ended"));
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    Ok(crate::fslock::try_lock(&d.join("run"))?.is_none())
}

/// Held by a run for its whole life, and by the work it hands off (the sync batch, the
/// finish, the bundle writes), so that even a run whose future is dropped keeps its job
/// directory until its detached work has ended.
type DirLock = Arc<DirHold>;

/// The job directory's two locks: one for this process's runs, and an advisory file lock
/// (`<job dir>/run.lock`) for runs in other processes that share the jobs directory.
struct DirHold {
    _across: crate::fslock::FileLock,
    _in_process: tokio::sync::OwnedMutexGuard<()>,
}

/// The last look at a staged tree before it is renamed and called complete: a file of `files` that is not
/// there would otherwise be missing from a job that ended well. (In a merge a finished file is its owner's
/// to move or change.)
fn whole_tree(sink: &dyn Sink, m: &Manifest, files: &BTreeSet<u32>) -> io::Result<()> {
    if !sink.resume_key().is_some_and(|(_, staged)| staged) {
        return Ok(());
    }
    let gone = sink.missing(files);
    let Some(e) = gone.first().and_then(|id| m.entry(*id)) else {
        return Ok(());
    };
    Err(io::Error::other(format!(
        "{} of the files in .ava-part are missing or incomplete, {:.100} first; they are sent again when \
         the job is resumed",
        gone.len(),
        e.path
    )))
}

/// Blocking work of a run that holds the job directory until it ends: a run whose future is dropped
/// leaves it running, and the next attempt must not start among its writes.
fn blocking<T: Send + 'static>(
    hold: &DirLock,
    f: impl FnOnce() -> T + Send + 'static,
) -> tokio::task::JoinHandle<T> {
    let hold = hold.clone();
    tokio::task::spawn_blocking(move || {
        let _hold = hold;
        f()
    })
}

/// Waits for file work that can take minutes (a check of 100 GB on a hard disk, a folder another run still holds). The
/// sender hears a Status now and then, or it would take the receiver for lost, and a cancel ends the wait: the work itself
/// goes on to its end by itself, and keeps the job directory until then.
async fn patiently<T>(
    work: impl std::future::Future<Output = T>,
    control: &ConnTx,
    job_id: [u8; 16],
    cancel: Option<&AtomicBool>,
) -> Result<T, SendError> {
    wait_for(work, control, job_id, cancel, true).await
}

/// `needed`: without the sender there is nothing to go on with. Not so once every byte is here.
async fn wait_for<T>(
    work: impl std::future::Future<Output = T>,
    control: &ConnTx,
    job_id: [u8; 16],
    cancel: Option<&AtomicBool>,
    needed: bool,
) -> Result<T, SendError> {
    tokio::pin!(work);
    let start = tokio::time::Instant::now() + STATUS_EVERY;
    let mut tell = tokio::time::interval_at(start, STATUS_EVERY);
    loop {
        tokio::select! {
            r = &mut work => return Ok(r),
            () = cancelled(cancel) => {
                let gone = JobCancel { job_id, reason: gen::ERR_CANCELLED };
                let _ = tokio::time::timeout(Duration::from_secs(2), control.send(&gone)).await;
                return Err(SendError::Cancelled);
            }
            _ = tell.tick() => {
                let status = gen::Status { job_id, bottleneck: gen::BN_NONE, workers: 4, ..Default::default() };
                if let (Err(e), true) = (control.send(&status).await, needed) {
                    return Err(SendError::Disconnected(e.to_string()));
                }
            }
        }
    }
}

/// Two ways to write one path: 1.0.35 kept it in the journal as the application gave it.
fn one_place(a: &str, b: &str) -> bool {
    Path::new(a).components().eq(Path::new(b).components())
}

/// Drops the unfinished job of directory `dir`, which nobody runs, and what it has in the unfinished folder of `root`.
pub(crate) fn drop_job(dir: &Path, root: &Path) -> io::Result<()> {
    let lock = job_dir_lock(dir);
    let here = lock.try_lock();
    if here.is_err() || crate::fslock::try_lock(&dir.join("run"))?.is_none() {
        return Err(io::Error::new(
            io::ErrorKind::ResourceBusy,
            "the unfinished transfer there is still closing",
        ));
    }
    let part = part_of(root);
    if std::fs::symlink_metadata(&part).is_ok_and(|m| m.is_dir()) {
        std::fs::remove_dir_all(&part)?;
    }
    std::fs::remove_dir_all(dir)
}

/// The in-process lock of the job directory `dir`.
fn job_dir_lock(dir: &Path) -> Arc<tokio::sync::Mutex<()>> {
    type Locks = Mutex<HashMap<PathBuf, std::sync::Weak<tokio::sync::Mutex<()>>>>;
    static LOCKS: std::sync::OnceLock<Locks> = std::sync::OnceLock::new();
    let mut locks = LOCKS.get_or_init(Mutex::default).lock().unwrap();
    locks.retain(|_, w| w.strong_count() > 0);
    if let Some(l) = locks.get(dir).and_then(std::sync::Weak::upgrade) {
        return l;
    }
    let l = Arc::new(tokio::sync::Mutex::new(()));
    locks.insert(dir.to_path_buf(), Arc::downgrade(&l));
    l
}

/// The files for which `m` names another root than the list kept in the job's directory, and whether the two differ in
/// their roots at all (that list is then to be written anew).
fn other_roots(dir: &Path, m: &Manifest) -> (Vec<u32>, bool) {
    let Ok(was) = journal::read_manifest(dir) else {
        return (Vec::new(), true);
    };
    let pairs = || was.entries.iter().zip(&m.entries);
    let other = pairs()
        .enumerate()
        .filter(|(_, (a, b))| a.root.is_some() && b.root.is_some() && a.root != b.root)
        .map(|(i, _)| i as u32)
        .collect();
    (other, pairs().any(|(a, b)| a.root != b.root))
}

/// Whether the folder `root` can be the tree of a job that had all files of `m`: each that is there has its size and the time
/// that the receiver gave it (within 2 s, as some drives keep it).
fn can_be_its_tree(m: &Manifest, root: &Path) -> bool {
    let files = m.entries.iter().filter(|e| e.kind == gen::ENTRY_FILE);
    files
        .filter_map(|e| Some((e, std::fs::symlink_metadata(root.join(&e.path)).ok()?)))
        .all(|(e, md)| {
            let ours = match mtime_of(e) {
                Some(t) => md.modified().is_ok_and(|is| {
                    is.duration_since(t).unwrap_or_else(|e| e.duration()) <= Duration::from_secs(2)
                }),
                None => true,
            };
            md.is_file() && md.len() == e.size && ours
        })
}

/// A new job's journal, on the blocking pool: the manifest file (for the C side's resume),
/// then the journal and its Open.
async fn new_journal(
    hold: &DirLock,
    dir: &Path,
    m: &Arc<Manifest>,
    open: &JnlOpen,
) -> Result<Journal, SendError> {
    let (d2, m2, o2) = (dir.to_path_buf(), m.clone(), open.clone());
    blocking(hold, move || {
        journal::write_manifest(&d2, &m2)?;
        Journal::create(&d2, &o2)
    })
    .await
    .map_err(proto)?
    .map_err(SendError::from)
}

/// One journal append (a synced write) on the blocking pool; the journal comes back.
async fn append_blocking(
    hold: &DirLock,
    mut jnl: Journal,
    rec: Record,
) -> Result<Journal, SendError> {
    blocking(hold, move || jnl.append(&rec).map(|()| jnl))
        .await
        .map_err(proto)?
        .map_err(SendError::from)
}

/// The §13.4 re-check of one partial file, an error when it cannot be read at the moment: the groups of `ranges` whose bytes the sink still
/// holds and whose CV matches the outboard (a file of one group has no outboard: what reads
/// back counts). The groups are split among a few threads, each with one buffer of its own. Those in `before`
/// are not read: this run of the program has checked them already ([`checked_before`]).
fn recheck(
    sink: &dyn Sink,
    ob: Option<&Outboard>,
    id: u32,
    size: u64,
    ranges: &RangeSet,
    before: &RangeSet,
    stop: &AtomicBool,
) -> io::Result<RangeSet> {
    let groups: Vec<u64> = ranges
        .iter()
        .flat_map(|(s, e)| (s / GROUP..e.div_ceil(GROUP)).filter(move |g| g * GROUP < e))
        .collect();
    let threads = std::thread::available_parallelism()
        .map_or(1, |n| n.get())
        .clamp(1, RECHECK_PAR)
        .min(groups.len().max(1));
    let per = groups.len().div_ceil(threads).max(1);
    let unread: Mutex<Option<io::Error>> = Mutex::new(None); // the file is there, and cannot be read now
    let one = |part: &[u64]| -> Vec<u64> {
        let mut buf = vec![0u8; GROUP as usize];
        part.iter()
            .copied()
            .filter(|&g| {
                if stop.load(Ordering::Relaxed) || unread.lock().unwrap().is_some() {
                    return false; // cancelled: nobody asks for the result any more
                }
                let len = (size - g * GROUP).min(GROUP) as usize;
                if before.covers(g * GROUP, g * GROUP + len as u64)
                    && ob.is_some_and(|o| o.get(g).is_some())
                {
                    return true;
                }
                let b = &mut buf[..len];
                // It is there, and to send it again would not help: it could not be written either.
                let now = |e: &io::Error| {
                    crate::claim::passes(e) || e.kind() == io::ErrorKind::PermissionDenied
                };
                let read = match sink.read_at(id, g * GROUP, b) {
                    Err(e) if now(&e) => {
                        unread.lock().unwrap().get_or_insert(e);
                        false
                    }
                    r => r.is_ok(),
                };
                read && (verify::groups(size) < 2
                    || ob.and_then(|o| o.get(g)) == Some(verify::group_cv(b, g)))
            })
            .collect()
    };
    let good: Vec<u64> = if threads <= 1 {
        one(&groups)
    } else {
        std::thread::scope(|sc| {
            let hs: Vec<_> = groups.chunks(per).map(|p| sc.spawn(|| one(p))).collect();
            hs.into_iter()
                .flat_map(|h| h.join().expect("a re-check thread panicked"))
                .collect()
        })
    };
    let mut out = RangeSet::new();
    for g in good {
        out.insert(g * GROUP, (g * GROUP + GROUP).min(size));
    }
    match unread.into_inner().unwrap() {
        Some(e) => Err(e),
        None => Ok(out),
    }
}

/// The most threads one file's re-check reads and hashes on.
const RECHECK_PAR: usize = 4;

/// Sends the receiver's map (what it already has) to the sender.
async fn send_need(link: &mut JobLink, job_id: [u8; 16], need: &Need) -> Result<(), SendError> {
    for p in need.to_pages(job_id, gen::STATUS_OK) {
        link.control
            .send(&p)
            .await
            .map_err(|e| SendError::Disconnected(e.to_string()))?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)] // the last three are what `run` cleans up or reports by
async fn run_loop(
    link: &mut JobLink,
    m: Arc<Manifest>,
    need_hint: Option<Need>,
    sink: Arc<dyn Sink>,
    o: RecvOptions,
    batch_handle: &mut Option<tokio::task::JoinHandle<Result<BatchDone, SendError>>>,
    dir_lock: &DirLock,
    peer_ended: &mut bool,
) -> Result<RecvReport, SendError> {
    let job_id = link.job_id;
    o.progress.damage.lock().unwrap().of_list(m.hash());
    let mut tm = StageTimes::new();
    let dir = journal::job_dir(&o.jobs_dir, &job_id);
    // The setup's file work (the job directory, the journal, the §13.4 re-check) runs on the
    // blocking pool: a session's heartbeats share this runtime, and a re-check reads and hashes
    // every durable byte of every partial file.
    let d2 = dir.clone();
    patiently(
        blocking(dir_lock, move || std::fs::create_dir_all(&d2)),
        &link.control,
        job_id,
        Some(&o.cancel),
    )
    .await?
    .map_err(proto)??;
    // The destination root and the staging decision go into the journal's Open, decided by
    // the C receiver's rule (ava1_recv.c:380-430 decides, :1026-1040 writes); the sink
    // supplies both. The Open's kind is always JOB_DOWNLOAD here (this node takes
    // the bytes, whichever side opened the job), while the C node records the kind of the
    // JobOpen it received (JOB_UPLOAD), so neither side resumes a journal the other wrote.
    let (dest_root, staged) = sink.resume_key().unwrap_or((String::new(), false));
    let mut fresh = JnlOpen {
        job_id,
        manifest_hash: m.hash(),
        kind: gen::JOB_DOWNLOAD,
        flags: o.flags,
        staged: u8::from(staged),
        root: dest_root.clone(),
        owner: None,
    };
    // One file was asked for, and every entry would be written to its one path.
    if o.flags & gen::JF_SINGLE_FILE != 0
        && !(m.entries.len() == 1 && m.entries[0].kind == gen::ENTRY_FILE)
    {
        return Err(SendError::Refused {
            status: gen::ERR_PROTOCOL,
            message: "the source is not a single file".into(),
        });
    }
    // What the sink refuses of the manifest is refused before its journal and its stored copy
    // are written: a refused job leaves nothing on disk.
    sink.check(&m)?;
    if !sink.transient_relay() && !dest_root.is_empty() {
        let (jobs, me, m2, open) = (o.jobs_dir.clone(), dir.clone(), m.clone(), fresh.clone());
        patiently(blocking(dir_lock, move || {
            let busy = |d: &Path| runs_now(d, &me);
            let take = |staged| {
                crate::claim::take_names(&jobs, &me, &open.root, open.flags, staged, &m2, &busy)
            };
            let own = open.staged & 1 != 0;
            take(own)?;
            // A new folder comes to the place of `root` in the end. Nothing is there now, so another job has nothing there
            // either, and must not take this one's files for its own. And what the journal says counts in the end
            // (`resume_staged`): then the files go to the other place.
            match Journal::peek(&me) {
                _ if own => take(false),
                Ok(Some(was)) if was.staged & 1 != 0 => take(true),
                _ => Ok(()),
            }
        }), &link.control, job_id, Some(&o.cancel))
        .await?
        .map_err(proto)?
        .map_err(|e| SendError::Refused {
            status: gen::ERR_BUSY,
            message: format!("the record of another unfinished transfer cannot be used right now ({e}); try again"),
        })?;
    }
    let mut st = State::default();
    // A fresh job (no journal to replay, no relay hint) needs nothing from the sender's
    // map, so the (empty) map goes out BEFORE the journal and the sink's directories are
    // made durable: the sender's turnaround to its first data frame then overlaps that
    // setup (several drive-cache flushes on a Mac) instead of waiting behind it. Data that
    // arrives meanwhile waits in the inbox, which the credit window already bounds.
    let early_map = need_hint.is_none() && !sink.transient_relay();
    let mut need_sent = false;
    let (d2, root, single) = (
        dir.clone(),
        dest_root.clone(),
        o.flags & gen::JF_SINGLE_FILE != 0,
    );
    let (away, there, opened) = patiently(
        blocking(dir_lock, move || {
            let to = Path::new(&root);
            let away = !root.is_empty() && crate::drive::is_away(&d2, to, single);
            (away, root.is_empty() || to.exists(), Journal::open(&d2))
        }),
        &link.control,
        job_id,
        Some(&o.cancel),
    )
    .await?
    .map_err(proto)?;
    if away {
        return Err(SendError::Refused {
            status: gen::ERR_IO,
            message: "the drive with this transfer's files is not connected".into(),
        });
    }
    let (mut jnl, mut open_rec) = match opened {
        Ok((j, recs)) => {
            for r in &recs {
                st.apply(r);
            }
            match st.open.clone().filter(|jo| {
                // It ended, and its folder is gone since: an `.ava-part` there is another one's. It starts over.
                let gone = !there && jo.staged & 1 != 0 && st.finished == Some(gen::STATUS_OK);
                jo.kind == gen::JOB_DOWNLOAD
                    && jo.flags == o.flags
                    && one_place(&jo.root, &dest_root)
                    && jo.manifest_hash == m.hash()
                    && !gone
            }) {
                Some(jo) => {
                    // resume: replay + the recorded Open, staged as the Open says
                    let all_done =
                        m.entries.iter().enumerate().all(|(i, e)| {
                            e.kind != gen::ENTRY_FILE || st.done.contains(&(i as u32))
                        });
                    // Its folder may have reached its place just before the end was recorded. Or another job's is there.
                    let staged = jo.staged & 1 != 0;
                    let recorded = st.finished == Some(gen::STATUS_OK);
                    let own = if staged && all_done && !recorded {
                        let (m2, root) = (m.clone(), dest_root.clone());
                        patiently(
                            blocking(dir_lock, move || can_be_its_tree(&m2, Path::new(&root))),
                            &link.control,
                            job_id,
                            Some(&o.cancel),
                        )
                        .await?
                        .map_err(proto)?
                    } else {
                        true
                    };
                    sink.resume_staged(staged, all_done && own);
                    (j, jo)
                }
                None => {
                    drop(j); // one writer per directory: a different job
                    let landed = st.finished == Some(gen::STATUS_OK);
                    let old = st.open.take().filter(|jo| {
                        jo.kind == gen::JOB_DOWNLOAD && one_place(&jo.root, &dest_root)
                    });
                    let staged = old.as_ref().is_some_and(|jo| jo.staged & 1 != 0);
                    // The files of the old list, when it is the one the journal is about.
                    let list = journal::read_manifest(&dir)
                        .ok()
                        .filter(|l| old.as_ref().is_some_and(|jo| l.hash() == jo.manifest_hash));
                    // Its folder may have reached its place just before the end was recorded. Then the new list is taken
                    // up there, like after a finish that was.
                    let all_there = list.as_ref().is_some_and(|l| {
                        (0..l.entries.len() as u32).all(|i| !l.is_file(i) || st.done.contains(&i))
                    });
                    let own = fresh.staged != 0;
                    let mut placed = staged && landed;
                    if staged && !landed && all_there {
                        sink.resume_staged(true, true);
                        placed = sink.resume_key().is_some_and(|(_, s)| !s);
                        if !placed {
                            sink.resume_staged(own, false);
                        }
                    }
                    if let (Some(jo), Some(l), false) = (&old, &list, staged) {
                        // In a folder that was there the part files of the old list go: the new one may not have those
                        // files any more, and then nothing would ever find them again.
                        let (jo, l, ids) = (
                            jo.clone(),
                            l.clone(),
                            st.ranges.keys().copied().collect::<Vec<_>>(),
                        );
                        patiently(
                            blocking(dir_lock, move || crate::claim::drop_parts(&jo, &l, &ids)),
                            &link.control,
                            job_id,
                            Some(&o.cancel),
                        )
                        .await?
                        .map_err(proto)?;
                    }
                    if staged && !placed {
                        let s2 = sink.clone();
                        patiently(
                            blocking(dir_lock, move || s2.discard_staged()),
                            &link.control,
                            job_id,
                            Some(&o.cancel),
                        )
                        .await?
                        .map_err(proto)??;
                    }
                    if staged && (landed || placed) {
                        // Finished and in its place: the new list is taken up there. A sink that
                        // still staged would end with a second folder that cannot replace it.
                        if landed {
                            sink.resume_staged(true, true);
                        }
                        if let Some((_, s)) = sink.resume_key() {
                            fresh.staged = u8::from(s);
                        }
                    }
                    st = State::default(); // start over
                    if early_map {
                        send_need(link, job_id, &Need::default()).await?;
                        need_sent = true;
                    }
                    let j = new_journal(dir_lock, &dir, &m, &fresh).await?;
                    st.apply(&Record::Open(fresh.clone()));
                    (j, fresh.clone())
                }
            }
        }
        // It is there and cannot be read now (no descriptor left, a program that holds it): a new one in its place
        // would throw away all this job has.
        Err(e) if crate::claim::unknown(&e) => {
            return Err(SendError::Refused {
                status: gen::ERR_BUSY,
                message: format!(
                    "the record of this transfer ({}) cannot be read right now: {e}",
                    dir.join("journal").display()
                ),
            })
        }
        Err(_) => {
            if early_map {
                send_need(link, job_id, &Need::default()).await?;
                need_sent = true;
            }
            let j = new_journal(dir_lock, &dir, &m, &fresh).await?;
            st.apply(&Record::Open(fresh.clone()));
            (j, fresh.clone())
        }
    };
    // The manifest's hash leaves the files' roots out (SPEC.md §11.3). When it names another one than before, the source
    // has changed though its size and time have not: what is here of that file, finished or not, is the old one.
    let (d2, m2) = (dir.clone(), m.clone());
    let (other, relist) = if sink.transient_relay() || (st.done.is_empty() && st.ranges.is_empty())
    {
        (Vec::new(), false)
    } else {
        patiently(
            blocking(dir_lock, move || other_roots(&d2, &m2)),
            &link.control,
            job_id,
            Some(&o.cancel),
        )
        .await?
        .map_err(proto)?
    };
    sink.enable_log(&dir);
    let (s2, m2, d2, root) = (sink.clone(), m.clone(), dir.clone(), dest_root.clone());
    patiently(
        blocking(dir_lock, move || {
            s2.prepare(&m2)?;
            if !root.is_empty() {
                crate::drive::note(&d2, Path::new(&root));
            }
            Ok::<(), io::Error>(())
        }),
        &link.control,
        job_id,
        Some(&o.cancel),
    )
    .await?
    .map_err(proto)??;
    // Durable-by-log recovery (SPEC.md §15.7): files the journal calls done but not yet swept are made
    // again from the pack where a crash lost them and swept; the ones whose record is gone are reset
    // (and so resent). Before the map, so the sender is told the truth.
    {
        let (s2, st2) = (sink.clone(), st.clone());
        let lost = patiently(
            blocking(dir_lock, move || s2.recover_log(&st2)),
            &link.control,
            job_id,
            Some(&o.cancel),
        )
        .await?
        .map_err(proto)??;
        for id in lost {
            let rec = Record::Reset(id);
            st.apply(&rec);
            jnl = append_blocking(dir_lock, jnl, rec).await?;
        }
        let all = sweep_logged(Some(dir_lock), &sink, jnl, st, Sweep::All, &o.cancel);
        let (j, s) = patiently(all, &link.control, job_id, Some(&o.cancel)).await??;
        jnl = j;
        st = s;
        sink.log_cleanup();
    }
    // Finished files that were deleted since are sent again (SPEC.md §13.4). The journal is rewritten
    // in one step: without them, without a Done they void, and with the staging as it is now (a staged
    // tree that has reached its place is completed there, by every later run too).
    if !sink.transient_relay() && (!st.done.is_empty() || !other.is_empty()) {
        if let Some(id) = st.done.iter().find(|id| m.entry(**id).is_none()) {
            return Err(SendError::Protocol(format!(
                "the journal names file {id}, which this manifest has none of"
            )));
        }
        let (s2, d2) = (sink.clone(), st.done.clone());
        let mut gone = patiently(
            blocking(dir_lock, move || s2.missing(&d2)),
            &link.control,
            job_id,
            Some(&o.cancel),
        )
        .await?
        .map_err(proto)?;
        gone.extend(
            other
                .iter()
                .filter(|id| st.done.contains(id) || st.ranges.contains_key(id)),
        );
        if !gone.is_empty() {
            for id in gone {
                st.apply(&Record::Reset(id));
            }
            st.finished = None;
            if let Some((_, staged)) = sink.resume_key() {
                open_rec.staged = u8::from(staged);
            }
            let (o2, s2) = (open_rec.clone(), st.clone());
            jnl = patiently(
                blocking(dir_lock, move || jnl.compact(&o2, &s2).map(|()| jnl)),
                &link.control,
                job_id,
                Some(&o.cancel),
            )
            .await?
            .map_err(proto)??;
        }
    }

    if relist {
        let (d2, m2) = (dir.clone(), m.clone()); // once the journal has let go of those files
        patiently(
            blocking(dir_lock, move || journal::write_manifest(&d2, &m2)),
            &link.control,
            job_id,
            Some(&o.cancel),
        )
        .await?
        .map_err(proto)??;
    }

    if sink.transient_relay() {
        if let Some(hint) = &need_hint {
            st.done = hint.done.clone();
            st.ranges = hint.partial.clone();
        }
    }

    // Resume check (SPEC.md §13.4): every durable group of every partial file is re-hashed
    // against the sink and the outboard; a mismatch resets the file before the map.
    let mut large: HashMap<u32, Large> = HashMap::new();
    for (id, r) in st.ranges.clone() {
        let Some(e) = m.entry(id) else {
            // A journal id the manifest does not carry (corrupt state, or a hash
            // collision): an error ends the job, never a panic on the job task, as for an
            // unknown id on the wire.
            return Err(SendError::Protocol(format!(
                "the journal names file {id}, which this manifest has none of"
            )));
        };
        let size = e.size;
        let stop = o.cancel.clone();
        let (s2, path, relay, jobdir) = (
            sink.clone(),
            dir.join(format!("{id}.ob")),
            sink.transient_relay(),
            dir.clone(),
        );
        let ordered = o.ordered;
        let (ob, good, whole, cut) = patiently(
            blocking(dir_lock, move || {
                let ob = open_outboard(&path, verify::groups(size))?;
                let good = if relay {
                    r.clone()
                } else {
                    let before = checked_before(&*s2, &jobdir, id);
                    let good = recheck(&*s2, ob.as_ref(), id, size, &r, &before, &stop)?;
                    // Kept also when the session ends meanwhile: the next one goes on from here.
                    if verify::groups(size) >= REMEMBERED_GROUPS_MIN {
                        note_checked(&jobdir, id, good.iter());
                    }
                    good
                };
                let cut = !relay && stop.load(Ordering::Relaxed);
                // In an ordered job the sink holds a stream: only its beginning counts.
                let good = if ordered && !relay {
                    let mut first = RangeSet::new();
                    if let Some((0, e)) = good.iter().next() {
                        first.insert(0, e);
                    }
                    first
                } else {
                    good
                };
                let whole = good.covered() == r.covered();
                Ok::<_, SendError>((ob, good, whole, cut))
            }),
            &link.control,
            job_id,
            Some(&o.cancel),
        )
        .await?
        .map_err(proto)??;
        if cut {
            // Not all of it was looked at: that says nothing about the rest. The journal stays as it is.
            let gone = JobCancel {
                job_id,
                reason: gen::ERR_CANCELLED,
            };
            let _ = tokio::time::timeout(Duration::from_secs(2), link.control.send(&gone)).await;
            return Err(SendError::Cancelled);
        }
        if !whole {
            // What does not match its hash is sent again, and only that: every group stands for itself. (Two records:
            // cut off between them, the file starts over.)
            let mut recs = vec![Record::Reset(id)];
            if !good.is_empty() {
                recs.push(Record::Batch(JnlBatch {
                    files: Vec::new(),
                    ranges: good
                        .iter()
                        .map(|(s, e)| gen::FileRange {
                            file_id: id,
                            offset: s,
                            len: e - s,
                        })
                        .collect(),
                    roots: Vec::new(),
                    pack_len: None,
                    pack_offset: None,
                    pack_segment: None,
                }));
            }
            for rec in recs {
                st.apply(&rec);
                jnl = append_blocking(dir_lock, jnl, rec).await?;
            }
        }
        if good.is_empty() {
            st.ranges.remove(&id);
        } else {
            st.ranges.insert(id, good.clone());
        }
        large.insert(
            id,
            Large {
                hasher_cvs: ob.map(|o| Arc::new(Mutex::new(o))),
                written: RangeSet::new(),
                taken: good.clone(),
                durable: good,
                root: st.roots.get(&id).copied(),
                single: None,
                asked: false,
                root_saved: true,
                old_root: None,
            },
        );
    }
    // The sink cuts its stream back to the journal's state (the Stored zip's resume); a
    // sink that cannot gets a fresh job.
    if !sink.transient_relay() {
        let partial_of = |st: &State| -> BTreeMap<u32, RangeSet> {
            st.ranges
                .iter()
                .filter(|(id, rs)| !st.done.contains(id) && rs.covered() > 0)
                .map(|(id, rs)| (*id, rs.clone()))
                .collect()
        };
        let (s2, d2, p2) = (sink.clone(), st.done.clone(), partial_of(&st));
        let r = patiently(
            blocking(dir_lock, move || s2.position(&d2, &p2)),
            &link.control,
            job_id,
            Some(&o.cancel),
        )
        .await?
        .map_err(proto)?;
        if let Err(why) = r {
            crate::diag::line(format_args!(
                "ava1: the sink cannot resume this job ({why}); starting it over"
            ));
            let (d2, o2) = (dir.clone(), open_rec.clone());
            jnl = patiently(
                blocking(dir_lock, move || Journal::create(&d2, &o2)),
                &link.control,
                job_id,
                Some(&o.cancel),
            )
            .await?
            .map_err(proto)??;
            st = State::default();
            st.apply(&Record::Open(open_rec.clone()));
            large.clear();
            let s2 = sink.clone();
            patiently(
                blocking(dir_lock, move || {
                    s2.position(&BTreeSet::new(), &BTreeMap::new())
                }),
                &link.control,
                job_id,
                Some(&o.cancel),
            )
            .await?
            .map_err(proto)??;
        }
    }
    // Files the caller has elsewhere: they never come here, so nobody looks for them at the end.
    let elsewhere = need_hint.as_ref().map(|n| n.done.clone());
    // What the job still needs: the relay's hint when given, else the replayed
    // state after the resume check (built here, not in journal.rs).
    let need = match need_hint.clone() {
        Some(n) => n,
        None => Need {
            done: st.done.clone(),
            partial: st
                .ranges
                .iter()
                .filter(|(id, _)| !st.done.contains(id))
                .map(|(id, rs)| (*id, rs.clone()))
                .collect(),
            held: 0,
        },
    };
    // An ordered job's cursor must step over what is already durable: the relay's hint,
    // or the partial files of a resume (no frame will arrive for those bytes).
    let mut ordered_skip = if sink.transient_relay() {
        need_hint
    } else if o.ordered && !need.partial.is_empty() {
        Some(need.clone())
    } else {
        None
    };
    if !need_sent {
        send_need(link, job_id, &need).await?;
    }
    tm.setup_done();
    // Progress: the totals, and the durable counters seeded from the replay so a resumed
    // run reports what the journal already knows (the resume tests check bytes_durable on
    // the resumed run).
    let pg = o.progress.clone();
    pg.bytes_total.store(m.bytes(), Ordering::Relaxed);
    pg.files_total.store(m.files() as u64, Ordering::Relaxed);
    pg.files_durable
        .store(st.done.len() as u64, Ordering::Relaxed);
    pg.keep_changed(&m, |id| st.done.contains(&id));
    let mut durable_bytes = 0u64;
    for id in &st.done {
        let Some(e) = m.entry(*id) else {
            return Err(SendError::Protocol(format!(
                "the journal names file {id}, which this manifest has none of"
            )));
        };
        durable_bytes += e.size;
    }
    pg.bytes_durable.store(
        durable_bytes + st.ranges.values().map(|r| r.covered()).sum::<u64>(),
        Ordering::Relaxed,
    );

    let total_files = m.files() as usize;
    let mut done: BTreeSet<u32> = st.done.clone();
    let mut pending_small: Vec<u32> = Vec::new();
    // Small files handed to a write and not yet done: in a bundle write, written and pending,
    // or in the sync batch that is running. A duplicate record for one of them (a sender
    // requeues the frames of a lane that died before their Received came back, though they
    // may have arrived) is dropped like one for a done file (SPEC.md §15.2): writing it again
    // would truncate a file the batch may already have synced and journaled, and push the id
    // twice. Its frame is acknowledged and its credit returned as for any frame.
    let mut small_held: HashSet<u32> = HashSet::new();
    // A zero-byte file is already complete: its zero range yields no chunks and, in an
    // ordered download, no bundle either (the ordered sender sends every file as chunks),
    // so no frame will ever arrive to mark it done — and the ordered cursor would stall
    // on it forever, holding every later file up. Create the empty file up front and let
    // the first batch journal it durable (SPEC.md §12.6: done always follows Durable), so
    // it completes on its own whether or not anything arrives for it.
    let zero: BTreeSet<u32> = m
        .entries
        .iter()
        .enumerate()
        .filter(|(_, e)| e.kind == gen::ENTRY_FILE && e.size == 0)
        .map(|(i, _)| i as u32)
        .collect();
    for id in &zero {
        if done.contains(id) {
            continue; // a resume: the journal already made it durable
        }
        let (s2, id) = (sink.clone(), *id);
        patiently(
            blocking(dir_lock, move || s2.write_whole(id, &[])),
            &link.control,
            job_id,
            Some(&o.cancel),
        )
        .await?
        .map_err(proto)??;
        pending_small.push(id);
        small_held.insert(id);
    }
    let granted = o.credit;
    let mut credit_back = 0u64;
    let mut topped_up = false;
    // The credit still outstanding, exactly as the C receiver counts it (w_avail):
    // the grant, minus every frame received, plus every Credit frame sent back — the
    // sender's in-flight mirror. A job receiving more than `granted` in total is fine
    // (every returned Credit re-opens the window); only more than `granted` at once is
    // not (SPEC.md §12.4).
    let mut outstanding = granted;
    let mut last_batch = Instant::now();
    // The last moment the job moved: a data frame, a root, a finished write or batch.
    let mut last_progress = Instant::now();
    // A resume (the journal holds finished or partial files) may leave the sender hashing or
    // skipping what is durable for a long while without a frame, so it waits far longer.
    let progress_deadline = progress_limit(
        o.progress_deadline,
        !need.done.is_empty() || !need.partial.is_empty(),
    );
    // Whether the batch in flight had anything to sync (an empty one runs every SYNC_EVERY).
    let mut batch_worked = false;
    // Out-of-order frames wait here. The credit returns on receipt, so the window does not bound
    // them: `admit_ordered` refuses keys outside the manifest and the cursor, and caps the buffer
    // at `REORDER_WINDOWS` windows of the granted credit. `whole` says the entry is a
    // root-checked bundle record rather than a chunk.
    let mut reorder: BTreeMap<(u32, u64), Held> = BTreeMap::new();
    let mut cursor: (u32, u64) = (0, 0);
    // Files the cursor had passed when a root mismatch reset them: the resend is fed from offset 0
    // again, each file in its own order (the next offset it wants), while the cursor stays where
    // it is. Without this every resent chunk sat behind the cursor and was dropped: a hang.
    let mut behind: BTreeMap<u32, u64> = BTreeMap::new();
    let mut reorder_bytes = 0u64;
    let mut tick = tokio::time::interval(Duration::from_millis(50));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    // The journal and the applied state move into each sync batch and come back with it;
    // while a batch runs the loop never touches them, and the finish paths below only run
    // when no batch is in flight.
    let mut jnl = Some(jnl);
    let mut st = Some(st);
    // Small files inside the batch that is running (not yet in `done`).
    let mut inflight_small = 0usize;
    // Bundle writes in flight (unordered downloads): at most WRITE_PAR touch the disk at once.
    let mut writes: tokio::task::JoinSet<Result<BundleWritten, SendError>> =
        tokio::task::JoinSet::new();
    let write_gate = Arc::new(tokio::sync::Semaphore::new(WRITE_PAR));
    // The files a running batch reset (`BatchJob::resets`), started over here as they come.
    let (reset_tx, mut reset_rx) = tokio::sync::mpsc::unbounded_channel::<u32>();
    // A download's lanes are this side's to join, and as many as it opened are kept up. Not as many as are up now:
    // they may have died while the other side listed its folder, and it would stand still without one.
    let lanes_wanted = if link.opener().is_some() {
        crate::governor::START_LANES as usize
    } else {
        0
    };
    let mut lane_opening: Option<tokio::task::JoinHandle<()>> = None;
    let mut lane_tried = Instant::now();
    let mut no_lane_since: Option<Instant> = None;
    let mut told_status = Instant::now();
    let (mut arriving, mut frames_at) = link.data_rx();
    loop {
        if o.cancel.load(Ordering::Relaxed) {
            let _ = link
                .control
                .send(&JobCancel {
                    job_id,
                    reason: gen::ERR_CANCELLED,
                })
                .await;
            return Err(SendError::Cancelled);
        }
        // A job task never stops reading: the inbox is drained continuously and
        // disk work runs on spawn_blocking — including the sync batch, which runs on a task
        // of its own (`batch_handle`) while this loop keeps routing frames and answering the
        // peer; awaiting room on the control outbox is the backpressure, so a peer that
        // stops reading slows this loop — never a queue here.
        let ev = tokio::select! {
            ev = next(link) => Some(ev?),
            _ = tick.tick() => None,
            w = writes.join_next(), if !writes.is_empty() => {
                let w = w.expect("guarded by `!is_empty`").map_err(proto)??;
                tm.write_time += w.took;
                last_progress = Instant::now();
                credit_back += w.credit;
                for id in w.ok {
                    pending_small.push(id);
                }
                for (id, why) in w.retry {
                    small_held.remove(&id); // not written: the resend must be taken
                    ask_whole(&link.control, job_id, &m, &pg, id, why).await?;
                }
                None
            }
            Some(id) = reset_rx.recv() => {
                // All of it comes again: the cursor must wait for it, also for what was durable before.
                if let Some(skip) = ordered_skip.as_mut() {
                    skip.partial.remove(&id);
                }
                reset_large(&link.control, job_id, &m, &pg, &mut large, o.ordered, &mut cursor, &mut behind, id)
                    .await?;
                None
            }
            joined = join_batch(batch_handle), if batch_handle.is_some() => {
                let b = joined.expect("guarded by `is_some`");
                *batch_handle = None;
                tm.batch_done();
                // A batch hands its resets over before it returns: start them over before the
                // fold, which counts on it.
                while let Ok(id) = reset_rx.try_recv() {
                    if let Some(skip) = ordered_skip.as_mut() {
                        skip.partial.remove(&id);
                    }
                    reset_large(&link.control, job_id, &m, &pg, &mut large, o.ordered, &mut cursor, &mut behind, id)
                        .await?;
                }
                match b {
                    Ok(out) => {
                        if batch_is_progress(batch_worked) {
                            last_progress = Instant::now();
                        }
                        fold_batch(&mut done, &mut large, &pg, &m, &out);
                        for id in &out.small {
                            small_held.remove(id); // done now
                        }
                        inflight_small = 0;
                        jnl = Some(out.jnl);
                        st = Some(out.st);
                    }
                    Err(e) => return Err(e),
                }
                // Fall through (as an idle turn): the batch check below may start the next
                // batch, or finish the job, right now instead of on the next 50 ms tick.
                None
            }
        };
        // Ruling 2: `ev` is matched below and read by `is_none` — bind first.
        let idle = ev.is_none();
        match ev {
            // Not this run's: neither its credit nor an answer, which its sender would not know.
            Some(Inbound::Lane { frame, .. }) if link.of_an_earlier_run(frame.channel) => {}
            Some(Inbound::Lane { lane, frame }) => {
                let len = frame.body.len() as u64;
                tm.frame();
                // SPEC.md §12.4: a frame that exceeds the credit this job
                // still has outstanding is refused with ERR_CREDIT on that lane; nothing of
                // it is buffered or acknowledged. `outstanding` = granted − received +
                // returned, the sender's in-flight mirror (the C receiver's w_avail).
                if len > outstanding {
                    // Only on the lane the frame came on: a frame of a lane that has since
                    // gone (and perhaps been re-joined on its id) needs no answer.
                    if let Some(l) = link.router().lane_of(lane, link.rx.lane_gen()) {
                        // The sealed Error on the offending lane, then the lane is closed
                        // (SPEC.md §12.4), as the C receiver does: a peer that ignored the
                        // Error could otherwise go on making this side take (and open) 16 MiB
                        // frames on it. The flush and the close run off the loop, which must
                        // not stop reading behind a peer that does not read.
                        let (opener, router) = (link.opener().cloned(), link.router());
                        tokio::spawn(async move {
                            let _ =
                                l.tx.send(&gen::Error {
                                    code: gen::ERR_CREDIT,
                                    message: "a frame larger than the credit granted".into(),
                                })
                                .await;
                            l.tx.flush(Duration::from_secs(2)).await;
                            l.close();
                            // By id, so only while the id still holds this lane: a lane joined
                            // on it since is not the one that overran.
                            if let Some(op) = opener.filter(|_| router.is_current(&l)) {
                                op.close(lane);
                            }
                        });
                    }
                    // Ruling: lane only. The session and the job stay, other lanes go on, and
                    // the refused frame is requeued by the sender as for any dead lane.
                    continue;
                }
                link.control
                    .send(&Received {
                        job_id,
                        lane,
                        seq: frame.channel,
                    })
                    .await
                    .map_err(|e| SendError::Disconnected(e.to_string()))?;
                outstanding -= len;
                last_progress = Instant::now();
                frames_at = link.data_rx().1;

                match frame.ty {
                    Chunk::TYPE => {
                        let c: Chunk = frame.decode().map_err(proto)?;
                        if done.contains(&c.file_id) {
                            credit_back += len;
                            continue;
                        }
                        let id = c.file_id;
                        for Run { off, len, whole } in check_chunk(&m, c)? {
                            // Of no use any more (a late duplicate): dropped, damaged or not.
                            let wanted = if o.ordered {
                                admit_ordered(
                                    &m,
                                    cursor,
                                    &behind,
                                    &reorder,
                                    reorder_bytes,
                                    granted,
                                    id,
                                    off,
                                    len,
                                    false,
                                )? == Admit::Keep
                            } else {
                                whole.is_some()
                                    || large
                                        .get(&id)
                                        .is_none_or(|l| !l.taken.covers(off, off + len))
                            };
                            if !wanted {
                                continue;
                            }
                            let Some((data, hashes)) = whole else {
                                large_of(&mut large, &dir, &m, id)?.asked = true;
                                ask_again(&link.control, job_id, &m, &pg, id, off, len).await?;
                                topped_up = false; // it needs room in the window
                                continue;
                            };
                            pg.damage.lock().unwrap().blocks_arrived(id, off, len);
                            if o.ordered {
                                reorder_bytes += held_cost(len);
                                let whole = false;
                                reorder.insert(
                                    (id, off),
                                    Held {
                                        whole,
                                        data,
                                        hashes,
                                    },
                                );
                            } else {
                                apply_chunk(
                                    dir_lock, &sink, &m, &dir, &mut large, id, off, data, hashes,
                                )
                                .await?;
                            }
                        }
                    }
                    Bundle::TYPE => {
                        let b: Bundle = frame.decode().map_err(proto)?;
                        let mut jobs: Vec<(u32, [u8; 32], Vec<u8>)> = Vec::new();
                        for r in b.records {
                            let Some(e) = m.entry(r.file_id) else {
                                return Err(SendError::Protocol(format!(
                                    "a bundle names file {}, which this manifest has none of",
                                    r.file_id
                                )));
                            };
                            if e.kind != gen::ENTRY_FILE {
                                return Err(SendError::Protocol(format!(
                                    "a bundle names {id}, which is not a file",
                                    id = r.file_id
                                )));
                            }
                            if done.contains(&r.file_id) || small_held.contains(&r.file_id) {
                                continue;
                            }
                            // The C receiver's apply_record: a size mismatch is a file that
                            // changed under the sender (it re-reads), a root mismatch a bad
                            // transfer — FileRetry, never a silent skip that would stall the
                            // job with the file never marked done.
                            if r.data.len() as u64 != e.size {
                                let why = gen::RETRY_CHANGED;
                                ask_whole(&link.control, job_id, &m, &pg, r.file_id, why).await?;
                                continue;
                            }
                            if o.ordered {
                                if *blake3::hash(&r.data).as_bytes() != r.root {
                                    let why = gen::RETRY_VERIFY;
                                    ask_whole(&link.control, job_id, &m, &pg, r.file_id, why)
                                        .await?;
                                    continue;
                                }
                                if admit_ordered(
                                    &m,
                                    cursor,
                                    &behind,
                                    &reorder,
                                    reorder_bytes,
                                    granted,
                                    r.file_id,
                                    0,
                                    r.data.len() as u64,
                                    true,
                                )? == Admit::Keep
                                {
                                    reorder_bytes += held_cost(r.data.len() as u64);
                                    let held = Held {
                                        whole: true,
                                        data: r.data,
                                        hashes: None,
                                    };
                                    reorder.insert((r.file_id, 0), held);
                                }
                            } else {
                                small_held.insert(r.file_id);
                                jobs.push((r.file_id, r.root, r.data));
                            }
                        }
                        if !jobs.is_empty() {
                            // Hash-check and write the whole bundle on a blocking task of its
                            // own, concurrently with the bundles before it: one hop per bundle
                            // instead of per file, and the loop goes on draining the inbox.
                            // The bundle's credit returns when its files are on disk (the
                            // backpressure the window exists for), not when it arrived.
                            let (s2, gate) = (sink.clone(), write_gate.clone());
                            // The write holds the job directory until it ends: a dropped job
                            // aborts this task but not the blocking write under it.
                            let hold = dir_lock.clone();
                            writes.spawn(async move {
                                let _permit = gate.acquire_owned().await.map_err(proto)?;
                                blocking(&hold, move || write_bundle(&*s2, jobs, len))
                                    .await
                                    .map_err(proto)?
                            });
                            continue;
                        }
                    }
                    _ => {}
                }
                credit_back += len;
                if o.ordered {
                    // A file reset behind the cursor first, each in its own offset order.
                    let resent: Vec<u32> = behind.keys().copied().collect();
                    for fid in resent {
                        while let Some(next) = behind.get(&fid).copied() {
                            let Some(held) = reorder.remove(&(fid, next)) else {
                                break;
                            };
                            let n = held.data.len() as u64;
                            reorder_bytes -= held_cost(n);
                            feed_ordered(
                                dir_lock,
                                &sink,
                                &m,
                                &dir,
                                &mut large,
                                &mut pending_small,
                                &mut small_held,
                                (fid, next),
                                held,
                            )
                            .await?;
                            let size = m.entry(fid).expect("a reset file of the manifest").size;
                            if next + n >= size {
                                behind.remove(&fid);
                            } else {
                                behind.insert(fid, next + n);
                            }
                        }
                    }
                    // Feed the sink strictly in (file, offset) order; skip files already
                    // done — and zero-byte files, which no frame will ever describe: the
                    // cursor must not wait for a chunk that cannot arrive.
                    loop {
                        while (cursor.0 as usize) < m.entries.len()
                            && (m
                                .entry(cursor.0)
                                .expect("the cursor is inside the manifest")
                                .kind
                                != gen::ENTRY_FILE
                                || done.contains(&cursor.0)
                                || zero.contains(&cursor.0))
                        {
                            cursor = (cursor.0 + 1, 0);
                        }
                        // A relay's source sender omits groups B already has and
                        // whose CV the engine retained. Advance over those gaps;
                        // otherwise the ordered cursor waits forever at offset 0
                        // while later chunks accumulate in `reorder`.
                        if let Some(end) = ordered_skip
                            .as_ref()
                            .and_then(|skip| skip.partial.get(&cursor.0))
                            .and_then(|ranges| {
                                ranges
                                    .iter()
                                    .find(|(start, end)| *start <= cursor.1 && cursor.1 < *end)
                            })
                            .map(|(_, end)| end)
                        {
                            let size = m.entry(cursor.0).map_or(0, |e| e.size);
                            cursor = if end >= size {
                                (cursor.0 + 1, 0)
                            } else {
                                (cursor.0, end)
                            };
                            continue;
                        }
                        let Some(held) = reorder.remove(&cursor) else {
                            break;
                        };
                        let (fid, off, n) = (cursor.0, cursor.1, held.data.len() as u64);
                        reorder_bytes -= held_cost(n);
                        feed_ordered(
                            dir_lock,
                            &sink,
                            &m,
                            &dir,
                            &mut large,
                            &mut pending_small,
                            &mut small_held,
                            (fid, off),
                            held,
                        )
                        .await?;
                        cursor = if off + n
                            >= m.entry(fid)
                                .expect("the cursor is inside the manifest")
                                .size
                        {
                            (fid + 1, 0)
                        } else {
                            (fid, off + n)
                        };
                    }
                    // What the cursor has passed without feeding (a skipped partial range) is no
                    // longer wanted: it must not sit in the buffer for the rest of the job. A
                    // reset file's resend waiting for its own next offset is still wanted.
                    let stale: Vec<(u32, u64)> = reorder
                        .range(..cursor)
                        .map(|(k, _)| *k)
                        .filter(|k| behind.get(&k.0).is_none_or(|&next| k.1 < next))
                        .collect();
                    for k in stale {
                        if let Some(h) = reorder.remove(&k) {
                            reorder_bytes -= held_cost(h.data.len() as u64);
                        }
                    }
                }
            }
            Some(Inbound::Control(f)) => match f.ty {
                FileRoot::TYPE => {
                    let r: FileRoot = f.decode().map_err(proto)?;
                    let Some(e) = m.entry(r.file_id) else {
                        return Err(SendError::Protocol(format!(
                            "a root names file {}, which this manifest has none of",
                            r.file_id
                        )));
                    };
                    if e.kind != gen::ENTRY_FILE {
                        return Err(SendError::Protocol(format!(
                            "a root names {id}, which is not a file",
                            id = r.file_id
                        )));
                    }
                    last_progress = Instant::now();
                    if e.size == 0 {
                        // A zero-length file is complete when created (up front, above); its root
                        // is the empty root and there is nothing to read back or commit.
                        if r.root != *blake3::hash(&[]).as_bytes() {
                            return Err(SendError::Protocol(format!(
                                "file {} is empty but its root is not the empty root",
                                r.file_id
                            )));
                        }
                    } else if done.contains(&r.file_id) {
                        // Sent once more after a range that was read again; the first one was enough.
                    } else {
                        let l = large_of(&mut large, &dir, &m, r.file_id)?;
                        (l.root, l.root_saved) = (Some(r.root), false);
                    }
                }
                JobCancel::TYPE | JobDone::TYPE => {
                    if let Some(e) = ended_by_sender(&f)? {
                        *peer_ended = true;
                        return Err(e);
                    }
                }
                // The sender is reading past data this job already holds (SPEC.md §12.8):
                // progress, and nothing else.
                gen::SkipProgress::TYPE => {
                    f.decode::<gen::SkipProgress>().map_err(proto)?;
                    last_progress = Instant::now();
                }
                // A warning for the application (SPEC.md §12.9); the file is taken as it comes.
                gen::SourceChanged::TYPE => {
                    let c: gen::SourceChanged = f.decode().map_err(proto)?;
                    let Some(e) = m.entry(c.file_id) else {
                        return Err(SendError::Protocol(format!(
                            "a change names file {}, which this manifest has none of",
                            c.file_id
                        )));
                    };
                    pg.changed(&job_id, &e.path);
                }
                _ => {}
            },
            Some(Inbound::LaneUp(_)) => {}
            // What was on it is sent again now, and needs room in the window.
            Some(Inbound::LaneDown(_)) => topped_up = false,
            // `next` maps Closed to an error; this arm documents the shape.
            Some(Inbound::Closed(why)) => return Err(SendError::Disconnected(why)),
            None => {}
        }
        // Review 006 #2: the sender owes bytes (a file is neither written nor in a batch),
        // nothing of ours is in flight (no sync batch, no bundle write: a slow drive is not a
        // stall), and nothing has moved for the whole deadline although the link is alive:
        // end the job. The sender sees `ERR_STALLED` and can resume; a wedged source read
        // there is its problem, not a reason to hold this job open forever.
        // No lane up: the sender is not sending yet (or its lanes are being rebuilt), the same
        // as the console, which arms only while a session is attached.
        // Not for ever, though: a sender whose lanes never come back would hold the job open.
        if !link.lanes().is_empty() {
            no_lane_since = None;
        } else if idle && no_lane_since.get_or_insert_with(Instant::now).elapsed() < NO_LANE_LIMIT {
            last_progress = Instant::now();
        }
        // On a slow link one frame can take longer to arrive than the whole limit: part of one is progress too. It may be
        // another job's, and is no sign of life any more when one frame after the other was.
        if idle {
            let (bytes, frames) = link.data_rx();
            if bytes != arriving {
                arriving = bytes;
                if frames - frames_at < OTHERS_FRAMES {
                    last_progress = Instant::now();
                }
            }
        }
        if idle
            && link.lanes().len() < lanes_wanted
            && lane_tried.elapsed() >= LANE_RETRY
            && lane_opening.as_ref().is_none_or(|h| h.is_finished())
        {
            lane_tried = Instant::now();
            // Beside the loop: a join can take as long as a handshake may.
            lane_opening = link.opener().cloned().map(|op| {
                tokio::spawn(async move {
                    let _ = op.open().await;
                })
            });
        }
        // A sender that hears nothing at all about the job takes the receiver for lost (SPEC.md §16.9).
        if idle && told_status.elapsed() >= STATUS_EVERY {
            told_status = Instant::now();
            link.control
                .send(&gen::Status {
                    job_id,
                    files_done: done.len() as u32,
                    files_total: total_files as u32,
                    bytes_total: m.bytes(),
                    bottleneck: gen::BN_NONE,
                    workers: 4, // as in the JobOpenAck
                    lanes: link.lanes().len() as u8,
                    ..Default::default()
                })
                .await
                .map_err(|e| SendError::Disconnected(e.to_string()))?;
        }
        if idle
            && last_progress.elapsed() > progress_deadline
            && done.len() + pending_small.len() + inflight_small < total_files
            && batch_handle.is_none()
            && writes.is_empty()
        {
            let why = format!(
                "progress stalled: no file data for {:.1} s while the sender is still connected",
                last_progress.elapsed().as_secs_f64()
            );
            crate::diag::line(format_args!(
                "ava1: job {}: {why}",
                crate::hex::encode(&job_id)
            ));
            let _ = tokio::time::timeout(
                Duration::from_secs(2),
                link.control.send(&JobCancel {
                    job_id,
                    reason: gen::ERR_STALLED,
                }),
            )
            .await;
            return Err(SendError::Disconnected(why));
        }
        if credit_back >= 4 << 20 || (credit_back > 0 && idle) {
            // Much of an ordered job waits for one frame that does not come (its lane is dead, and nobody knows it yet):
            // what comes after that one is not asked for, or this side would hold all of it. But once the window is
            // filled up by one large piece, in case that frame waits for room in it.
            let far = o.ordered && reorder_bytes > (REORDER_WINDOWS - 2) * granted;
            let room = (32 << 20).min(granted / 2);
            topped_up &= far;
            let give = if far {
                // Never past what `admit_ordered` holds, however many lanes die meanwhile.
                let most = (REORDER_WINDOWS * granted).saturating_sub(reorder_bytes + outstanding);
                let more = if topped_up {
                    0
                } else {
                    room.saturating_sub(outstanding).min(most)
                };
                topped_up = true;
                more.min(credit_back)
            } else if sink.log_pressure() {
                0 // small files arrive faster than the drive takes them in their places: the sender waits for it, too
            } else {
                credit_back
            };
            if give > 0 {
                link.control
                    .send(&Credit {
                        job_id,
                        bytes: give,
                    })
                    .await
                    .map_err(|e| SendError::Disconnected(e.to_string()))?;
                outstanding += give;
                credit_back -= give;
            }
        }
        if batch_handle.is_none() {
            let finished =
                done.len() >= total_files && pending_small.is_empty() && writes.is_empty();
            if finished {
                let jnl0 = jnl.take().expect("a finished job has no batch in flight");
                let st0 = st.take().expect("a finished job has no batch in flight");
                // Every logged file durable in place before the end (and before a staged tree's rename:
                // the sweep addresses files by path); an engine has no thread to settle behind JobDone.
                let all = sweep_logged(Some(dir_lock), &sink, jnl0, st0, Sweep::All, &o.cancel);
                let (jnl, mut st) =
                    wait_for(all, &link.control, job_id, Some(&o.cancel), false).await??;
                if o.cancel.load(Ordering::Relaxed) {
                    continue; // heard at the top of the loop; not every file is in its place yet
                }
                sink.log_cleanup();
                let (s2, m2) = (sink.clone(), m.clone());
                let mut here = std::mem::take(&mut done);
                here.retain(|id| elsewhere.as_ref().is_none_or(|e| !e.contains(id)));
                if let Err(e) = wait_for(
                    blocking(dir_lock, move || {
                        whole_tree(&*s2, &m2, &here)?;
                        s2.finish()
                    }),
                    &link.control,
                    job_id,
                    None,
                    false,
                )
                .await?
                .map_err(proto)?
                {
                    // A failure after every byte is durable: report it, never ask for a resend.
                    let status = if e.kind() == io::ErrorKind::AlreadyExists {
                        gen::ERR_EXISTS
                    } else {
                        gen::ERR_IO
                    };
                    let rec = Record::Done(status);
                    st.apply(&rec);
                    append_blocking(dir_lock, jnl, rec).await?;
                    let _ = link
                        .control
                        .send(&JobDone {
                            job_id,
                            status,
                            files: m.files(),
                            bytes: m.bytes(),
                            message: Some(e.to_string()),
                            settling: None,
                        })
                        .await;
                    return Err(SendError::Refused {
                        status,
                        message: e.to_string(),
                    });
                }
                let rec = Record::Done(0);
                st.apply(&rec);
                append_blocking(dir_lock, jnl, rec).await?;
                // Everything is in its place and recorded as done. Whether the sender still hears of it changes nothing
                // here: one that is gone finds out when it asks again.
                let _ = link
                    .control
                    .send(&JobDone {
                        job_id,
                        status: gen::STATUS_OK,
                        files: m.files(),
                        bytes: m.bytes(),
                        message: None,
                        settling: None,
                    })
                    .await;
                tm.report(m.files());
                return Ok(RecvReport {
                    files: m.files(),
                    bytes: m.bytes(),
                    manifest: m,
                });
            } else if sync_due(
                last_batch.elapsed(),
                all_here(
                    &m,
                    total_files - done.len().min(total_files),
                    pending_small.len(),
                    inflight_small,
                    &large,
                ),
            ) {
                last_batch = Instant::now();
                for l in large.values_mut().filter(|l| l.root.is_none()) {
                    if let Some((root, since)) = l.old_root {
                        if since.elapsed() >= crate::damage::root_wait() {
                            // No newer root came: this batch starts the file over.
                            (l.root, l.asked) = (Some(root), false);
                        }
                    }
                }
                inflight_small = pending_small.len();
                batch_worked =
                    !pending_small.is_empty() || large.values().any(|l| l.written.covered() > 0);
                tm.batch_start();
                let snap = snapshot_batch(
                    job_id,
                    link.control.clone(),
                    &sink,
                    &m,
                    jnl.take().expect("no batch in flight"),
                    &open_rec,
                    st.take().expect("no batch in flight"),
                    &pg,
                    &mut pending_small,
                    &mut large,
                    &reset_tx,
                    &o.cancel,
                )?;
                let held = dir_lock.clone();
                *batch_handle = Some(tokio::task::spawn(async move {
                    let _held = held;
                    batch_task(snap).await
                }));
            }
        }
    }
}

/// A job that makes no progress for this long while the sender owes bytes is stalled: the
/// receiver ends it rather than wait on the byte-level watchdog forever, since a Ping is a
/// byte and a sender that heartbeats with a wedged data pump (a source read stuck on a
/// network share) keeps the link alive indefinitely. 3 x the SPEC default
/// `dead_after` (12 s): generous, so a slow-but-moving link or drive is never cut.
pub const PROGRESS_DEADLINE: Duration = Duration::from_secs(36);

/// So many data frames of other jobs in a row, and the part of the next one is not taken for this job's any more: two for
/// each of eight lanes.
const OTHERS_FRAMES: u64 = 16;

/// How long a receiver waits with no lane up before the time counts as a stall.
const NO_LANE_LIMIT: Duration = RECEIVER_SILENT_FATAL;

/// How long after one try a download joins a lost lane again.
const LANE_RETRY: Duration = Duration::from_secs(1);

/// How often this receiver tells the sender it is still there; far more often than a sender gives up.
const STATUS_EVERY: Duration = Duration::from_secs(5);

/// The deadline for a job: the override (tests, tuning) or the default, and a resumed job waits
/// `RESUME_FACTOR` times as long (the default 36 s becomes the 15 minutes below).
pub(crate) fn progress_limit(explicit: Option<Duration>, resumed: bool) -> Duration {
    match (explicit, resumed) {
        (Some(d), true) => d * RESUME_FACTOR,
        (Some(d), false) => d,
        (None, true) => RESUME_PROGRESS_DEADLINE,
        (None, false) => PROGRESS_DEADLINE,
    }
}

/// How much longer a resumed job may go without progress than a fresh one.
const RESUME_FACTOR: u32 = 25;

/// Whether a finished sync batch counts as progress: one that had something to sync did (even
/// if it made nothing durable, e.g. a long sync that ends in retries); the empty batch that runs
/// every `SYNC_EVERY` did not.
pub(crate) fn batch_is_progress(had_work: bool) -> bool {
    had_work
}

/// The same for a resumed job that already holds partial files: the sender may spend a long
/// time hashing the durable groups it will not resend (no data frame is produced for them),
/// so the clock is far more patient there.
pub const RESUME_PROGRESS_DEADLINE: Duration = Duration::from_secs(900);

/// Concurrent bundle writes. The Mac's file creation scales to a few threads; more only
/// adds contention.
const WRITE_PAR: usize = 4;

/// The most large-file commits (fsync + rename) in flight at once, as the console's commit workers.
const COMMIT_PAR: usize = 4;

/// What one bundle's write task hands back to the loop.
struct BundleWritten {
    /// Written (and root-checked) files, awaiting the next sync batch.
    ok: Vec<u32>,
    /// Files whose bytes did not hash to their root: FileRetry, reason.
    retry: Vec<(u32, u16)>,
    /// The bundle frame's credit, returned now that its files are on disk.
    credit: u64,
    took: Duration,
}

fn write_bundle(
    sink: &dyn Sink,
    files: Vec<(u32, [u8; 32], Vec<u8>)>,
    credit: u64,
) -> Result<BundleWritten, SendError> {
    let t = Instant::now();
    let mut out = BundleWritten {
        ok: Vec::with_capacity(files.len()),
        retry: Vec::new(),
        credit,
        took: Duration::ZERO,
    };
    for (id, root, data) in files {
        if *blake3::hash(&data).as_bytes() != root {
            out.retry.push((id, gen::RETRY_VERIFY));
            continue;
        }
        sink.write_whole_root(id, &root, &data)?;
        out.ok.push(id);
    }
    out.took = t.elapsed();
    Ok(out)
}

/// Every file that is not done yet (`left` of them) is written to its end, or in a batch: nothing more will arrive, so the
/// sync is the only thing left and never waits a tick. Only when there is something new to sync.
fn all_here(
    m: &Manifest,
    left: usize,
    pending_small: usize,
    inflight_small: usize,
    large: &HashMap<u32, Large>,
) -> bool {
    let small = pending_small + inflight_small;
    if small >= left {
        return pending_small > 0;
    }
    // The last large ones, when they are few: this is asked at every turn of the loop.
    let whole = |(id, l): &(&u32, &Large)| {
        let size = m.entries[**id as usize].size;
        l.root.is_some() && l.written.covered() + l.durable.covered() >= size
    };
    large.len() <= 16
        && small + large.len() >= left
        && (pending_small > 0 || large.values().any(|l| l.written.covered() > 0))
        && small + large.iter().filter(whole).count() >= left
}

/// Batch cadence. A batch is due on the regular interval, and at once when every file
/// has arrived (the tail of the job: nothing more will come, so waiting a tick only adds
/// latency). A shorter interval (60-120 ms) measured no better on a console download
/// (wire-bound, ~40 ms final batch either way) and slower on loopback, where the fsyncs
/// contend with the writes for the drive.
fn sync_due(since_last: Duration, all_in: bool) -> bool {
    since_last >= SYNC_EVERY || all_in
}

const SYNC_EVERY: Duration = Duration::from_millis(250);

/// Opt-in stage timers (`AVA1_TIMING=1`): one stderr line per finished job, so a
/// slow download can be attributed to the data phase, the write loop or the sync tail.
struct StageTimes {
    on: bool,
    start: Instant,
    setup: Option<Duration>,
    first: Option<Instant>,
    last: Option<Instant>,
    batch_at: Option<Instant>,
    batches: u32,
    batch_total: Duration,
    frames: u32,
    write_time: Duration,
}

impl StageTimes {
    fn new() -> Self {
        Self {
            on: std::env::var_os("AVA1_TIMING").is_some(),
            start: Instant::now(),
            setup: None,
            first: None,
            last: None,
            batch_at: None,
            batches: 0,
            batch_total: Duration::ZERO,
            frames: 0,
            write_time: Duration::ZERO,
        }
    }
    fn setup_done(&mut self) {
        self.setup = Some(self.start.elapsed());
    }
    fn frame(&mut self) {
        let now = Instant::now();
        self.first.get_or_insert(now);
        self.last = Some(now);
        self.frames += 1;
    }
    fn batch_start(&mut self) {
        self.batch_at = Some(Instant::now());
    }
    fn batch_done(&mut self) {
        if let Some(t) = self.batch_at.take() {
            self.batches += 1;
            self.batch_total += t.elapsed();
        }
    }
    fn report(&self, files: u32) {
        if !self.on {
            return;
        }
        let ms = |d: Duration| d.as_secs_f64() * 1000.0;
        let first = self.first.map_or(0.0, |t| ms(t - self.start));
        let last = self.last.map_or(0.0, |t| ms(t - self.start));
        crate::diag::line(format_args!("ava1 recv timing: files={files} setup={:.0}ms frames={} first_frame={first:.0}ms last_frame={last:.0}ms \
             total={:.0}ms tail={:.0}ms batches={} batch_time={:.0}ms write_time={:.0}ms",
            self.setup.map_or(0.0, ms),
            self.frames,
            ms(self.start.elapsed()),
            ms(self.start.elapsed()) - last,
            self.batches,
            ms(self.batch_total),
            ms(self.write_time),
        ));
    }
}

/// The work of one sync batch, owned: the snapshot is taken in the run loop (fast, no
/// I/O) so the batch's blocking I/O can run on its own task while the loop keeps draining
/// the inbox and answering control traffic. `jnl` and `st` move with the job
/// and come back in `BatchDone`, so the loop's journal and applied state are never shared.
struct BatchJob {
    job_id: [u8; 16],
    control: ConnTx,
    sink: Arc<dyn Sink>,
    jnl: Journal,
    open_rec: JnlOpen,
    st: State,
    pg: Arc<Progress>,
    /// The small files (whole bundle records) made durable by this batch.
    small: BTreeSet<u32>,
    /// The large files' ranges made durable by this batch.
    ranges: Vec<FileRange>,
    /// The roots to journal (every large file that has one).
    roots: Vec<RootItem>,
    /// One entry per large file with written data: its outboard — the same instance the
    /// loop keeps putting CVs into — and what was durable before this batch, so the commit
    /// check sees the merged coverage without touching the loop's map.
    large: Vec<BatchLarge>,
    /// Where a root mismatch goes once its Reset is journaled: the loop starts the file over and
    /// only then sends the FileRetry (`reset_large`).
    resets: tokio::sync::mpsc::UnboundedSender<u32>,
    /// The job's cancel: the sweep does not go on to its end then.
    stop: Arc<AtomicBool>,
}

struct BatchLarge {
    id: u32,
    size: u64,
    prior_durable: RangeSet,
    root: Option<[u8; 32]>,
    ob: Option<Arc<Mutex<Outboard>>>,
    single: Option<[u8; 32]>,
    /// The root may be older than a range that was read again: a mismatch waits for the next one.
    may_be_old: bool,
    /// [`Large::root_saved`].
    root_saved: bool,
}

/// What the batch hands back to the loop, which folds it into the live state.
struct BatchDone {
    jnl: Journal,
    st: State,
    /// Files made durable by the main record (the journal's files runs).
    small: BTreeSet<u32>,
    /// Large files committed (part → final): the fold removes them from `large`.
    committed: Vec<u32>,
    /// Large files whose root mismatched (Reset journaled, handed to the loop through
    /// `BatchJob::resets`). The loop has already started them over by the fold, so the fold
    /// leaves them alone: what `large` holds for them now is the resend.
    reset: Vec<u32>,
    /// Large files whose root did not match and may be an old one (`BatchLarge::may_be_old`), or is an
    /// earlier session's (`true`).
    old_roots: Vec<(u32, [u8; 32], bool)>,
    /// The large-file ranges this batch made durable: the fold subtracts each from
    /// `written` — the loop keeps writing while the batch runs, so a whole-file clear (the
    /// old behaviour) would drop the ranges written after the snapshot — and inserts it
    /// into `durable`.
    ranges: Vec<FileRange>,
}

/// Takes the snapshot of the pending work: the pending small files, the large files'
/// written ranges and roots, their outboards, the journal and the applied state. No I/O
/// (the loop must not block), so the loop keeps routing frames while
/// `batch_task` runs.
#[allow(clippy::too_many_arguments)]
fn snapshot_batch(
    job_id: [u8; 16],
    control: ConnTx,
    sink: &Arc<dyn Sink>,
    m: &Arc<Manifest>,
    jnl: Journal,
    open_rec: &JnlOpen,
    st: State,
    pg: &Arc<Progress>,
    small: &mut Vec<u32>,
    large: &mut HashMap<u32, Large>,
    resets: &tokio::sync::mpsc::UnboundedSender<u32>,
    stop: &Arc<AtomicBool>,
) -> Result<BatchJob, SendError> {
    let mut ranges = Vec::new();
    let mut roots = Vec::new();
    let mut entries = Vec::new();
    for (id, l) in large.iter() {
        if let Some(root) = l.root {
            roots.push(RootItem { file_id: *id, root });
        }
        let Some(e) = m.entry(*id) else {
            // `large` holds ids the journal replayed; a bad one is an error, not a panic
            // on the job task.
            return Err(SendError::Protocol(format!(
                "file {id} has written data but this manifest has none of it"
            )));
        };
        // A file whose bytes were all made durable by an earlier batch but whose root
        // arrived only afterwards (the root rides the control connection, the chunks the
        // lanes: either may win) still has to be committed: without this it was skipped
        // forever, the job never finished, and the receiver sat idle (T28: the "hang").
        let awaiting_commit = l.root.is_some() && l.durable.is_full(e.size);
        if l.written.covered() == 0 && !awaiting_commit {
            continue;
        }
        let size = e.size;
        for (s, e) in l.written.iter() {
            ranges.push(FileRange {
                file_id: *id,
                offset: s,
                len: e - s,
            });
        }
        entries.push(BatchLarge {
            id: *id,
            size,
            prior_durable: l.durable.clone(),
            root: l.root,
            ob: l.hasher_cvs.clone(),
            single: l.single,
            root_saved: l.root_saved,
            may_be_old: l.asked
                && l.old_root
                    .is_none_or(|(_, t)| t.elapsed() < crate::damage::root_wait()),
        });
    }
    Ok(BatchJob {
        job_id,
        control,
        sink: sink.clone(),
        jnl,
        open_rec: open_rec.clone(),
        st,
        pg: pg.clone(),
        small: std::mem::take(small).into_iter().collect(),
        ranges,
        roots,
        large: entries,
        resets: resets.clone(),
        stop: stop.clone(),
    })
}

/// Sync → journal → Durable, then commit the complete large files (SPEC.md §12.6). The
/// durability ordering is unchanged — the sink's bytes, then the outboards, then the
/// journal record, then the Durable frames, then the commits — but it all runs off the
/// run-loop task, so the loop keeps draining its inbox and answering the peer while the
/// fsyncs run (a receiver that goes silent for seconds loses the session: the peer's
/// heartbeats go unanswered, and a sender's credit stalls too). Every appended record is
/// applied to `st` and, once the journal passes COMPACT_AT, it is compacted from exactly
/// the Open record that created it and the applied state.
async fn batch_task(job: BatchJob) -> Result<BatchDone, SendError> {
    let BatchJob {
        job_id,
        control,
        sink,
        jnl,
        open_rec,
        mut st,
        pg,
        small,
        ranges,
        roots,
        large,
        resets,
        stop,
    } = job;
    let mut jnl = jnl;
    // Nothing written since the last batch: nothing to sync, journal or send — but logged files that
    // have aged are swept (the batch cadence is the sweep's clock).
    if small.is_empty() && ranges.is_empty() && roots.is_empty() {
        if sink.unswept() > 0 {
            let how = if sink.log_pressure() {
                Sweep::Room
            } else {
                Sweep::Due
            };
            (jnl, st) = sweep_logged(None, &sink, jnl, st, how, &stop).await?;
        }
        return Ok(BatchDone {
            jnl,
            st,
            small,
            committed: Vec::new(),
            reset: Vec::new(),
            old_roots: Vec::new(),
            ranges,
        });
    }
    // The bytes first: the small files and every large file with a new range (the same
    // ids the old inline batch synced).
    let small_ids: Vec<u32> = small.iter().copied().collect();
    let large_ids: Vec<u32> = large.iter().map(|l| l.id).collect();
    let groups: Vec<LoggedGroup> = if !small_ids.is_empty() || !large_ids.is_empty() {
        let s2 = sink.clone();
        tokio::task::spawn_blocking(move || s2.sync_batch(&small_ids, &large_ids))
            .await
            .map_err(proto)??
    } else {
        Vec::new()
    };
    // The outboards: sync the very instance the loop is still putting CVs into (a second
    // instance would rebuild its image from disk and drop the in-flight puts), so the
    // loop's puts serialize with the sync behind the same lock.
    let obs: Vec<Arc<Mutex<Outboard>>> = large.iter().filter_map(|l| l.ob.clone()).collect();
    if !obs.is_empty() {
        let dir = jnl.dir().to_path_buf();
        tokio::task::spawn_blocking(move || {
            let new = AtomicBool::new(false);
            abreast(&obs, |ob| {
                let made = ob.lock().unwrap().sync()?;
                new.fetch_or(made, Ordering::Relaxed);
                Ok(())
            })?;
            match new.into_inner() {
                true => journal::sync_dir(&dir),
                false => Ok(()),
            }
        })
        .await
        .map_err(proto)??;
    }
    // One JnlBatch, or with the pack log one per segment the batch's records sit in (the first carries
    // the large files' ranges and roots); each names its files and the byte range of their records.
    let recs: Vec<Record> = if groups.is_empty() {
        vec![Record::Batch(JnlBatch {
            files: runs(&small),
            ranges: ranges.clone(),
            roots,
            pack_len: None,
            pack_offset: None,
            pack_segment: None,
        })]
    } else {
        groups
            .iter()
            .enumerate()
            .map(|(i, g)| {
                Record::Batch(JnlBatch {
                    files: runs(&g.ids()),
                    ranges: if i == 0 { ranges.clone() } else { Vec::new() },
                    roots: if i == 0 { roots.clone() } else { Vec::new() },
                    pack_segment: Some(g.segment),
                    pack_offset: Some(g.offset),
                    pack_len: Some(g.len),
                })
            })
            .collect()
    };
    let (j, recs, r) = tokio::task::spawn_blocking(move || {
        let r = recs.iter().try_for_each(|rec| jnl.append(rec));
        (jnl, recs, r)
    })
    .await
    .map_err(proto)?;
    jnl = j;
    r?;
    for rec in &recs {
        st.apply(rec);
    }
    for r in &ranges {
        note_checked(jnl.dir(), r.file_id, [(r.offset, r.offset + r.len)]);
    }
    sink.batch_journaled(&groups);
    for r in &ranges {
        pg.bytes_durable.fetch_add(r.len, Ordering::Relaxed);
    }
    for chunk in ranges.chunks(2000) {
        control
            .send(&Durable {
                job_id,
                files: Vec::new(),
                ranges: chunk.to_vec(),
            })
            .await
            .map_err(|e| SendError::Disconnected(e.to_string()))?;
    }
    for chunk in runs(&small).chunks(2000) {
        control
            .send(&Durable {
                job_id,
                files: chunk.to_vec(),
                ranges: Vec::new(),
            })
            .await
            .map_err(|e| SendError::Disconnected(e.to_string()))?;
    }
    // Commit the complete large files: the merged coverage is the prior durable state
    // (from the snapshot) plus this batch's ranges — the same view the old inline batch
    // had after applying the record.
    let mut committed = Vec::new();
    let mut verified: Vec<u32> = Vec::new();
    let mut reset = Vec::new();
    let mut old_roots = Vec::new();
    for l in &large {
        let Some(root) = l.root else {
            continue;
        };
        let mut durable = l.prior_durable.clone();
        for r in ranges.iter().filter(|r| r.file_id == l.id) {
            durable.insert(r.offset, r.offset + r.len);
        }
        if !durable.is_full(l.size) {
            continue;
        }
        let actual = if sink.transient_relay() {
            // B owns durability and checks the complete root. A's skipped bytes
            // exist only on B, so its transient sink cannot reread them here. What did pass
            // through here is checked against the root the source announced (engine #5).
            let cvs: Option<Vec<[u8; 32]>> = l.ob.as_ref().and_then(|ob| {
                let ob = ob.lock().unwrap();
                (0..verify::groups(l.size)).map(|g| ob.get(g)).collect()
            });
            Some(relay_root(verify::groups(l.size), cvs, l.single, root))
        } else if verify::groups(l.size) >= 2 {
            let ob = l
                .ob
                .as_ref()
                .ok_or_else(|| io::Error::other("the outboard of a multi-group file is missing"))?;
            let cvs: Option<Vec<[u8; 32]>> = {
                let ob = ob.lock().unwrap();
                (0..verify::groups(l.size)).map(|g| ob.get(g)).collect()
            };
            cvs.map(|c| verify::root_from_cvs(&c))
        } else {
            let s2 = sink.clone();
            let (id, size) = (l.id, l.size);
            tokio::task::spawn_blocking(move || one_group_root(s2.as_ref(), id, size))
                .await
                .map_err(proto)?
        };
        if actual != Some(root) {
            if l.root_saved || l.may_be_old {
                old_roots.push((l.id, root, l.root_saved));
                continue;
            }
            let rec = Record::Reset(l.id);
            let (j, rec, r) = tokio::task::spawn_blocking(move || {
                let r = jnl.append(&rec);
                (jnl, rec, r)
            })
            .await
            .map_err(proto)?;
            jnl = j;
            r?;
            st.apply(&rec);
            pg.bytes_durable.fetch_sub(l.size, Ordering::Relaxed); // every byte of it was counted
                                                                   // The loop resets the file and sends the FileRetry, not this task: a sender that
                                                                   // resends at once must find the file already started over, or the fold of this
                                                                   // batch would drop the resend it had acknowledged (the C receiver clears the file
                                                                   // before it emits the retry, too). A loop that is gone has nobody to tell.
            let _ = resets.send(l.id);
            reset.push(l.id);
            continue;
        }
        verified.push(l.id);
    }
    // Commit the verified files, up to COMMIT_PAR at once (each is an fsync + rename the sink runs
    // with no lock held), then make the new names durable, and only then journal them: a file is
    // called done after its data fsync (this batch's sync), its rename, its directory's fsync.
    // Parallelism is between files, never between a file's commit and its own record. A commit
    // that fails ends the job, but only after the others have returned, and the ones that went
    // through are still journaled (their renames are in place; resending them would cost the file).
    let (ok, failed) = commit_verified(&sink, &verified).await;
    if !ok.is_empty() {
        let (s2, ids) = (sink.clone(), ok.clone());
        tokio::task::spawn_blocking(move || s2.sync_committed(&ids))
            .await
            .map_err(proto)??;
    }
    committed.extend(ok);
    // ONE journal record, one drive flush and one Durable for every file this batch
    // committed (T28): per-file records meant a full-drive flush per file, so an ordered
    // download (every file goes through the large path) crawled and, under load, looked hung.
    if !committed.is_empty() {
        let set: BTreeSet<u32> = committed.iter().copied().collect();
        let rec = Record::Batch(JnlBatch {
            files: runs(&set),
            ranges: Vec::new(),
            roots: Vec::new(),
            pack_len: None,
            pack_offset: None,
            pack_segment: None,
        });
        let (j, rec, r) = tokio::task::spawn_blocking(move || {
            let r = jnl.append(&rec);
            (jnl, rec, r)
        })
        .await
        .map_err(proto)?;
        jnl = j;
        r?;
        st.apply(&rec);
        pg.files_durable
            .fetch_add(committed.len() as u64, Ordering::Relaxed);
        for chunk in runs(&set).chunks(2000) {
            control
                .send(&Durable {
                    job_id,
                    files: chunk.to_vec(),
                    ranges: Vec::new(),
                })
                .await
                .map_err(|e| SendError::Disconnected(e.to_string()))?;
        }
    }
    if let Some(e) = failed {
        return Err(e.into());
    }
    // Logged files that have aged become durable in place now (all of them when the log is full).
    if sink.unswept() > 0 {
        let how = if sink.log_pressure() {
            Sweep::Room
        } else {
            Sweep::Due
        };
        (jnl, st) = sweep_logged(None, &sink, jnl, st, how, &stop).await?;
    }
    // The journal is compacted once it passes COMPACT_AT: the engine-side
    // journal must not grow without bound, and the C side does the same.
    if jnl.is_long() {
        let (j, st2, r) = tokio::task::spawn_blocking(move || {
            let r = jnl.compact(&open_rec, &st);
            (jnl, st, r)
        })
        .await
        .map_err(proto)?;
        jnl = j;
        st = st2;
        r?;
    }
    Ok(BatchDone {
        jnl,
        st,
        small,
        committed,
        reset,
        old_roots,
        ranges,
    })
}

/// Commits `ids` on the blocking pool, at most `COMMIT_PAR` at a time. Returns the ids that were
/// committed, in `ids` order, and the first error. Never returns while a commit is still running:
/// a failure lets the others finish (a rename cannot be recalled) and reports what went through.
async fn commit_verified(sink: &Arc<dyn Sink>, ids: &[u32]) -> (Vec<u32>, Option<io::Error>) {
    let gate = Arc::new(tokio::sync::Semaphore::new(COMMIT_PAR));
    let mut set = tokio::task::JoinSet::new();
    for (k, &id) in ids.iter().enumerate() {
        let (s2, gate) = (sink.clone(), gate.clone());
        set.spawn(async move {
            let _permit = gate
                .acquire_owned()
                .await
                .expect("the gate is never closed");
            let r = tokio::task::spawn_blocking(move || s2.commit(id))
                .await
                .unwrap_or_else(|e| Err(io::Error::other(format!("commit task died: {e}"))));
            (k, r)
        });
    }
    let mut done: Vec<(usize, u32)> = Vec::new();
    let mut first_err: Option<(usize, io::Error)> = None;
    while let Some(j) = set.join_next().await {
        match j {
            Ok((k, Ok(()))) => done.push((k, ids[k])),
            Ok((k, Err(e))) => {
                if first_err.as_ref().is_none_or(|(fk, _)| k < *fk) {
                    first_err = Some((k, e));
                }
            }
            Err(e) => {
                first_err.get_or_insert((
                    usize::MAX,
                    io::Error::other(format!("commit task died: {e}")),
                ));
            }
        }
    }
    done.sort_unstable();
    (
        done.into_iter().map(|(_, id)| id).collect(),
        first_err.map(|(_, e)| e),
    )
}

/// How much of the log is made durable in place at once.
#[derive(Clone, Copy, PartialEq)]
enum Sweep {
    /// What is old enough.
    Due,
    /// As much as brings the log below its limit again.
    Room,
    /// All of it.
    All,
}

/// SPEC.md §15.7: a file that cannot be made durable now (another program has it open for a moment) is tried again,
/// with growing pauses; so many failures in a row end the job.
const SWEEP_TRIES: u32 = 5;

/// Makes the logged files that are due (every one when `force`) durable in place and journals the
/// sweep (SPEC.md §15.7): files fsynced and directories synced first, then `JnlSweep`, and only then do
/// the files stop holding their pack segments (I3). `hold`: the job directory, for a caller that does not hold it itself
/// until this ends (the batch task does). Ends early, with files left, once `stop` is set.
async fn sweep_logged(
    hold: Option<&DirLock>,
    sink: &Arc<dyn Sink>,
    mut jnl: Journal,
    mut st: State,
    how: Sweep,
    stop: &AtomicBool,
) -> Result<(Journal, State), SendError> {
    let mut failed = 0;
    while !stop.load(Ordering::Relaxed) && (how != Sweep::Room || sink.log_pressure()) {
        let (s2, held) = (sink.clone(), hold.cloned());
        let ids = tokio::task::spawn_blocking(move || {
            let _held = held;
            s2.sweep(how != Sweep::Due)
        })
        .await
        .map_err(proto)?;
        let ids = match ids {
            Ok(ids) => ids,
            Err(_) if failed + 1 < SWEEP_TRIES => {
                failed += 1;
                tokio::time::sleep(Duration::from_millis(50 << failed)).await;
                continue;
            }
            Err(e) => return Err(e.into()),
        };
        failed = 0;
        if ids.is_empty() {
            break;
        }
        let set: BTreeSet<u32> = ids.iter().copied().collect();
        let rec = Record::Sweep(runs(&set));
        let held = hold.cloned();
        let (j, rec, r) = tokio::task::spawn_blocking(move || {
            let _held = held;
            let r = jnl.append(&rec);
            (jnl, rec, r)
        })
        .await
        .map_err(proto)?;
        jnl = j;
        r?;
        st.apply(&rec);
        sink.sweep_journaled(&ids);
        if how == Sweep::Due {
            break;
        }
    }
    Ok((jnl, st))
}

/// Awaits the in-flight batch by reference — the handle stays in the slot, so if the
/// select resolves through another arm the borrow simply ends and the next iteration
/// keeps joining (the guard stays true the whole time); the run loop clears the slot
/// after a join completes. `None` when nothing is running.
async fn join_batch(
    h: &mut Option<tokio::task::JoinHandle<Result<BatchDone, SendError>>>,
) -> Option<Result<BatchDone, SendError>> {
    let t = h.as_mut()?;
    Some(match t.await {
        Ok(r) => r,
        Err(e) => Err(SendError::Disconnected(format!(
            "the sync batch task died: {e}"
        ))),
    })
}

/// Folds a finished batch into the loop's live state. The loop kept writing while the
/// batch ran, so `written` loses only the ranges the batch journaled — never a
/// whole-file clear, which would drop the ranges written after the snapshot.
fn fold_batch(
    done: &mut BTreeSet<u32>,
    large: &mut HashMap<u32, Large>,
    pg: &Progress,
    m: &Manifest,
    b: &BatchDone,
) {
    // The done-insert guard is the one the old inline batch used for the small files: a
    // bundle that re-arrived while the batch ran (the done fold was still pending) can be
    // batched twice, and the duplicate must not count twice.
    for id in &b.small {
        if done.insert(*id) {
            pg.files_durable.fetch_add(1, Ordering::Relaxed);
            pg.bytes_durable.fetch_add(
                m.entry(*id).expect("an id from the manifest").size,
                Ordering::Relaxed,
            );
        }
    }
    for id in &b.committed {
        done.insert(*id);
        large.remove(id);
    }
    {
        let mut d = pg.damage.lock().unwrap();
        for id in b.small.iter().chain(&b.committed) {
            d.file_done(*id);
        }
    }
    for (id, root, saved) in &b.old_roots {
        if let Some(l) = large.get_mut(id).filter(|l| l.root == Some(*root)) {
            if *saved {
                if l.root_saved {
                    (l.root, l.root_saved) = (None, false);
                } // else this session sent the same one meanwhile: the next batch compares it as its own
                continue;
            }
            l.root = None;
            let since = l.old_root.map_or_else(Instant::now, |(_, t)| t);
            l.old_root = Some((*root, since));
        }
    }
    // The reset files were started over by the loop (`reset_large`) before this fold; what
    // `large` holds for them is the resend, which this batch's ranges (the bad bytes) must not
    // touch.
    for r in b.ranges.iter().filter(|r| !b.reset.contains(&r.file_id)) {
        if let Some(l) = large.get_mut(&r.file_id) {
            l.written = subtract(&l.written, r.offset, r.offset + r.len);
            l.durable.insert(r.offset, r.offset + r.len);
        }
    }
}

/// `set` minus one half-open range (`RangeSet` has only insertion).
fn subtract(set: &RangeSet, from: u64, to: u64) -> RangeSet {
    let mut out = RangeSet::new();
    for (s, e) in set.iter() {
        if e <= from || s >= to {
            out.insert(s, e);
        } else {
            if s < from {
                out.insert(s, from);
            }
            if e > to {
                out.insert(to, e);
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    // ---- durable-by-log, the engine's sink (SPEC.md §15.7) ----

    fn log_manifest(n: usize) -> Manifest {
        let mut entries = vec![Entry {
            kind: gen::ENTRY_DIR,
            mode: 0o755,
            size: 0,
            mtime: 0,
            path: "d".into(),
            root: None,
        }];
        for i in 0..n {
            entries.push(Entry {
                kind: gen::ENTRY_FILE,
                mode: 0o644,
                size: 4,
                mtime: 1,
                path: format!("d/{i}"),
                root: None,
            });
        }
        Manifest { entries }
    }

    fn log_body(i: usize) -> Vec<u8> {
        format!("{i:04}").into_bytes()
    }

    fn log_dirs(tag: &str) -> (PathBuf, PathBuf) {
        let t = std::env::temp_dir().join(format!("ava1-logsink-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&t);
        let jd = t.join("job");
        std::fs::create_dir_all(&jd).unwrap();
        (t, jd)
    }

    fn quick() -> PackOpts {
        PackOpts {
            segment: 512,
            max_unswept: 1 << 20,
            age: Duration::ZERO,
        }
    }

    /// A sink with `n` logged small files written and batched, as the receive loop would.
    fn logged(t: &Path, jd: &Path, n: usize) -> (LocalSink, Vec<LoggedGroup>, State) {
        let m = log_manifest(n);
        let sink = LocalSink::new(t.join("dest"), false).with_log(true, quick());
        sink.enable_log(jd);
        sink.prepare(&m).unwrap();
        for i in 0..n {
            sink.write_whole(i as u32 + 1, &log_body(i)).unwrap();
        }
        let ids: Vec<u32> = (1..=n as u32).collect();
        let groups = sink.sync_batch(&ids, &[]).unwrap();
        assert!(!groups.is_empty(), "the log is on: groups come back");
        sink.batch_journaled(&groups);
        // what the journal would replay to
        let mut st = State::default();
        for g in &groups {
            st.apply(&Record::Batch(JnlBatch {
                files: runs(&g.ids()),
                ranges: vec![],
                roots: vec![],
                pack_segment: Some(g.segment),
                pack_offset: Some(g.offset),
                pack_len: Some(g.len),
            }));
        }
        (sink, groups, st)
    }

    #[test]
    fn the_ordered_reorder_buffer_refuses_keys_outside_the_range_and_is_bounded() {
        let file = |size| Entry {
            kind: gen::ENTRY_FILE,
            mode: 0o644,
            size,
            mtime: 0,
            path: String::new(),
            root: None,
        };
        let mut a = file(3 * GROUP);
        a.path = "a".into();
        let mut b = file(10);
        b.path = "b".into();
        let m = Manifest {
            entries: vec![a, b],
        };
        let empty = Held {
            whole: false,
            data: Vec::new(),
            hashes: None,
        };
        let held: BTreeMap<(u32, u64), Held> = BTreeMap::from([((0, GROUP), empty)]);
        let cap_of = |credit: u64| credit * REORDER_WINDOWS;
        let none = BTreeMap::new();
        let g = |cursor, held_bytes, credit, id, off, len, whole| {
            admit_ordered(
                &m, cursor, &none, &held, held_bytes, credit, id, off, len, whole,
            )
        };
        assert_eq!(
            g((0, 0), 0, GROUP, 0, 0, GROUP, false).unwrap(),
            Admit::Keep
        );
        // Outside the manifest, past the file, misaligned, overrunning: protocol errors.
        assert!(g((0, 0), 0, GROUP, 7, 0, 1, false).is_err());
        assert!(g((0, 0), 0, GROUP, 0, 4 * GROUP, GROUP, false).is_err());
        assert!(g((0, 0), 0, GROUP, 0, 5, GROUP, false).is_err());
        assert!(g((0, 0), 0, GROUP, 0, 2 * GROUP, 2 * GROUP, false).is_err());
        assert!(g((0, 0), 0, GROUP, 1, 0, 11, true).is_err());
        // Behind the cursor, or already held: dropped, not an error.
        assert_eq!(
            g((1, 0), 0, GROUP, 0, 0, GROUP, false).unwrap(),
            Admit::Drop
        );
        assert_eq!(
            g((0, 0), 0, GROUP, 0, GROUP, GROUP, false).unwrap(),
            Admit::Drop
        );
        // Empty chunks are refused, and every entry costs something against the cap.
        assert!(g((0, 0), 0, GROUP, 0, 2 * GROUP, 0, false).is_err());
        assert!(g((0, 0), cap_of(GROUP) - 10, GROUP, 0, 2 * GROUP, 1, false).is_err());
        // The buffer is capped at REORDER_WINDOWS windows of credit.
        let cap = GROUP * REORDER_WINDOWS;
        assert!(g((0, 0), cap - GROUP - 64, GROUP, 0, 2 * GROUP, GROUP, false).is_ok());
        assert!(g((0, 0), cap - GROUP - 63, GROUP, 0, 2 * GROUP, GROUP, false).is_err());
        // A file reset behind the cursor takes its resend from its own next offset on.
        let behind = BTreeMap::from([(0u32, GROUP)]);
        let r = |off| admit_ordered(&m, (1, 0), &behind, &held, 0, GROUP, 0, off, GROUP, false);
        assert_eq!(r(0).unwrap(), Admit::Drop, "before its own next offset");
        assert_eq!(r(GROUP).unwrap(), Admit::Drop, "already held");
        assert_eq!(r(2 * GROUP).unwrap(), Admit::Keep);
    }

    #[test]
    fn a_relay_compares_the_announced_root_with_the_relayed_bytes() {
        let data: Vec<u8> = (0..(3 * GROUP as usize)).map(|i| (i * 13) as u8).collect();
        let cvs: Vec<[u8; 32]> = data
            .chunks(GROUP as usize)
            .enumerate()
            .map(|(i, g)| verify::group_cv(g, i as u64))
            .collect();
        let real = *blake3::hash(&data).as_bytes();
        assert_eq!(real, verify::root_from_cvs(&cvs));
        let lie = [9u8; 32];
        // Everything passed through: the computed root decides, so a lying announcement differs.
        assert_eq!(relay_root(3, Some(cvs.clone()), None, real), real);
        assert_ne!(relay_root(3, Some(cvs), None, lie), lie);
        // A part never passed through (the destination had it): the announcement stands.
        assert_eq!(relay_root(3, None, None, lie), lie);
        // One group: the hash of the chunk that passed through.
        let one = b"one group of bytes";
        let h = *blake3::hash(one).as_bytes();
        assert_eq!(relay_root(1, None, Some(h), lie), h);
        assert_eq!(relay_root(1, None, None, lie), lie);
    }

    #[test]
    fn many_large_files_written_interleaved_stay_within_the_descriptor_cap() {
        let d = std::env::temp_dir().join(format!("p5a-fdcap-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        let n = MAX_OPEN as u32 * 2 + 20;
        let size = 3 * GROUP;
        let m = Manifest {
            entries: (0..n)
                .map(|i| Entry {
                    kind: gen::ENTRY_FILE,
                    mode: 0o644,
                    size,
                    mtime: 0,
                    path: format!("f{i}"),
                    root: None,
                })
                .collect(),
        };
        let body = |i: u32, g: u64| vec![(i as u8).wrapping_add(g as u8 * 40); GROUP as usize];
        // Non-staged (an existing root) and staged (a new one) both.
        for staged in [false, true] {
            let root = d.join(if staged { "new" } else { "old" });
            if !staged {
                std::fs::create_dir_all(&root).unwrap();
            }
            let sink = LocalSink::new(root.clone(), false).with_log(false, PackOpts::default());
            sink.prepare(&m).unwrap();
            // Interleaved: group 0 of every file, then group 1 of every file, ... so every file is
            // evicted from the cache and reopened between its own writes.
            for g in 0..3u64 {
                for i in 0..n {
                    sink.write_at(i, g * GROUP, &body(i, g)).unwrap();
                    assert!(sink.st.lock().unwrap().open.len() <= MAX_OPEN);
                }
                let ids: Vec<u32> = (0..n).collect();
                sink.sync(&ids).unwrap();
            }
            for i in 0..n {
                sink.commit(i).unwrap();
            }
            sink.finish().unwrap();
            for i in 0..n {
                let got = std::fs::read(root.join(format!("f{i}"))).unwrap();
                let want: Vec<u8> = (0..3).flat_map(|g| body(i, g)).collect();
                assert!(got == want, "file {i} (staged: {staged})");
            }
        }
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn an_empty_file_verifies_as_the_empty_root_without_a_read_back() {
        struct NoRead;
        impl Sink for NoRead {
            fn prepare(&self, _: &Manifest) -> io::Result<()> {
                Ok(())
            }
            fn write_at(&self, _: u32, _: u64, _: &[u8]) -> io::Result<()> {
                Ok(())
            }
            fn write_whole(&self, _: u32, _: &[u8]) -> io::Result<()> {
                Ok(())
            }
            fn sync(&self, _: &[u32]) -> io::Result<()> {
                Ok(())
            }
            fn read_at(&self, _: u32, _: u64, _: &mut [u8]) -> io::Result<usize> {
                Err(io::Error::from(io::ErrorKind::Unsupported))
            }
            fn commit(&self, _: u32) -> io::Result<()> {
                Ok(())
            }
            fn finish(&self) -> io::Result<()> {
                Ok(())
            }
        }
        assert_eq!(
            one_group_root(&NoRead, 3, 0),
            Some(*blake3::hash(&[]).as_bytes())
        );
        assert_eq!(one_group_root(&NoRead, 3, 10), None);
    }

    #[test]
    fn a_logged_batch_leaves_files_unswept_until_the_sweep_and_drops_every_segment() {
        let (t, jd) = log_dirs("sweep");
        let n = 40;
        let (sink, groups, st) = logged(&t, &jd, n);
        assert!(groups.len() >= 2, "segments of 512 bytes roll: {groups:?}");
        assert_eq!(
            groups.iter().map(|g| g.files.len()).sum::<usize>(),
            n,
            "every file is in exactly one group"
        );
        assert_eq!(st.unswept.len(), n);
        assert_eq!(sink.unswept(), n);
        for i in 0..n {
            assert_eq!(
                std::fs::read(t.join(format!("dest.ava-part/d/{i}"))).unwrap(),
                log_body(i)
            );
        }
        let ids = sink.sweep(true).unwrap();
        assert_eq!(ids.len(), n);
        sink.sweep_journaled(&ids);
        assert_eq!(sink.unswept(), 0);
        sink.log_cleanup();
        let packs = std::fs::read_dir(&jd)
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().starts_with("pack."))
            .count();
        assert_eq!(packs, 0);
    }

    #[test]
    fn a_restart_re_makes_files_lost_with_the_page_cache_from_the_log() {
        let (t, jd) = log_dirs("recover");
        let n = 30;
        let (sink, _groups, st) = logged(&t, &jd, n);
        drop(sink); // the crash: nothing was swept
        for i in 0..n / 2 {
            std::fs::remove_file(t.join(format!("dest.ava-part/d/{i}"))).unwrap();
        }
        std::fs::write(t.join("dest.ava-part/d/20"), b"junk").unwrap();
        let again = LocalSink::new(t.join("dest"), false).with_log(true, quick());
        again.enable_log(&jd);
        again.prepare(&log_manifest(n)).unwrap();
        let lost = again.recover_log(&st).unwrap();
        assert!(lost.is_empty(), "{lost:?}");
        for i in 0..n {
            assert_eq!(
                std::fs::read(t.join(format!("dest.ava-part/d/{i}"))).unwrap(),
                log_body(i),
                "file {i}"
            );
        }
        let ids = again.sweep(true).unwrap();
        assert_eq!(ids.len(), n);
        again.sweep_journaled(&ids);
        again.log_cleanup();
    }

    #[test]
    fn a_torn_tail_or_a_missing_segment_reports_the_files_to_resend() {
        let (t, jd) = log_dirs("torn");
        let n = 12;
        let (sink, groups, st) = logged(&t, &jd, n);
        drop(sink);
        let last = groups.last().unwrap();
        let p = jd.join(format!("pack.{}", last.segment));
        let len = std::fs::metadata(&p).unwrap().len();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&p)
            .unwrap()
            .set_len(len - 3)
            .unwrap();
        let first = &groups[0];
        std::fs::remove_file(jd.join(format!("pack.{}", first.segment))).unwrap();
        let again = LocalSink::new(t.join("dest"), false).with_log(true, quick());
        again.enable_log(&jd);
        again.prepare(&log_manifest(n)).unwrap();
        let lost = again.recover_log(&st).unwrap();
        let mut expect: BTreeSet<u32> = first.ids();
        expect.insert(last.files.last().unwrap().id);
        assert_eq!(lost.into_iter().collect::<BTreeSet<u32>>(), expect);
    }

    #[test]
    fn recovery_runs_whatever_the_log_setting_when_the_replayed_state_has_unswept_files() {
        // a job that crashed with the log on and restarts with it off (the macOS default, or
        // AVA1_LOG_SMALL=0) must still re-make and sweep its files
        let (t, jd) = log_dirs("logoff");
        let n = 20;
        let (sink, _g, st) = logged(&t, &jd, n);
        drop(sink);
        for i in 0..n / 2 {
            std::fs::remove_file(t.join(format!("dest.ava-part/d/{i}"))).unwrap();
        }
        let off = LocalSink::new(t.join("dest"), false).with_log(false, quick());
        off.enable_log(&jd);
        off.prepare(&log_manifest(n)).unwrap();
        let lost = off.recover_log(&st).unwrap();
        assert!(lost.is_empty(), "{lost:?}");
        for i in 0..n {
            assert_eq!(
                std::fs::read(t.join(format!("dest.ava-part/d/{i}"))).unwrap(),
                log_body(i),
                "file {i}"
            );
        }
        let ids = off.sweep(true).unwrap();
        assert_eq!(ids.len(), n);
        off.sweep_journaled(&ids);
        off.log_cleanup();
        // ... and with the log off, new small files still go the per-file way
        off.write_whole(1, &log_body(0)).unwrap();
        assert_eq!(off.unswept(), 0);
    }

    /// A sink that watches the journal at the moments the durability order matters.
    struct Spy {
        inner: LocalSink,
        jd: PathBuf,
        seen: Mutex<Vec<String>>,
    }

    impl Spy {
        fn replay(&self) -> State {
            let (_, recs) = Journal::open(&self.jd).unwrap();
            let mut st = State::default();
            for r in &recs {
                st.apply(r);
            }
            st
        }
        fn sweeps(&self) -> usize {
            Journal::open(&self.jd)
                .unwrap()
                .1
                .iter()
                .filter(|r| matches!(r, Record::Sweep(_)))
                .count()
        }
        fn packs(&self) -> usize {
            std::fs::read_dir(&self.jd)
                .unwrap()
                .flatten()
                .filter(|e| e.file_name().to_string_lossy().starts_with("pack."))
                .count()
        }
    }

    impl Sink for Spy {
        fn prepare(&self, m: &Manifest) -> io::Result<()> {
            self.inner.prepare(m)
        }
        fn write_at(&self, id: u32, off: u64, d: &[u8]) -> io::Result<()> {
            self.inner.write_at(id, off, d)
        }
        fn write_whole(&self, id: u32, d: &[u8]) -> io::Result<()> {
            self.inner.write_whole(id, d)
        }
        fn sync(&self, ids: &[u32]) -> io::Result<()> {
            self.inner.sync(ids)
        }
        fn read_at(&self, id: u32, off: u64, b: &mut [u8]) -> io::Result<usize> {
            self.inner.read_at(id, off, b)
        }
        fn commit(&self, id: u32) -> io::Result<()> {
            self.inner.commit(id)
        }
        fn finish(&self) -> io::Result<()> {
            self.inner.finish()
        }
        fn unswept(&self) -> usize {
            self.inner.unswept()
        }
        fn sweep(&self, force: bool) -> io::Result<Vec<u32>> {
            let ids = self.inner.sweep(force)?;
            // I2: the files are synced before the record that says so: no JnlSweep is there yet
            self.seen.lock().unwrap().push(format!(
                "sweep returned {} files, {} sweep records so far",
                ids.len(),
                self.sweeps()
            ));
            Ok(ids)
        }
        fn sweep_journaled(&self, ids: &[u32]) {
            // I3: the segments go only after the sweep is durable: the record is there, the packs still are
            self.seen.lock().unwrap().push(format!(
                "journaled {} files: {} sweep records, {} pack files",
                ids.len(),
                self.sweeps(),
                self.packs()
            ));
            let st = self.replay();
            assert!(
                ids.iter().all(|i| !st.unswept.contains(i)),
                "the journal still lists swept files as unswept"
            );
            self.inner.sweep_journaled(ids)
        }
    }

    #[tokio::test]
    async fn the_sweep_is_journaled_after_its_files_and_before_a_segment_is_deleted() {
        let (t, jd) = log_dirs("order");
        let n = 24;
        let (inner, _groups, st0) = logged(&t, &jd, n);
        // a journal holding what the batches would have written
        let open = JnlOpen {
            job_id: [9; 16],
            manifest_hash: [1; 32],
            kind: gen::JOB_DOWNLOAD,
            flags: 0,
            staged: 1,
            root: "x".into(),
            owner: None,
        };
        let mut jnl = Journal::create(&jd, &open).unwrap();
        let mut st = State::default();
        st.apply(&Record::Open(open));
        let rec = Record::Snapshot(st0.snapshot());
        jnl.append(&rec).unwrap();
        st.apply(&rec);
        let spy = Arc::new(Spy {
            inner,
            jd: jd.clone(),
            seen: Mutex::default(),
        });
        let sink: Arc<dyn Sink> = spy.clone();
        let (jnl, st) = sweep_logged(None, &sink, jnl, st, Sweep::All, &AtomicBool::new(false))
            .await
            .unwrap();
        assert!(st.unswept.is_empty());
        drop(jnl);
        let seen = spy.seen.lock().unwrap().clone();
        assert!(
            seen.iter()
                .any(|l| l.starts_with("sweep returned") && l.ends_with("0 sweep records so far")),
            "{seen:?}"
        );
        assert!(
            seen.iter()
                .any(|l| l.starts_with("journaled") && l.contains("1 sweep records")),
            "{seen:?}"
        );
        assert!(
            seen.iter()
                .filter(|l| l.starts_with("journaled"))
                .all(|l| !l.ends_with("0 pack files")),
            "a segment was deleted before its sweep was journaled: {seen:?}"
        );
    }

    #[test]
    fn the_unswept_cap_reports_pressure() {
        let (t, jd) = log_dirs("cap");
        let m = log_manifest(8);
        let sink = LocalSink::new(t.join("dest"), false).with_log(
            true,
            PackOpts {
                segment: 1 << 20,
                max_unswept: 100,
                age: Duration::from_secs(60),
            },
        );
        sink.enable_log(&jd);
        sink.prepare(&m).unwrap();
        assert!(!sink.log_pressure());
        for i in 0..8 {
            sink.write_whole(i as u32 + 1, &log_body(i)).unwrap();
        }
        assert!(sink.log_pressure(), "8 records pass 100 bytes");
        let ids: Vec<u32> = (1..=8).collect();
        let g = sink.sync_batch(&ids, &[]).unwrap();
        sink.batch_journaled(&g);
        assert!(
            sink.sweep(false).unwrap().is_empty(),
            "nothing is old enough yet"
        );
        let swept = sink.sweep(true).unwrap();
        sink.sweep_journaled(&swept);
        assert!(!sink.log_pressure());
    }

    #[cfg(unix)]
    #[test]
    fn directory_syncs_cover_every_directory_and_report_a_failure() {
        let t = std::env::temp_dir().join(format!("ava1-syncdirs-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&t);
        let dirs: BTreeSet<PathBuf> = (0..37)
            .map(|i| {
                let d = t.join(format!("d{i:02}"));
                std::fs::create_dir_all(&d).unwrap();
                d
            })
            .collect();
        sync_dirs(&dirs).unwrap();
        let mut one_gone = dirs.clone();
        one_gone.insert(t.join("missing"));
        assert!(
            sync_dirs(&one_gone).is_err(),
            "a directory that cannot be opened is an error"
        );
        let two: BTreeSet<PathBuf> = dirs.iter().take(2).cloned().collect();
        sync_dirs(&two).unwrap();
        let _ = std::fs::remove_dir_all(&t);
    }

    use crate::conn::{FrameReader, FrameWriter};
    use crate::manifest::Entry;
    use crate::router::{ConnTx, Router};
    use crate::session::Timing;
    use tokio::io::{duplex, split};
    use tokio::sync::mpsc;

    /// A `JobLink` over an in-memory pipe whose control frames a drain task consumes, so
    /// the batch's Durable frames never block on a full outbox. The `Link` comes back too:
    /// dropping it aborts the connection's tasks and the outbox's sends would fail.
    fn test_link(job: [u8; 16]) -> (JobLink, crate::link::Link) {
        let timing = Timing {
            ping_every: Duration::from_secs(3600),
            dead_after: Duration::from_secs(3600),
            handshake: Duration::from_secs(1),
            min_frame_rate: crate::link::MIN_FRAME_RATE,
        };
        let (a, b) = duplex(1 << 20);
        let (ar, aw) = split(a);
        let (tx, mut rx) = mpsc::channel(crate::link::DELIVER_DEPTH);
        let (link, outbox) =
            crate::link::drive(FrameReader::new(ar), FrameWriter::new(aw), timing, tx);
        tokio::spawn(async move {
            let _keep = b; // the peer half stays open: the writer must not see EOF
            while rx.recv().await.is_some() {}
        });
        (
            JobLink::new(job, Arc::new(Router::default()), ConnTx::new(outbox), None),
            link,
        )
    }

    struct NoopSink;
    impl Sink for NoopSink {
        fn prepare(&self, _m: &Manifest) -> io::Result<()> {
            Ok(())
        }
        fn write_at(&self, _id: u32, _off: u64, _data: &[u8]) -> io::Result<()> {
            Ok(())
        }
        fn write_whole(&self, _id: u32, _data: &[u8]) -> io::Result<()> {
            Ok(())
        }
        fn sync(&self, _ids: &[u32]) -> io::Result<()> {
            Ok(())
        }
        fn read_at(&self, _id: u32, _off: u64, _buf: &mut [u8]) -> io::Result<usize> {
            Ok(0)
        }
        fn commit(&self, _id: u32) -> io::Result<()> {
            Ok(())
        }
        fn finish(&self) -> io::Result<()> {
            Ok(())
        }
    }

    /// The receiver compacts its journal once it passes COMPACT_AT: the batch is the
    /// caller, and the rewritten file (Open ‖ Snapshot)
    /// replays to exactly the applied state — the same property the journal tests pin for the
    /// journal itself.
    #[tokio::test]
    async fn batch_compacts_the_journal_once_it_passes_compact_at() {
        let dir = std::env::temp_dir().join(format!("ava1-recv-compact-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let job = [0x44; 16];
        let m = Arc::new(Manifest {
            entries: vec![Entry {
                kind: gen::ENTRY_FILE,
                mode: 0o644,
                size: 2 * GROUP + 7,
                mtime: 0,
                path: "big".into(),
                root: None,
            }],
        });
        let open = JnlOpen {
            job_id: job,
            manifest_hash: m.hash(),
            kind: gen::JOB_DOWNLOAD,
            flags: 0,
            staged: 0,
            root: "/dest".into(),
            owner: None,
        };
        let mut jnl = Journal::create(&dir, &open).unwrap();
        let mut st = State::default();
        st.apply(&Record::Open(open.clone()));
        // Grow the journal past COMPACT_AT with the durable-file batches a long upload
        // appends (a 400-run batch is ~5.6 KiB on disk, so ~190 of them cross 1 MiB).
        let mut i = 0u32;
        while jnl.len() <= journal::COMPACT_AT {
            let rec = Record::Batch(JnlBatch {
                files: (0..400)
                    .map(|k| gen::FileRun {
                        first: i * 400 + 1 + k,
                        count: 1,
                    })
                    .collect(),
                ranges: Vec::new(),
                roots: Vec::new(),
                pack_len: None,
                pack_offset: None,
                pack_segment: None,
            });
            st.apply(&rec);
            jnl.append(&rec).unwrap();
            i += 1;
            assert!(i < 10_000, "the journal never crossed COMPACT_AT");
        }
        let before = jnl.len();
        assert!(before > journal::COMPACT_AT);
        // One large file with a freshly written range: the batch syncs, journals the range
        // and — now past COMPACT_AT — compacts.
        let mut large = HashMap::new();
        large_of(&mut large, &dir, &m, 0).unwrap();
        large.get_mut(&0).unwrap().written.insert(0, GROUP);
        let (link, _keep_link) = test_link(job);
        let sink: Arc<dyn Sink> = Arc::new(NoopSink);
        let mut done = BTreeSet::new();
        let pg = Arc::default();
        let snap = snapshot_batch(
            job,
            link.control.clone(),
            &sink,
            &m,
            jnl,
            &open,
            st,
            &pg,
            &mut Vec::new(),
            &mut large,
            &tokio::sync::mpsc::unbounded_channel().0,
            &Arc::default(),
        )
        .unwrap();
        let out = batch_task(snap).await.unwrap();
        fold_batch(&mut done, &mut large, &pg, &m, &out);
        let (jnl, st) = (out.jnl, out.st);
        assert!(
            jnl.len() <= journal::COMPACT_AT,
            "a compaction brings the journal back under the threshold: {}",
            jnl.len()
        );
        assert!(
            jnl.len() < before,
            "the journal shrank: {} -> {}",
            before,
            jnl.len()
        );
        drop(jnl);
        let (_, recs) = Journal::open(&dir).unwrap();
        let mut st2 = State::default();
        for r in &recs {
            st2.apply(r);
        }
        assert_eq!(st2, st, "a compaction loses no state");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_resumed_job_waits_longer_and_only_a_batch_with_work_is_progress() {
        assert_eq!(progress_limit(None, false), PROGRESS_DEADLINE);
        assert_eq!(progress_limit(None, true), RESUME_PROGRESS_DEADLINE);
        assert_eq!(
            progress_limit(Some(Duration::from_millis(400)), true),
            Duration::from_secs(10)
        );
        assert_eq!(
            progress_limit(Some(Duration::from_millis(400)), false),
            Duration::from_millis(400)
        );
        assert_eq!(PROGRESS_DEADLINE * RESUME_FACTOR, RESUME_PROGRESS_DEADLINE);
        // A long sync that returns nothing durable still counts; the empty periodic one does not.
        assert!(batch_is_progress(true));
        assert!(!batch_is_progress(false));
    }

    #[test]
    fn the_final_sync_does_not_wait_for_the_tick() {
        let soon = Duration::from_millis(5);
        // Mid-stream: not due before the interval.
        assert!(!sync_due(soon, false));
        // Every file is in: due at once, whatever the interval says.
        assert!(sync_due(soon, true));
        // And the regular cadence still fires.
        assert!(sync_due(SYNC_EVERY, false));
    }

    #[test]
    fn a_bundle_write_retries_a_bad_root_and_writes_the_rest() {
        use std::sync::Mutex as M;
        #[derive(Default)]
        struct Rec(M<Vec<u32>>);
        impl Sink for Rec {
            fn prepare(&self, _m: &Manifest) -> io::Result<()> {
                Ok(())
            }
            fn write_at(&self, _i: u32, _o: u64, _d: &[u8]) -> io::Result<()> {
                Ok(())
            }
            fn write_whole(&self, id: u32, _d: &[u8]) -> io::Result<()> {
                self.0.lock().unwrap().push(id);
                Ok(())
            }
            fn sync(&self, _ids: &[u32]) -> io::Result<()> {
                Ok(())
            }
            fn read_at(&self, _i: u32, _o: u64, _b: &mut [u8]) -> io::Result<usize> {
                Ok(0)
            }
            fn commit(&self, _i: u32) -> io::Result<()> {
                Ok(())
            }
            fn finish(&self) -> io::Result<()> {
                Ok(())
            }
        }
        let sink = Rec::default();
        let good = b"abc".to_vec();
        let root = *blake3::hash(&good).as_bytes();
        let out = write_bundle(
            &sink,
            vec![
                (1, root, good.clone()),
                (2, [0u8; 32], good.clone()),
                (3, root, good),
            ],
            777,
        )
        .unwrap();
        assert_eq!(out.ok, vec![1, 3]);
        assert_eq!(out.retry, vec![(2, gen::RETRY_VERIFY)]);
        assert_eq!(out.credit, 777);
        assert_eq!(*sink.0.lock().unwrap(), vec![1, 3]); // the bad one was never written
    }

    // ---- commit off the sink lock, bounded parallel ----

    fn large_manifest(n: u32, size: u64) -> Manifest {
        Manifest {
            entries: (0..n)
                .map(|i| Entry {
                    kind: gen::ENTRY_FILE,
                    mode: 0o644,
                    size,
                    mtime: 0,
                    path: format!("f{i}"),
                    root: None,
                })
                .collect(),
        }
    }

    #[test]
    fn a_commit_holds_no_sink_lock_while_it_fsyncs_and_renames() {
        let d = std::env::temp_dir().join(format!("p5a-commitlock-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        let m = large_manifest(2, 3 * GROUP);
        let sink =
            Arc::new(LocalSink::new(d.join("new"), false).with_log(false, PackOpts::default()));
        sink.prepare(&m).unwrap();
        for id in 0..2 {
            sink.write_at(id, 0, &vec![id as u8 + 1; GROUP as usize])
                .unwrap();
        }
        // The commit of file 0 parks right after it has taken its descriptor, where the fsync and
        // the rename would run.
        let (parked_tx, parked_rx) = std::sync::mpsc::channel::<()>();
        let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
        let go_rx = Mutex::new(go_rx);
        let parked_tx = Mutex::new(parked_tx);
        *sink.commit_hook.lock().unwrap() = Some(Box::new(move |_id| {
            parked_tx.lock().unwrap().send(()).unwrap();
            let _ = go_rx.lock().unwrap().recv_timeout(Duration::from_secs(20));
        }));
        let s2 = sink.clone();
        let t = std::thread::spawn(move || s2.commit(0));
        parked_rx.recv_timeout(Duration::from_secs(20)).unwrap();
        // Other sink calls proceed while that commit is parked: a write, a sync, a read.
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let s3 = sink.clone();
        std::thread::spawn(move || {
            s3.write_at(1, GROUP, &vec![9; GROUP as usize]).unwrap();
            s3.sync(&[1]).unwrap();
            let mut b = [0u8; 4];
            s3.read_at(1, 0, &mut b).unwrap();
            done_tx.send(()).unwrap();
        });
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("a sink call waited behind a parked commit: the lock is held");
        go_tx.send(()).unwrap();
        t.join().unwrap().unwrap();
        assert!(d.join("new.ava-part/f0").exists());
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn two_commits_of_one_path_never_overlap() {
        let d = std::env::temp_dir().join(format!("p5a-commitrace-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        let m = large_manifest(1, 2 * GROUP);
        let sink =
            Arc::new(LocalSink::new(d.join("new"), false).with_log(false, PackOpts::default()));
        sink.prepare(&m).unwrap();
        sink.write_at(0, 0, &vec![1; GROUP as usize]).unwrap();
        let (parked_tx, parked_rx) = std::sync::mpsc::channel::<()>();
        let (go_tx, go_rx) = std::sync::mpsc::channel::<()>();
        let go_rx = Mutex::new(go_rx);
        let parked_tx = Mutex::new(parked_tx);
        *sink.commit_hook.lock().unwrap() = Some(Box::new(move |_id| {
            parked_tx.lock().unwrap().send(()).unwrap();
            let _ = go_rx.lock().unwrap().recv_timeout(Duration::from_secs(20));
        }));
        let s2 = sink.clone();
        let t = std::thread::spawn(move || s2.commit(0));
        parked_rx.recv_timeout(Duration::from_secs(20)).unwrap();
        // A second commit of the same file while the first is in flight is refused, not raced.
        let e = sink.commit(0).unwrap_err();
        assert!(e.to_string().contains("already"), "{e}");
        go_tx.send(()).unwrap();
        t.join().unwrap().unwrap();
        // Done: the path is free again (a re-run after a reset commits normally).
        *sink.commit_hook.lock().unwrap() = None;
        sink.write_at(0, 0, &vec![2; 2 * GROUP as usize]).unwrap();
        sink.commit(0).unwrap();
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn a_crash_between_the_commit_and_its_journal_record_resumes() {
        // The rename is in place but no record names the file done. Staged (a new folder): the
        // bytes sit in the staging folder, the resume check re-reads them and the commit is a
        // no-op. Into an existing folder: the part file is gone, so the resume check's read fails
        // (the file is reset and resent) and a second run commits over the first run's file.
        for staged in [true, false] {
            let d = std::env::temp_dir()
                .join(format!("p5a-commitcrash-{staged}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&d);
            std::fs::create_dir_all(&d).unwrap();
            let root = d.join("new");
            if !staged {
                std::fs::create_dir_all(&root).unwrap();
            }
            let m = large_manifest(1, 2 * GROUP);
            let first = LocalSink::new(root.clone(), false).with_log(false, PackOpts::default());
            first.prepare(&m).unwrap();
            first.write_at(0, 0, &vec![1; 2 * GROUP as usize]).unwrap();
            first.sync(&[0]).unwrap();
            first.commit(0).unwrap();
            drop(first); // the crash: nothing journaled
            let second = LocalSink::new(root.clone(), false).with_log(false, PackOpts::default());
            second.prepare(&m).unwrap();
            let mut b = vec![0u8; GROUP as usize];
            let intact = second.read_at(0, 0, &mut b).is_ok();
            assert_eq!(
                intact, staged,
                "staged bytes verify; a lost part file is reset"
            );
            let fill = if intact { 1 } else { 7 };
            if !intact {
                second
                    .write_at(0, 0, &vec![fill; 2 * GROUP as usize])
                    .unwrap();
                second.sync(&[0]).unwrap();
            }
            second.commit(0).unwrap();
            second.sync_committed(&[0]).unwrap();
            second.finish().unwrap();
            let got = std::fs::read(root.join("f0")).unwrap();
            assert!(got.len() == 2 * GROUP as usize && got.iter().all(|&x| x == fill));
            assert!(!root.join("f0.ava-part").exists());
            let _ = std::fs::remove_dir_all(&d);
        }
    }

    /// A sink whose commit sleeps, counting how many run at once and what the journal held when
    /// the committed names were synced.
    struct SlowCommit {
        delay: Duration,
        now: std::sync::atomic::AtomicUsize,
        peak: std::sync::atomic::AtomicUsize,
        finished: std::sync::atomic::AtomicUsize,
        jd: PathBuf,
        at_sync: Mutex<Option<(usize, usize)>>,
        fail: Option<u32>,
    }

    impl Sink for SlowCommit {
        fn prepare(&self, _: &Manifest) -> io::Result<()> {
            Ok(())
        }
        fn write_at(&self, _: u32, _: u64, _: &[u8]) -> io::Result<()> {
            Ok(())
        }
        fn write_whole(&self, _: u32, _: &[u8]) -> io::Result<()> {
            Ok(())
        }
        fn sync(&self, _: &[u32]) -> io::Result<()> {
            Ok(())
        }
        fn read_at(&self, _: u32, _: u64, _: &mut [u8]) -> io::Result<usize> {
            Ok(0)
        }
        fn commit(&self, id: u32) -> io::Result<()> {
            let n = self.now.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak.fetch_max(n, Ordering::SeqCst);
            std::thread::sleep(self.delay);
            self.now.fetch_sub(1, Ordering::SeqCst);
            if self.fail == Some(id) {
                return Err(io::Error::other("rename failed"));
            }
            self.finished.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
        fn sync_committed(&self, ids: &[u32]) -> io::Result<()> {
            // every commit has returned, and the journal does not yet call any of them done
            let (j, recs) = Journal::open(&self.jd).unwrap();
            drop(j);
            let mut st = State::default();
            for r in &recs {
                st.apply(r);
            }
            let named = ids.iter().filter(|i| st.done.contains(i)).count();
            *self.at_sync.lock().unwrap() = Some((self.finished.load(Ordering::SeqCst), named));
            Ok(())
        }
        fn finish(&self) -> io::Result<()> {
            Ok(())
        }
    }

    async fn run_commit_batch(
        tag: &str,
        n: u32,
        sink: Arc<SlowCommit>,
        dir: &Path,
    ) -> (Result<BatchDone, SendError>, Duration) {
        let job = [0x55; 16];
        let m = Arc::new(large_manifest(n, 16));
        let open = JnlOpen {
            job_id: job,
            manifest_hash: m.hash(),
            kind: gen::JOB_DOWNLOAD,
            flags: 0,
            staged: 0,
            root: format!("/{tag}"),
            owner: None,
        };
        let jnl = Journal::create(dir, &open).unwrap();
        let mut st = State::default();
        st.apply(&Record::Open(open.clone()));
        let zero_root = *blake3::hash(&[0u8; 16]).as_bytes();
        let mut large = HashMap::new();
        for id in 0..n {
            let mut l = new_large(dir, &m, id, &large).unwrap();
            l.written.insert(0, 16);
            l.root = Some(zero_root);
            large.insert(id, l);
        }
        let (link, _keep) = test_link(job);
        let s: Arc<dyn Sink> = sink;
        let pg = Arc::default();
        let snap = snapshot_batch(
            job,
            link.control.clone(),
            &s,
            &m,
            jnl,
            &open,
            st,
            &pg,
            &mut Vec::new(),
            &mut large,
            &tokio::sync::mpsc::unbounded_channel().0,
            &Arc::default(),
        )
        .unwrap();
        let t = Instant::now();
        let r = batch_task(snap).await;
        (r, t.elapsed())
    }

    fn slow(dir: &Path, fail: Option<u32>) -> Arc<SlowCommit> {
        Arc::new(SlowCommit {
            delay: Duration::from_millis(200),
            now: Default::default(),
            peak: Default::default(),
            finished: Default::default(),
            jd: dir.to_path_buf(),
            at_sync: Mutex::new(None),
            fail,
        })
    }

    #[tokio::test]
    async fn eight_large_commits_overlap_and_the_names_sync_before_the_record() {
        let dir = std::env::temp_dir().join(format!("p5a-commitpar-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let sink = slow(&dir, None);
        let (r, _) = run_commit_batch("par", 8, sink.clone(), &dir).await;
        let out = r.unwrap();
        assert_eq!(out.committed.len(), 8);
        let peak = sink.peak.load(Ordering::SeqCst);
        assert!((2..=COMMIT_PAR).contains(&peak), "peak in flight {peak}");
        // names synced after every commit returned and before the journal named any file done
        assert_eq!(*sink.at_sync.lock().unwrap(), Some((8, 0)));
        // and the journal then names all eight
        assert_eq!(out.st.done.len(), 8);
        let (_, recs) = Journal::open(&dir).unwrap();
        let mut st = State::default();
        for r in &recs {
            st.apply(r);
        }
        assert_eq!(st.done.len(), 8);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn a_failed_commit_ends_the_batch_after_the_others_have_returned_and_journals_the_rest() {
        let dir = std::env::temp_dir().join(format!("p5a-commitfail-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let sink = slow(&dir, Some(3));
        let (r, _) = run_commit_batch("fail", 8, sink.clone(), &dir).await;
        assert!(r.is_err());
        // no commit is still running when the error comes back, and no file was called done
        assert_eq!(sink.now.load(Ordering::SeqCst), 0);
        assert_eq!(sink.finished.load(Ordering::SeqCst), 7);
        // the seven that went through are synced and journaled; the failed one is not
        assert_eq!(*sink.at_sync.lock().unwrap(), Some((7, 0)));
        let (_, recs) = Journal::open(&dir).unwrap();
        let mut st = State::default();
        for r in &recs {
            st.apply(r);
        }
        assert_eq!(st.done.len(), 7);
        assert!(!st.done.contains(&3));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A job's link whose inbox the test fills through the router, and the reading half of the
    /// control connection, where the test sees what the receiver sends.
    struct Wired {
        link: JobLink,
        router: Arc<Router>,
        peer: FrameReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>,
        _keep: (
            crate::link::Link,
            tokio::io::WriteHalf<tokio::io::DuplexStream>,
            mpsc::Receiver<crate::conn::Frame>,
        ),
    }

    fn quiet() -> Timing {
        Timing {
            ping_every: Duration::from_secs(3600),
            dead_after: Duration::from_secs(3600),
            handshake: Duration::from_secs(1),
            min_frame_rate: crate::link::MIN_FRAME_RATE,
        }
    }

    /// A connection's sending side (`drive` over a pipe) and the reader of its far end.
    #[allow(clippy::type_complexity)]
    fn piped() -> (
        crate::link::Outbox,
        FrameReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>,
        (
            crate::link::Link,
            tokio::io::WriteHalf<tokio::io::DuplexStream>,
            mpsc::Receiver<crate::conn::Frame>,
        ),
    ) {
        let (a, b) = duplex(1 << 20);
        let (ar, aw) = split(a);
        let (br, bw) = split(b);
        let (tx, rx) = mpsc::channel(crate::link::DELIVER_DEPTH);
        let (link, outbox) =
            crate::link::drive(FrameReader::new(ar), FrameWriter::new(aw), quiet(), tx);
        (outbox, FrameReader::new(br), (link, bw, rx))
    }

    fn wired(job: [u8; 16], opener: Option<Arc<dyn crate::router::LaneOpener>>) -> Wired {
        let router = Arc::new(Router::default());
        let (outbox, peer, keep) = piped();
        let link = JobLink::new(job, router.clone(), ConnTx::new(outbox), opener);
        Wired {
            link,
            router,
            peer,
            _keep: keep,
        }
    }

    fn frame_of<M: FrameMessage>(m: &M, channel: u32) -> crate::conn::Frame {
        crate::conn::Frame {
            ty: M::TYPE,
            flags: 0,
            channel,
            body: m.to_bytes().unwrap(),
        }
    }

    fn opts(tag: &str, credit: u64, deadline: Option<Duration>) -> RecvOptions {
        let jobs_dir = std::env::temp_dir().join(format!("ava1-recv-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&jobs_dir);
        RecvOptions {
            credit,
            flags: 0,
            jobs_dir,
            ordered: false,
            progress: Arc::default(),
            cancel: Arc::default(),
            progress_deadline: deadline,
        }
    }

    fn upload_open(job: [u8; 16]) -> JobOpen {
        JobOpen {
            job_id: job,
            kind: gen::JOB_UPLOAD,
            policy: 0,
            flags: 0,
            root: String::new(),
            src: None,
            credit: None,
            run: None,
        }
    }

    fn small_manifest(sizes: &[u64]) -> Manifest {
        Manifest {
            entries: sizes
                .iter()
                .enumerate()
                .map(|(i, &size)| Entry {
                    kind: gen::ENTRY_FILE,
                    mode: 0o644,
                    size,
                    mtime: 0,
                    path: format!("f{i}"),
                    root: None,
                })
                .collect(),
        }
    }

    /// SPEC.md §11.7: the pages are checked as they arrive, so a manifest whose ids jump is
    /// refused at that page — not buffered, with every page after it, until a ManifestEnd that
    /// a hostile peer never has to send.
    #[tokio::test]
    async fn a_manifest_page_that_breaks_the_ids_is_refused_when_it_arrives() {
        let job = [0x51; 16];
        let mut w = wired(job, None);
        let o = opts("gap", 64 << 20, None);
        let jobs_dir = o.jobs_dir.clone();
        let m = small_manifest(&[1, 2, 3]);
        let mut pages = m.pages(job);
        assert_eq!(pages.len(), 1);
        let mut late = pages[0].clone();
        pages[0].entries.truncate(2);
        late.entries.drain(..2);
        late.entries[0].file_id = 7; // a gap: 2 is missing
        w.router.route_control(frame_of(&pages[0], 0)).await;
        w.router.route_control(frame_of(&late, 0)).await;
        let r = tokio::time::timeout(
            Duration::from_secs(5),
            receive_job(&mut w.link, upload_open(job), Arc::new(NoopSink), o),
        )
        .await
        .expect("a gap in the manifest's ids was buffered instead of refused");
        assert!(
            matches!(r, Err(SendError::Refused { status, .. }) if status == gen::ERR_PROTOCOL),
            "{r:?}"
        );
        let _ = std::fs::remove_dir_all(&jobs_dir);
    }

    /// Reads control frames until one of type `ty` (or none within 5 s).
    async fn until(
        peer: &mut FrameReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>,
        ty: u8,
    ) -> crate::conn::Frame {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let f = peer.recv().await.expect("the control connection ended");
                if f.ty == ty {
                    return f;
                }
            }
        })
        .await
        .expect("the frame never came")
    }

    /// A peer that opens an upload and then sends nothing more (while it keeps the session
    /// alive) must not hold the job forever: the manifest phase has a deadline, and the sender
    /// is told `JobCancel(ERR_STALLED)`.
    #[tokio::test]
    async fn a_manifest_that_never_comes_ends_the_job_at_the_deadline() {
        let job = [0x52; 16];
        let mut w = wired(job, None);
        let o = opts("silent", 64 << 20, Some(Duration::from_millis(300)));
        let jobs_dir = o.jobs_dir.clone();
        let t = Instant::now();
        let r = tokio::time::timeout(
            Duration::from_secs(5),
            receive_job(&mut w.link, upload_open(job), Arc::new(NoopSink), o),
        )
        .await
        .expect("the manifest phase waited past its deadline");
        assert!(matches!(r, Err(SendError::Disconnected(_))), "{r:?}");
        assert!(t.elapsed() >= Duration::from_millis(300));
        until(&mut w.peer, JobOpenAck::TYPE).await;
        let c: JobCancel = until(&mut w.peer, JobCancel::TYPE).await.decode().unwrap();
        assert_eq!(c.reason, gen::ERR_STALLED);
        let _ = std::fs::remove_dir_all(&jobs_dir);
    }

    /// A `JobCancel` during the manifest ends the job there, as it does in the data phase.
    #[tokio::test]
    async fn a_cancel_during_the_manifest_ends_the_job() {
        let job = [0x53; 16];
        let mut w = wired(job, None);
        let o = opts("cancel", 64 << 20, None);
        let jobs_dir = o.jobs_dir.clone();
        let m = small_manifest(&[1]);
        w.router.route_control(frame_of(&m.pages(job)[0], 0)).await;
        let cancel = JobCancel {
            job_id: job,
            reason: gen::ERR_CANCELLED,
        };
        w.router.route_control(frame_of(&cancel, 0)).await;
        let r = tokio::time::timeout(
            Duration::from_secs(5),
            receive_job(&mut w.link, upload_open(job), Arc::new(NoopSink), o),
        )
        .await
        .expect("the cancel was ignored during the manifest");
        assert!(
            matches!(r, Err(SendError::Refused { status, .. }) if status == gen::ERR_CANCELLED),
            "{r:?}"
        );
        let _ = std::fs::remove_dir_all(&jobs_dir);
    }

    /// A blocking-side gate: `pass` counts the caller in and waits until the test opens it.
    #[derive(Default)]
    struct Gate {
        open: Mutex<bool>,
        cv: std::sync::Condvar,
        entered: std::sync::atomic::AtomicUsize,
    }

    impl Gate {
        fn pass(&self) {
            self.entered.fetch_add(1, Ordering::SeqCst);
            let mut g = self.open.lock().unwrap();
            while !*g {
                g = self.cv.wait(g).unwrap();
            }
        }
        fn open(&self) {
            *self.open.lock().unwrap() = true;
            self.cv.notify_all();
        }
        async fn entered(&self, n: usize) {
            tokio::time::timeout(Duration::from_secs(30), async {
                while self.entered.load(Ordering::SeqCst) < n {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the gate was never reached");
        }
    }

    /// Small-file writes and syncs held at a gate each, counting the writes.
    #[derive(Default)]
    struct GatedSink {
        write: Gate,
        sync: Gate,
        writes: std::sync::atomic::AtomicUsize,
    }

    impl Sink for GatedSink {
        fn prepare(&self, _: &Manifest) -> io::Result<()> {
            Ok(())
        }
        fn write_at(&self, _: u32, _: u64, _: &[u8]) -> io::Result<()> {
            Ok(())
        }
        fn write_whole(&self, _: u32, _: &[u8]) -> io::Result<()> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            self.write.pass();
            Ok(())
        }
        fn sync(&self, _: &[u32]) -> io::Result<()> {
            self.sync.pass();
            Ok(())
        }
        fn read_at(&self, _: u32, _: u64, _: &mut [u8]) -> io::Result<usize> {
            Ok(0)
        }
        fn commit(&self, _: u32) -> io::Result<()> {
            Ok(())
        }
        fn finish(&self) -> io::Result<()> {
            Ok(())
        }
    }

    /// Opens both gates when the test ends, however it ends: a failed assertion must not leave
    /// a blocking thread parked at a gate (the runtime's shutdown would wait on it forever).
    struct OpenOnDrop(Arc<GatedSink>);

    impl Drop for OpenOnDrop {
        fn drop(&mut self) {
            self.0.write.open();
            self.0.sync.open();
        }
    }

    /// SPEC.md §15.2: a duplicate record for a small file that is being written, or written and
    /// in the sync batch, is dropped — never written again (a second write truncates the file,
    /// possibly after the batch synced and journaled it, so a crash leaves a short file the
    /// journal calls done). Its frame is still acknowledged and its credit returned, so the
    /// sender (which requeued it after a lane death) is not left waiting.
    #[tokio::test]
    async fn a_duplicate_bundle_while_the_first_is_in_flight_is_not_written_again() {
        let job = [0x54; 16];
        let w = wired(job, None);
        let Wired {
            mut link,
            router,
            mut peer,
            _keep,
        } = w;
        let o = opts("dup", 64 << 20, None);
        let jobs_dir = o.jobs_dir.clone();
        let data = b"tiny file".to_vec();
        let m = Arc::new(small_manifest(&[data.len() as u64]));
        let sink = Arc::new(GatedSink::default());
        let _open = OpenOnDrop(sink.clone());
        let s2: Arc<dyn Sink> = sink.clone();
        let task = tokio::spawn(async move { run(&mut link, m, None, s2, o).await });
        let bundle = Bundle {
            job_id: job,
            records: vec![gen::BundleRecord {
                file_id: 0,
                root: *blake3::hash(&data).as_bytes(),
                data: data.clone(),
            }],
        };
        let len = frame_of(&bundle, 0).body.len() as u64;
        // The first copy is being written; a second arrives.
        router.route_lane(1, frame_of(&bundle, 0)).await;
        sink.write.entered(1).await;
        router.route_lane(1, frame_of(&bundle, 1)).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            sink.writes.load(Ordering::SeqCst),
            1,
            "a duplicate of a file being written was written again"
        );
        // The file is written and its batch is syncing; a third copy arrives.
        sink.write.open();
        sink.sync.entered(1).await;
        router.route_lane(1, frame_of(&bundle, 2)).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            sink.writes.load(Ordering::SeqCst),
            1,
            "a duplicate of a file in the sync batch was written again"
        );
        sink.sync.open();
        // Every copy is acknowledged and its credit comes back before the job is done.
        let (mut received, mut credit) = (0, 0u64);
        let done = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let f = peer.recv().await.expect("the control connection ended");
                match f.ty {
                    Received::TYPE => received += 1,
                    Credit::TYPE => credit += f.decode::<Credit>().unwrap().bytes,
                    JobDone::TYPE => return f.decode::<JobDone>().unwrap(),
                    _ => {}
                }
            }
        })
        .await
        .expect("the job never finished");
        assert_eq!(done.status, gen::STATUS_OK);
        assert_eq!(received, 3);
        assert_eq!(credit, 3 * len);
        task.await.unwrap().unwrap();
        assert_eq!(sink.writes.load(Ordering::SeqCst), 1);
        let _ = std::fs::remove_dir_all(&jobs_dir);
    }

    /// The lanes a test opener was asked to close.
    #[derive(Default)]
    struct Closes(Mutex<Vec<u16>>);

    impl crate::router::LaneOpener for Closes {
        fn open(&self) -> crate::router::BoxFut<'_, Result<u16, crate::Ava1Error>> {
            Box::pin(async { Err(crate::Ava1Error::Lost("no lanes in this test".into())) })
        }
        fn close(&self, id: u16) {
            self.0.lock().unwrap().push(id);
        }
    }

    /// SPEC.md §12.4: a lane frame past the credit outstanding is answered with a sealed
    /// `Error{ERR_CREDIT}` on that lane and the lane is closed — the receiver does not leave it
    /// open for a peer that ignores the Error to keep pushing 16 MiB frames through.
    #[tokio::test]
    async fn a_frame_past_the_credit_gets_err_credit_and_its_lane_is_closed() {
        let job = [0x55; 16];
        let closes = Arc::new(Closes::default());
        let w = wired(job, Some(closes.clone()));
        let Wired {
            mut link,
            router,
            _keep,
            ..
        } = w;
        let (lane_out, mut lane_peer, _lane_keep) = piped();
        let gen_no = router.lane_up(4, lane_out);
        let closer = router.lane_closer(4, gen_no).expect("the lane is up");
        let o = opts("credit", 1000, None);
        let jobs_dir = o.jobs_dir.clone();
        let m = Arc::new(small_manifest(&[10]));
        let task = tokio::spawn(async move {
            let _ = run(&mut link, m, None, Arc::new(NoopSink), o).await;
        });
        let mut body = vec![0u8; 2000];
        body[..16].copy_from_slice(&job);
        router
            .route_lane(
                4,
                crate::conn::Frame {
                    ty: Chunk::TYPE,
                    flags: 0,
                    channel: 0,
                    body,
                },
            )
            .await;
        let f = until(&mut lane_peer, gen::Error::TYPE).await;
        assert_eq!(f.decode::<gen::Error>().unwrap().code, gen::ERR_CREDIT);
        tokio::time::timeout(Duration::from_secs(5), closer.notified())
            .await
            .expect("the lane was not closed after ERR_CREDIT");
        tokio::time::timeout(Duration::from_secs(5), async {
            while closes.0.lock().unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the dialling side's opener was not asked to close the lane");
        assert_eq!(*closes.0.lock().unwrap(), vec![4]);
        task.abort();
        let _ = std::fs::remove_dir_all(&jobs_dir);
    }

    /// A `LocalSink` with optional gates at the entry of `prepare`, `write_at` and `finish`.
    #[derive(Default)]
    struct Hooks {
        /// At the look for missing files; in a run that resumes nothing, the last one.
        look: Option<Arc<Gate>>,
        /// It leaves files out that its caller has elsewhere (`transient_relay` with a hint).
        relay: bool,
    }

    struct HookSink {
        inner: LocalSink,
        hooks: Hooks,
        prepare: Option<Arc<Gate>>,
        write: Option<Arc<Gate>>,
        finish: Option<Arc<Gate>>,
    }

    impl Sink for HookSink {
        fn prepare(&self, m: &Manifest) -> io::Result<()> {
            if let Some(g) = &self.prepare {
                g.pass();
            }
            self.inner.prepare(m)
        }
        fn write_at(&self, id: u32, off: u64, d: &[u8]) -> io::Result<()> {
            if let Some(g) = &self.write {
                g.pass();
            }
            self.inner.write_at(id, off, d)
        }
        fn write_whole(&self, id: u32, d: &[u8]) -> io::Result<()> {
            self.inner.write_whole(id, d)
        }
        fn write_whole_root(&self, id: u32, root: &[u8; 32], d: &[u8]) -> io::Result<()> {
            self.inner.write_whole_root(id, root, d)
        }
        fn sync(&self, ids: &[u32]) -> io::Result<()> {
            self.inner.sync(ids)
        }
        fn enable_log(&self, dir: &Path) {
            self.inner.enable_log(dir)
        }
        fn sync_batch(&self, small: &[u32], large: &[u32]) -> io::Result<Vec<LoggedGroup>> {
            self.inner.sync_batch(small, large)
        }
        fn batch_journaled(&self, g: &[LoggedGroup]) {
            self.inner.batch_journaled(g)
        }
        fn unswept(&self) -> usize {
            self.inner.unswept()
        }
        fn log_pressure(&self) -> bool {
            self.inner.log_pressure()
        }
        fn sweep(&self, force: bool) -> io::Result<Vec<u32>> {
            self.inner.sweep(force)
        }
        fn sweep_journaled(&self, ids: &[u32]) {
            self.inner.sweep_journaled(ids)
        }
        fn recover_log(&self, st: &State) -> io::Result<Vec<u32>> {
            self.inner.recover_log(st)
        }
        fn log_cleanup(&self) {
            self.inner.log_cleanup()
        }
        fn read_at(&self, id: u32, off: u64, b: &mut [u8]) -> io::Result<usize> {
            self.inner.read_at(id, off, b)
        }
        fn commit(&self, id: u32) -> io::Result<()> {
            self.inner.commit(id)
        }
        fn sync_committed(&self, ids: &[u32]) -> io::Result<()> {
            self.inner.sync_committed(ids)
        }
        fn finish(&self) -> io::Result<()> {
            if let Some(g) = &self.finish {
                g.pass();
            }
            self.inner.finish()
        }
        fn resume_key(&self) -> Option<(String, bool)> {
            self.inner.resume_key()
        }
        fn resume_staged(&self, journaled: bool, all_done: bool) {
            self.inner.resume_staged(journaled, all_done)
        }
        fn discard_staged(&self) -> io::Result<()> {
            self.inner.discard_staged()
        }
        fn missing(&self, done: &BTreeSet<u32>) -> Vec<u32> {
            if let Some(g) = &self.hooks.look {
                g.pass();
            }
            self.inner.missing(done)
        }
        fn transient_relay(&self) -> bool {
            self.hooks.relay
        }
    }

    fn staged_opts(jobs_dir: &Path) -> RecvOptions {
        RecvOptions {
            credit: 64 << 20,
            flags: 0,
            jobs_dir: jobs_dir.to_path_buf(),
            ordered: false,
            progress: Arc::default(),
            cancel: Arc::default(),
            progress_deadline: None,
        }
    }

    /// A retry that starts while the first attempt is still in its end sequence (the session
    /// dropped as the download finished; the first attempt's finish runs on regardless) must
    /// not end with "appeared during the download". The retry's sink was built before the first
    /// attempt renamed the staged tree into place, so it too decided to stage; the job directory
    /// admits one receiver at a time, and the retry settles its staging on the journal (an
    /// already-renamed tree is finished in place), so both end well and the files are at the root.
    #[tokio::test]
    async fn a_retry_that_overlaps_the_first_attempts_finish_ends_with_the_files_in_place() {
        let job = [0x56; 16];
        let d = std::env::temp_dir().join(format!("ava1-recv-overlap-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        let (root, jobs) = (d.join("got"), d.join("jobs"));
        let data = b"the only file".to_vec();
        let m = Arc::new(small_manifest(&[data.len() as u64]));
        let bundle = Bundle {
            job_id: job,
            records: vec![gen::BundleRecord {
                file_id: 0,
                root: *blake3::hash(&data).as_bytes(),
                data: data.clone(),
            }],
        };
        let (f1, p2) = (Arc::new(Gate::default()), Arc::new(Gate::default()));
        struct OpenGates(Vec<Arc<Gate>>);
        impl Drop for OpenGates {
            fn drop(&mut self) {
                for g in &self.0 {
                    g.open();
                }
            }
        }
        let _open = OpenGates(vec![f1.clone(), p2.clone()]);
        // The first attempt: every file arrives, and it stops at the door of `finish`.
        let Wired {
            link: mut link1,
            router: router1,
            _keep: _keep1,
            ..
        } = wired(job, None);
        let sink1: Arc<dyn Sink> = Arc::new(HookSink {
            inner: LocalSink::new(root.clone(), false).with_log(false, PackOpts::default()),
            hooks: Hooks::default(),
            prepare: None,
            write: None,
            finish: Some(f1.clone()),
        });
        let (m1, o1) = (m.clone(), staged_opts(&jobs));
        let first = tokio::spawn(async move { run(&mut link1, m1, None, sink1, o1).await });
        router1.route_lane(1, frame_of(&bundle, 0)).await;
        f1.entered(1).await;
        // The retry, on a new session, while the first is held in its finish: the root is not
        // there yet, so its sink stages too.
        let Wired {
            link: mut link2,
            _keep: _keep2,
            ..
        } = wired(job, None);
        let sink2: Arc<dyn Sink> = Arc::new(HookSink {
            inner: LocalSink::new(root.clone(), false).with_log(false, PackOpts::default()),
            hooks: Hooks::default(),
            prepare: Some(p2.clone()),
            write: None,
            finish: None,
        });
        let (m2, o2) = (m.clone(), staged_opts(&jobs));
        let second = tokio::spawn(async move { run(&mut link2, m2, None, sink2, o2).await });
        // Give the retry the chance to get as far as it can.
        let _ = tokio::time::timeout(Duration::from_millis(500), p2.entered(1)).await;
        f1.open();
        let r1 = tokio::time::timeout(Duration::from_secs(5), first)
            .await
            .expect("the first attempt never ended")
            .unwrap();
        p2.open();
        let r2 = tokio::time::timeout(Duration::from_secs(5), second)
            .await
            .expect("the retry never ended")
            .unwrap();
        assert!(r1.is_ok(), "the first attempt: {:?}", r1.err());
        assert!(r2.is_ok(), "the retry: {:?}", r2.err());
        assert_eq!(std::fs::read(root.join("f0")).unwrap(), data);
        assert!(
            !d.join("got.ava-part").exists(),
            "a staging tree was left behind"
        );
        let _ = std::fs::remove_dir_all(&d);
    }

    /// The other side of the same rule: a staged job whose root appeared from elsewhere while
    /// its tree is still in `.ava-part` is refused at the end (`ERR_EXISTS`, as the C receiver,
    /// ctest `a_staged_tree_is_not_moved_over_a_root_that_appeared`) — also when the run that
    /// ends it is a resume whose sink, seeing the root, would have decided not to stage. Its
    /// done files are in `.ava-part`; reporting the job done in place would lose them.
    #[tokio::test]
    async fn a_resume_of_a_staged_job_whose_root_appeared_is_refused_not_finished_in_place() {
        let job = [0x57; 16];
        let d = std::env::temp_dir().join(format!("ava1-recv-appeared-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        let (root, jobs) = (d.join("got"), d.join("jobs"));
        let data = b"the only file".to_vec();
        let m = Arc::new(small_manifest(&[data.len() as u64]));
        // The first attempt: the file is written and journaled in `.ava-part`, then the session
        // ends before the finish (it is held at the door, and the run is dropped there).
        let f1 = Arc::new(Gate::default());
        let Wired {
            link: mut link1,
            router: router1,
            _keep: _keep1,
            ..
        } = wired(job, None);
        let sink1: Arc<dyn Sink> = Arc::new(HookSink {
            inner: LocalSink::new(root.clone(), false).with_log(false, PackOpts::default()),
            hooks: Hooks::default(),
            prepare: None,
            write: None,
            finish: Some(f1.clone()),
        });
        let (m1, o1) = (m.clone(), staged_opts(&jobs));
        let first = tokio::spawn(async move { run(&mut link1, m1, None, sink1, o1).await });
        let bundle = Bundle {
            job_id: job,
            records: vec![gen::BundleRecord {
                file_id: 0,
                root: *blake3::hash(&data).as_bytes(),
                data: data.clone(),
            }],
        };
        router1.route_lane(1, frame_of(&bundle, 0)).await;
        f1.entered(1).await;
        // Someone else's folder appears at the root; the held finish then refuses it.
        std::fs::create_dir_all(&root).unwrap();
        f1.open();
        let r1 = tokio::time::timeout(Duration::from_secs(5), first)
            .await
            .expect("the first attempt never ended")
            .unwrap();
        assert!(
            matches!(&r1, Err(SendError::Refused { status, .. }) if *status == gen::ERR_EXISTS),
            "{r1:?}"
        );
        assert_eq!(std::fs::read(d.join("got.ava-part/f0")).unwrap(), data);
        // Remove the Done the refusal journaled: the state of a run that ended (a crash, a
        // dropped session) after the batch and before its finish.
        let dir = journal::job_dir(&jobs, &job);
        let (_, recs) = Journal::open(&dir).unwrap();
        let open = match &recs[0] {
            Record::Open(o) => o.clone(),
            r => panic!("expected the Open record, got {r:?}"),
        };
        assert_eq!(open.staged, 1);
        let mut j = Journal::create(&dir, &open).unwrap();
        for r in recs
            .iter()
            .skip(1)
            .filter(|r| !matches!(r, Record::Done(_)))
        {
            j.append(r).unwrap();
        }
        drop(j);
        // The resume: its sink sees the root and would write in place.
        let Wired {
            link: mut link2,
            _keep: _keep2,
            ..
        } = wired(job, None);
        let sink2: Arc<dyn Sink> =
            Arc::new(LocalSink::new(root.clone(), false).with_log(false, PackOpts::default()));
        let r2 = tokio::time::timeout(
            Duration::from_secs(5),
            run(&mut link2, m.clone(), None, sink2, staged_opts(&jobs)),
        )
        .await
        .expect("the resume never ended");
        assert!(
            matches!(&r2, Err(SendError::Refused { status, .. }) if *status == gen::ERR_EXISTS),
            "a resume called the job done while its files are in .ava-part: {r2:?}"
        );
        assert_eq!(std::fs::read(d.join("got.ava-part/f0")).unwrap(), data);
        assert!(!root.join("f0").exists());
        let _ = std::fs::remove_dir_all(&d);
    }

    /// Setup of a resumed job (run by hand: `cargo test --release -p ava1 --lib
    /// resume_setup_probe -- --ignored --nocapture`): a single-file job with 512 MiB durable
    /// in its part file is resumed on a current-thread runtime, and a ticker on the same
    /// runtime records its longest gap — how long setup held the runtime thread (the §13.4
    /// re-check reads and hashes every durable group). Prints the setup time and that gap.
    #[tokio::test]
    #[ignore]
    async fn resume_setup_probe() {
        const DURABLE: u64 = 512 << 20;
        let job = [0x58; 16];
        let d = std::env::temp_dir().join(format!("ava1-recv-rprobe-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        let (root, jobs) = (d.join("big.bin"), d.join("jobs"));
        let size = 2 * DURABLE;
        let m = Arc::new(Manifest {
            entries: vec![Entry {
                kind: gen::ENTRY_FILE,
                mode: 0o644,
                size,
                mtime: 0,
                path: "big.bin".into(),
                root: None,
            }],
        });
        // The state a first run leaves: the durable half in the part file, its CVs in the
        // outboard, the range in the journal.
        let dir = journal::job_dir(&jobs, &job);
        std::fs::create_dir_all(&dir).unwrap();
        let data: Vec<u8> = (0..DURABLE as usize)
            .map(|i| ((i * 31) >> 7) as u8)
            .collect();
        std::fs::write(d.join("big.bin.ava-part"), &data).unwrap();
        let mut ob = Outboard::open(&dir.join("0.ob"), verify::groups(size)).unwrap();
        for (g, chunk) in data.chunks(GROUP as usize).enumerate() {
            ob.put(g as u64, &verify::group_cv(chunk, g as u64))
                .unwrap();
        }
        ob.sync().unwrap();
        drop(ob);
        let open = JnlOpen {
            job_id: job,
            manifest_hash: m.hash(),
            kind: gen::JOB_DOWNLOAD,
            flags: 0,
            staged: 0,
            root: root.to_string_lossy().into_owned(),
            owner: None,
        };
        journal::write_manifest(&dir, &m).unwrap();
        let mut j = Journal::create(&dir, &open).unwrap();
        j.append(&Record::Batch(JnlBatch {
            files: Vec::new(),
            ranges: vec![FileRange {
                file_id: 0,
                offset: 0,
                len: DURABLE,
            }],
            roots: Vec::new(),
            pack_len: None,
            pack_offset: None,
            pack_segment: None,
        }))
        .unwrap();
        drop(j);
        let gap = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let ticker = {
            let gap = gap.clone();
            tokio::spawn(async move {
                let mut last = Instant::now();
                loop {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                    let g = last.elapsed().as_micros() as u64;
                    gap.fetch_max(g, Ordering::Relaxed);
                    last = Instant::now();
                }
            })
        };
        let Wired {
            mut link,
            mut peer,
            _keep,
            ..
        } = wired(job, None);
        let o = staged_opts(&jobs);
        let cancel = o.cancel.clone();
        let sink: Arc<dyn Sink> =
            Arc::new(LocalSink::new(root.clone(), true).with_log(false, PackOpts::default()));
        tokio::time::sleep(Duration::from_millis(20)).await;
        gap.store(0, Ordering::Relaxed);
        let t = Instant::now();
        let task = tokio::spawn(async move { run(&mut link, m, None, sink, o).await });
        let map: gen::JobMap = until(&mut peer, gen::JobMap::TYPE).await.decode().unwrap();
        let setup = t.elapsed();
        assert_eq!(
            map.partial.len(),
            1,
            "the durable range survived the re-check"
        );
        cancel.store(true, Ordering::Relaxed);
        let _ = task.await;
        ticker.abort();
        eprintln!(
            "RESUME setup={:.0}ms longest runtime stall={:.0}ms ({} MiB re-checked)",
            setup.as_secs_f64() * 1000.0,
            gap.load(Ordering::Relaxed) as f64 / 1000.0,
            DURABLE >> 20
        );
        let _ = std::fs::remove_dir_all(&d);
    }

    /// A `LocalSink` whose commit of file 1 waits at a gate: the batch that commits it is still
    /// running while the test talks to the receiver.
    struct CommitGateSink {
        inner: LocalSink,
        gate: Arc<Gate>,
    }

    impl Sink for CommitGateSink {
        fn prepare(&self, m: &Manifest) -> io::Result<()> {
            self.inner.prepare(m)
        }
        fn write_at(&self, id: u32, off: u64, d: &[u8]) -> io::Result<()> {
            self.inner.write_at(id, off, d)
        }
        fn write_whole(&self, id: u32, d: &[u8]) -> io::Result<()> {
            self.inner.write_whole(id, d)
        }
        fn sync(&self, ids: &[u32]) -> io::Result<()> {
            self.inner.sync(ids)
        }
        fn read_at(&self, id: u32, off: u64, b: &mut [u8]) -> io::Result<usize> {
            self.inner.read_at(id, off, b)
        }
        fn commit(&self, id: u32) -> io::Result<()> {
            if id == 1 {
                self.gate.pass();
            }
            self.inner.commit(id)
        }
        fn sync_committed(&self, ids: &[u32]) -> io::Result<()> {
            self.inner.sync_committed(ids)
        }
        fn finish(&self) -> io::Result<()> {
            self.inner.finish()
        }
        fn resume_key(&self) -> Option<(String, bool)> {
            self.inner.resume_key()
        }
        fn resume_staged(&self, j: bool, a: bool) {
            self.inner.resume_staged(j, a)
        }
    }

    fn root_of(d: &[u8]) -> [u8; 32] {
        let cvs: Vec<[u8; 32]> = d
            .chunks(GROUP as usize)
            .enumerate()
            .map(|(i, g)| verify::group_cv(g, i as u64))
            .collect();
        verify::root_from_cvs(&cvs)
    }

    /// A file whose root never matches is asked for again twice; the third time ends the job, also when it comes
    /// in a later attempt that shares the first one's `Progress`. The next try after that starts the count anew.
    #[tokio::test]
    async fn a_file_that_never_matches_ends_the_job_over_its_attempts() {
        let tag = "never-matches";
        let size = 2 * GROUP;
        let data = vec![1u8; size as usize];
        let progress: Arc<Progress> = Arc::default();
        let root = opts(tag, 1, None).jobs_dir.with_extension("dest");
        let mut seq = 0;
        for (attempt, asks, ends) in [(0u8, 2, false), (1, 0, true), (2, 2, true)] {
            let job = [0x60 + attempt; 16];
            let Wired {
                mut link,
                router,
                mut peer,
                _keep,
            } = wired(job, None);
            let mut o = opts(tag, 64 << 20, None);
            o.progress = progress.clone();
            let _ = std::fs::remove_dir_all(&root);
            let m = Arc::new(small_manifest(&[size]));
            let sink: Arc<dyn Sink> = Arc::new(LocalSink::new(root.clone(), false));
            let task = tokio::spawn(async move { run(&mut link, m, None, sink, o).await });
            for n in 0..asks + u8::from(ends) {
                let c = Chunk {
                    job_id: job,
                    file_id: 0,
                    offset: 0,
                    data: data.clone(),
                    cvs: None,
                };
                router.route_lane(1, frame_of(&c, seq)).await;
                seq += 1;
                let r = FileRoot {
                    job_id: job,
                    file_id: 0,
                    root: [n; 32],
                };
                router.route_control(frame_of(&r, 0)).await;
                if n < asks {
                    let f = until(&mut peer, gen::FileRetry::TYPE).await;
                    let f = f.decode::<gen::FileRetry>().unwrap();
                    assert_eq!((f.file_id, f.offset, f.len), (0, None, None));
                }
            }
            if !ends {
                task.abort(); // the session drops
                let _ = task.await;
                continue;
            }
            let done = until(&mut peer, JobDone::TYPE).await;
            assert_eq!(done.decode::<JobDone>().unwrap().status, gen::ERR_VERIFY);
            let e = task.await.unwrap().unwrap_err();
            let ok = matches!(&e, SendError::Refused { status, .. } if *status == gen::ERR_VERIFY);
            assert!(ok, "{e:?}");
        }
        assert_eq!(progress.files_restarted.load(Ordering::Relaxed), 6);
        let _ = std::fs::remove_dir_all(root.with_extension(""));
        let _ = std::fs::remove_dir_all(&root);
    }

    /// Once a range was asked for again the root at hand may be from before it: a mismatch waits for the next
    /// one, and starts the file over when none comes.
    #[tokio::test]
    async fn a_root_from_before_a_damaged_block_waits_for_the_next() {
        crate::damage::test::ROOT_WAIT_MS.store(1200, Ordering::SeqCst);
        let job = [0x62; 16];
        let Wired {
            mut link,
            router,
            mut peer,
            _keep,
        } = wired(job, None);
        let o = opts("old-root", 64 << 20, None);
        let jobs_dir = o.jobs_dir.clone();
        let root = jobs_dir.with_extension("dest");
        let _ = std::fs::remove_dir_all(&root);
        let size = 3 * GROUP;
        let m = Arc::new(small_manifest(&[size]));
        let sink: Arc<dyn Sink> = Arc::new(LocalSink::new(root.clone(), false));
        let task = tokio::spawn(async move { run(&mut link, m, None, sink, o).await });
        let data: Vec<u8> = (0..size).map(|i| (i / 999) as u8).collect();
        let chunk = |off: u64, len: u64, damaged: Option<u64>| {
            let mut d = data[off as usize..(off + len) as usize].to_vec();
            let cvs = verify::group_hashes(size, off, &d).concat();
            if let Some(at) = damaged {
                d[(at - off) as usize] ^= 1;
            }
            let c = Chunk {
                job_id: job,
                file_id: 0,
                offset: off,
                data: d,
                cvs: Some(cvs),
            };
            frame_of(&c, (off / GROUP) as u32)
        };
        let file_root = |root| {
            frame_of(
                &FileRoot {
                    job_id: job,
                    file_id: 0,
                    root,
                },
                0,
            )
        };
        for newer in [false, true] {
            router.route_lane(1, chunk(0, size, Some(GROUP + 5))).await;
            let f = until(&mut peer, gen::FileRetry::TYPE).await;
            let f = f.decode::<gen::FileRetry>().unwrap();
            assert_eq!((f.offset, f.len), (Some(GROUP), Some(GROUP)));
            router.route_control(file_root([7; 32])).await;
            router.route_lane(1, chunk(GROUP, GROUP, None)).await;
            if newer {
                tokio::time::sleep(Duration::from_millis(400)).await;
                router.route_control(file_root(root_of(&data))).await;
            } else {
                let t = Instant::now();
                let f = until(&mut peer, gen::FileRetry::TYPE).await;
                let f = f.decode::<gen::FileRetry>().unwrap();
                assert_eq!((f.offset, f.len), (None, None));
                assert!(t.elapsed() > Duration::from_millis(900), "it did not wait");
            }
        }
        let r = tokio::time::timeout(Duration::from_secs(5), task).await;
        r.expect("the job never finished").unwrap().unwrap();
        assert_eq!(std::fs::read(root.join("f0")).unwrap(), data);
        let _ = std::fs::remove_dir_all(&jobs_dir);
        let _ = std::fs::remove_dir_all(&root);
    }

    /// A root of an earlier session that does not match never starts the file over: this session's does or does not.
    #[tokio::test]
    async fn a_saved_root_that_does_not_match_waits_for_this_sessions() {
        let tag = "saved-root";
        let job = [0x63; 16];
        let root = opts(tag, 1, None).jobs_dir.with_extension("dest");
        let size = 3 * GROUP;
        let data: Vec<u8> = (0..size).map(|i| (i / 777) as u8).collect();
        let chunk = |off: u64, len: u64, flip: bool| {
            let mut d = data[off as usize..(off + len) as usize].to_vec();
            let cvs = verify::group_hashes(size, off, &d).concat();
            d[70] ^= u8::from(flip);
            Chunk {
                job_id: job,
                file_id: 0,
                offset: off,
                data: d,
                cvs: Some(cvs),
            }
        };
        let file_root = |root| FileRoot {
            job_id: job,
            file_id: 0,
            root,
        };
        let jobs_dir = opts(tag, 64 << 20, None).jobs_dir;
        for second in [false, true] {
            let Wired {
                mut link,
                router,
                mut peer,
                _keep,
            } = wired(job, None);
            let mut o = opts("saved-root-unused", 64 << 20, None); // `opts` empties the folder it names
            o.jobs_dir = jobs_dir.clone();
            let m = Arc::new(small_manifest(&[size]));
            let sink: Arc<dyn Sink> = Arc::new(LocalSink::new(root.clone(), false));
            let task = tokio::spawn(async move { run(&mut link, m, None, sink, o).await });
            if !second {
                router
                    .route_lane(1, frame_of(&chunk(0, GROUP, true), 1))
                    .await;
                until(&mut peer, gen::FileRetry::TYPE).await;
                router
                    .route_lane(1, frame_of(&chunk(GROUP, 2 * GROUP, false), 2))
                    .await;
                router.route_control(frame_of(&file_root([9; 32]), 0)).await;
                until(&mut peer, gen::Durable::TYPE).await;
                tokio::time::sleep(Duration::from_millis(600)).await; // the root is in the journal
                task.abort();
                let _ = task.await;
                continue;
            }
            router
                .route_lane(1, frame_of(&chunk(0, GROUP, false), 1))
                .await;
            tokio::time::sleep(Duration::from_millis(900)).await; // all durable, the saved root refused
            let r = file_root(root_of(&data));
            router.route_control(frame_of(&r, 0)).await;
            let done = async {
                loop {
                    let f = peer.recv().await.unwrap();
                    assert_ne!(f.ty, gen::FileRetry::TYPE, "the file started over");
                    if f.ty == JobDone::TYPE {
                        break;
                    }
                }
            };
            let done = tokio::time::timeout(Duration::from_secs(10), done);
            done.await.expect("the job never finished");
            task.await.unwrap().unwrap();
        }
        assert_eq!(std::fs::read(root.join("f0")).unwrap(), data);
        let _ = std::fs::remove_dir_all(&jobs_dir);
        let _ = std::fs::remove_dir_all(&root);
    }

    /// Two two-group files in one batch: file 0's root mismatches (Reset + FileRetry) while file
    /// 1's commit is held at the gate. The sender resends file 0 either while that batch still
    /// runs (`during`) or after it ended; both must finish the job.
    async fn resend_after_a_reset(tag: &str, job: [u8; 16], during: bool) {
        let Wired {
            mut link,
            router,
            mut peer,
            _keep,
        } = wired(job, None);
        let o = opts(tag, 64 << 20, Some(Duration::from_secs(1)));
        let jobs_dir = o.jobs_dir.clone();
        let root = jobs_dir.with_extension("dest");
        let _ = std::fs::remove_dir_all(&root);
        let size = 2 * GROUP;
        let m = Arc::new(small_manifest(&[size, size]));
        let gate = Arc::new(Gate::default());
        let sink: Arc<dyn Sink> = Arc::new(CommitGateSink {
            inner: LocalSink::new(root.clone(), false).with_log(false, PackOpts::default()),
            gate: gate.clone(),
        });
        let task = tokio::spawn(async move { run(&mut link, m, None, sink, o).await });
        let d0 = vec![1u8; size as usize];
        let d1 = vec![2u8; size as usize];
        let chunk = |id: u32, d: &Vec<u8>| Chunk {
            job_id: job,
            file_id: id,
            offset: 0,
            data: d.clone(),
            cvs: None,
        };
        let file_root = |id: u32, root: [u8; 32]| FileRoot {
            job_id: job,
            file_id: id,
            root,
        };
        router.route_lane(1, frame_of(&chunk(1, &d1), 0)).await;
        router
            .route_control(frame_of(&file_root(1, root_of(&d1)), 0))
            .await;
        router.route_lane(1, frame_of(&chunk(0, &d0), 1)).await;
        router
            .route_control(frame_of(&file_root(0, [9; 32]), 0))
            .await;
        let fr = until(&mut peer, gen::FileRetry::TYPE).await;
        assert_eq!(fr.decode::<gen::FileRetry>().unwrap().file_id, 0);
        gate.entered(1).await;
        if !during {
            gate.open();
            tokio::time::sleep(Duration::from_millis(300)).await; // the fold has run
        }
        // The sender answers the FileRetry at once: the whole file again, with its root.
        router.route_lane(1, frame_of(&chunk(0, &d0), 2)).await;
        router
            .route_control(frame_of(&file_root(0, root_of(&d0)), 0))
            .await;
        if during {
            tokio::time::sleep(Duration::from_millis(300)).await;
            gate.open();
        }
        let r = tokio::time::timeout(Duration::from_secs(5), task).await;
        let f0 = std::fs::read(root.join("f0"));
        let _ = std::fs::remove_dir_all(&jobs_dir);
        let _ = std::fs::remove_dir_all(&root);
        let rep = r
            .expect("the resend was lost: the job never finished")
            .unwrap()
            .unwrap();
        assert_eq!(rep.files, 2);
        assert_eq!(f0.unwrap(), d0, "file 0 holds the resent bytes");
    }

    /// The batch that reset a file used to send the FileRetry itself and then, at its fold,
    /// drop the file's state — including the resend the sender had made in between, already
    /// acknowledged, so it never came again and the job hung.
    /// A sender that hears nothing about its job takes the receiver for lost (SPEC.md §16.9): one that
    /// waits for data says so every few seconds.
    #[tokio::test]
    async fn a_waiting_receiver_says_it_is_there() {
        let job = [0x5c; 16];
        let Wired {
            mut link,
            mut peer,
            _keep,
            ..
        } = wired(job, None);
        let o = opts("status", 64 << 20, None);
        let jobs_dir = o.jobs_dir.clone();
        let m = Arc::new(small_manifest(&[5]));
        let task =
            tokio::spawn(async move { run(&mut link, m, None, Arc::new(NoopSink), o).await });
        let told = tokio::time::timeout(4 * STATUS_EVERY, async {
            for _ in 0..2 {
                while peer.recv().await.unwrap().ty != gen::Status::TYPE {}
            }
        });
        assert!(told.await.is_ok(), "no Status while it waits");
        task.abort();
        let _ = std::fs::remove_dir_all(&jobs_dir);
    }

    /// A sender requeues the frames of a dead lane, though they may have arrived: a chunk of a file
    /// whose batch has just renamed it into place must not make a new part file beside it.
    #[tokio::test]
    async fn a_duplicate_chunk_during_the_commit_leaves_no_part_file() {
        let job = [0x5b; 16];
        let Wired {
            mut link,
            router,
            mut peer,
            _keep,
        } = wired(job, None);
        let o = opts("dupchunk", 64 << 20, None);
        let jobs_dir = o.jobs_dir.clone();
        let root = jobs_dir.with_extension("dest");
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap(); // a merge: each file through its own part file
        let size = 2 * GROUP;
        let m = Arc::new(small_manifest(&[size, size]));
        let gate = Arc::new(Gate::default());
        let sink: Arc<dyn Sink> = Arc::new(CommitGateSink {
            inner: LocalSink::new(root.clone(), false).with_log(false, PackOpts::default()),
            gate: gate.clone(),
        });
        let task = tokio::spawn(async move { run(&mut link, m, None, sink, o).await });
        let data = [vec![1u8; size as usize], vec![2u8; size as usize]];
        let chunk = |id: usize| Chunk {
            job_id: job,
            file_id: id as u32,
            offset: 0,
            data: data[id].clone(),
            cvs: None,
        };
        for (id, d) in data.iter().enumerate() {
            router
                .route_control(frame_of(
                    &FileRoot {
                        job_id: job,
                        file_id: id as u32,
                        root: root_of(d),
                    },
                    0,
                ))
                .await;
            router.route_lane(1, frame_of(&chunk(id), id as u32)).await;
        }
        // File 1's commit is held, so the batch runs on; file 0 is in place already.
        gate.entered(1).await;
        let t = Instant::now();
        while !root.join("f0").exists() && t.elapsed() < Duration::from_secs(5) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        router.route_lane(1, frame_of(&chunk(0), 2)).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        gate.open();
        until(&mut peer, JobDone::TYPE).await;
        task.await.unwrap().unwrap();
        let mut names: Vec<_> = std::fs::read_dir(&root)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        let _ = std::fs::remove_dir_all(&jobs_dir);
        let _ = std::fs::remove_dir_all(&root);
        assert_eq!(names, ["f0", "f1"]);
    }

    #[tokio::test]
    async fn a_resend_during_the_batch_that_reset_the_file_is_kept() {
        resend_after_a_reset("reset-during", [0x77; 16], true).await;
    }

    #[tokio::test]
    async fn a_resend_after_the_batch_that_reset_the_file_is_kept() {
        resend_after_a_reset("reset-after", [0x78; 16], false).await;
    }

    /// An ordered job's cursor has passed a file by the time its root mismatches: the resend is
    /// behind the cursor and used to be dropped as stale, a hang every time.
    #[tokio::test]
    async fn an_ordered_job_takes_the_resend_of_a_file_reset_behind_its_cursor() {
        let job = [0x79; 16];
        let Wired {
            mut link,
            router,
            mut peer,
            _keep,
        } = wired(job, None);
        let mut o = opts("reset-ordered", 64 << 20, Some(Duration::from_secs(1)));
        o.ordered = true;
        let jobs_dir = o.jobs_dir.clone();
        let root = jobs_dir.with_extension("dest");
        let _ = std::fs::remove_dir_all(&root);
        // File 0 is reset behind the cursor; file 1 is still to come after it.
        let size = 2 * GROUP;
        let m = Arc::new(small_manifest(&[size, size]));
        let sink: Arc<dyn Sink> =
            Arc::new(LocalSink::new(root.clone(), false).with_log(false, PackOpts::default()));
        let task = tokio::spawn(async move { run(&mut link, m, None, sink, o).await });
        let d0 = vec![1u8; size as usize];
        let d1 = vec![2u8; size as usize];
        let g = GROUP as usize;
        let chunk = |id: u32, off: usize, d: &[u8]| Chunk {
            job_id: job,
            file_id: id,
            offset: off as u64,
            data: d.to_vec(),
            cvs: None,
        };
        let file_root = |id: u32, root: [u8; 32]| FileRoot {
            job_id: job,
            file_id: id,
            root,
        };
        router.route_lane(1, frame_of(&chunk(0, 0, &d0), 0)).await;
        router
            .route_control(frame_of(&file_root(0, [9; 32]), 0))
            .await;
        let fr = until(&mut peer, gen::FileRetry::TYPE).await;
        assert_eq!(fr.decode::<gen::FileRetry>().unwrap().file_id, 0);
        tokio::time::sleep(Duration::from_millis(300)).await; // the fold has run
                                                              // The resend in two chunks, the second first; then file 1, which the cursor wants.
        router
            .route_lane(1, frame_of(&chunk(0, g, &d0[g..]), 1))
            .await;
        router
            .route_lane(1, frame_of(&chunk(0, 0, &d0[..g]), 2))
            .await;
        router
            .route_control(frame_of(&file_root(0, root_of(&d0)), 0))
            .await;
        router.route_lane(1, frame_of(&chunk(1, 0, &d1), 3)).await;
        router
            .route_control(frame_of(&file_root(1, root_of(&d1)), 0))
            .await;
        let r = tokio::time::timeout(Duration::from_secs(5), task).await;
        let f0 = std::fs::read(root.join("f0"));
        let _ = std::fs::remove_dir_all(&jobs_dir);
        let _ = std::fs::remove_dir_all(&root);
        let rep = r
            .expect("the ordered resend was dropped: the job never finished")
            .unwrap()
            .unwrap();
        assert_eq!(rep.files, 2);
        assert_eq!(f0.unwrap(), d0, "file 0 holds the resent bytes");
    }

    /// A destination folder that already exists (a merge) beside a folder outside it, for the
    /// symlink tests. Returns (scratch dir, destination, outside).
    #[cfg(unix)]
    fn merge_dirs(tag: &str) -> (PathBuf, PathBuf, PathBuf) {
        let d = std::env::temp_dir().join(format!("ava1-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        let (root, outside) = (d.join("dest"), d.join("outside"));
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(outside.join("victim"), b"precious").unwrap();
        (d, root, outside)
    }

    fn entry(kind: u8, size: u64, path: &str) -> Entry {
        Entry {
            kind,
            mode: 0o644,
            size,
            mtime: 0,
            path: path.into(),
            root: None,
        }
    }

    /// SPEC.md §15.5: a merge refuses a manifest folder that is a symlink (or not a folder), and
    /// a file's parent folder that is one even when the manifest does not list it.
    #[cfg(unix)]
    #[test]
    fn a_merge_refuses_a_folder_that_is_a_symlink_listed_or_not() {
        use std::os::unix::fs::symlink;
        let (d, root, outside) = merge_dirs("merge-dirlink");
        symlink(&outside, root.join("sub")).unwrap();
        std::fs::write(root.join("plain"), b"x").unwrap();
        let sink = || LocalSink::new(root.clone(), false).with_log(false, PackOpts::default());
        let listed = Manifest {
            entries: vec![
                entry(gen::ENTRY_DIR, 0, "sub"),
                entry(gen::ENTRY_DIR, 0, "sub/deeper"),
            ],
        };
        let unlisted = Manifest {
            entries: vec![entry(gen::ENTRY_FILE, 4, "sub/new")],
        };
        let not_a_folder = Manifest {
            entries: vec![entry(gen::ENTRY_FILE, 4, "plain/new")],
        };
        let r1 = sink().prepare(&listed);
        let r2 = sink().prepare(&unlisted);
        let r3 = sink().prepare(&not_a_folder);
        let created = outside.join("deeper").exists();
        let _ = std::fs::remove_dir_all(&d);
        for r in [r1, r2, r3] {
            assert!(r.as_ref().is_err_and(is_path_refused), "{r:?}");
        }
        assert!(!created, "nothing was made through the link");
    }

    /// A symlink planted after the prepare (or under a folder the manifest never named) is
    /// still not written through: the parents are checked again when a file is made, and the
    /// file itself is opened O_NOFOLLOW (SPEC.md §15.2), its part file too. An existing regular
    /// file is overwritten, as intended for a merge.
    #[cfg(unix)]
    #[test]
    fn a_merge_never_writes_through_a_symlink() {
        use std::os::unix::fs::symlink;
        let (d, root, outside) = merge_dirs("merge-filelink");
        std::fs::write(root.join("existing"), b"user data").unwrap();
        let m = Manifest {
            entries: vec![
                entry(gen::ENTRY_FILE, 4, "a"),
                entry(gen::ENTRY_FILE, 4, "late/new"),
                entry(gen::ENTRY_FILE, 4, "existing"),
                entry(gen::ENTRY_FILE, 2 * GROUP, "big"),
            ],
        };
        let sink = LocalSink::new(root.clone(), false).with_log(false, PackOpts::default());
        sink.prepare(&m).unwrap();
        symlink(outside.join("victim"), root.join("a")).unwrap();
        symlink(&outside, root.join("late")).unwrap();
        symlink(outside.join("victim"), root.join("big.ava-part")).unwrap();
        let file = sink.write_whole(0, b"EVIL");
        let parent = sink.write_whole(1, b"EVIL");
        let part = sink.write_at(3, 0, &[7; GROUP as usize]);
        sink.write_whole(2, b"mine").unwrap();
        let victim = std::fs::read(outside.join("victim")).unwrap();
        let planted = outside.join("new").exists();
        let existing = std::fs::read(root.join("existing")).unwrap();
        let _ = std::fs::remove_dir_all(&d);
        for r in [file, parent, part] {
            assert!(r.as_ref().is_err_and(is_path_refused), "{r:?}");
        }
        assert_eq!(
            victim, b"precious",
            "a file outside the root was overwritten"
        );
        assert!(!planted, "a file was made outside the root");
        assert_eq!(
            existing, b"mine",
            "a regular file in a merge is overwritten"
        );
    }

    /// The sender hears about a refused path as `ERR_PATH`, as for a bad manifest path.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_refused_path_ends_the_job_with_err_path() {
        use std::os::unix::fs::symlink;
        let job = [0x7a; 16];
        let (d, root, outside) = merge_dirs("merge-errpath");
        symlink(&outside, root.join("sub")).unwrap();
        let Wired {
            mut link,
            mut peer,
            _keep,
            ..
        } = wired(job, None);
        let o = opts("merge-errpath", 64 << 20, Some(Duration::from_secs(1)));
        let jobs_dir = o.jobs_dir.clone();
        let m = Arc::new(Manifest {
            entries: vec![entry(gen::ENTRY_FILE, 4, "sub/new")],
        });
        let sink: Arc<dyn Sink> =
            Arc::new(LocalSink::new(root.clone(), false).with_log(false, PackOpts::default()));
        let task = tokio::spawn(async move { run(&mut link, m, None, sink, o).await });
        let done: JobDone = until(&mut peer, JobDone::TYPE).await.decode().unwrap();
        let r = task.await.unwrap();
        let _ = std::fs::remove_dir_all(&jobs_dir);
        let _ = std::fs::remove_dir_all(&d);
        assert_eq!(done.status, gen::ERR_PATH);
        assert!(
            matches!(&r, Err(SendError::Refused { status, .. }) if *status == gen::ERR_PATH),
            "{r:?}"
        );
    }

    /// Only plain names below the destination: `check_path` already refuses these everywhere;
    /// this is the receiver's own guard on what it joins onto its base.
    #[test]
    fn only_plain_relative_paths_are_joined_onto_the_destination() {
        for ok in ["a", "a/b", "a b/c.txt", "..a/b"] {
            assert!(plain_relative(ok), "{ok}");
        }
        for bad in ["", "/abs", "a/../b", "..", "./a"] {
            assert!(!plain_relative(bad), "{bad}");
        }
        // On Windows '\\' is a separator, `C:` a drive and `name:stream` an alternate data
        // stream, and a trailing dot or space is dropped from a name; on unix they are plain
        // characters of a name, as the sender allows them.
        for win in [
            "a\\..\\..\\x",
            "C:x",
            "C:\\x",
            "file:stream",
            "\\\\server\\share",
            "a/b..",
            "a /b",
        ] {
            assert_eq!(plain_relative(win), cfg!(not(windows)), "{win}");
        }
    }

    /// One attempt of a job on `sink`: the receiver runs on a session of its own.
    #[allow(clippy::type_complexity)]
    fn attempt(
        job: [u8; 16],
        m: &Manifest,
        sink: &Arc<dyn Sink>,
        jobs: &Path,
    ) -> (
        tokio::task::JoinHandle<Result<RecvReport, SendError>>,
        Arc<Router>,
        FrameReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>,
        impl Sized,
    ) {
        let Wired {
            mut link,
            router,
            peer,
            _keep,
        } = wired(job, None);
        let (m, s, o) = (Arc::new(m.clone()), sink.clone(), staged_opts(jobs));
        let task = tokio::spawn(async move { run(&mut link, m, None, s, o).await });
        (task, router, peer, _keep)
    }

    async fn send_group(router: &Router, job: [u8; 16], id: u32, data: &[u8], g: u64) {
        let at = (g * GROUP) as usize;
        let c = Chunk {
            job_id: job,
            file_id: id,
            offset: at as u64,
            data: data[at..data.len().min(at + GROUP as usize)].to_vec(),
            cvs: None,
        };
        router
            .route_lane(1, frame_of(&c, id * 100 + g as u32))
            .await;
    }

    /// Every group of the file, and its root.
    async fn send_file(router: &Router, job: [u8; 16], id: u32, data: &[u8]) {
        for g in 0..(data.len() as u64).div_ceil(GROUP) {
            send_group(router, job, id, data, g).await;
        }
        let r = FileRoot {
            job_id: job,
            file_id: id,
            root: root_of(data),
        };
        router.route_control(frame_of(&r, 0)).await;
    }

    async fn ended(
        t: tokio::task::JoinHandle<Result<RecvReport, SendError>>,
    ) -> Result<RecvReport, SendError> {
        tokio::time::timeout(Duration::from_secs(30), t)
            .await
            .expect("the attempt never ended")
            .unwrap()
    }

    fn named(files: &[(&str, &[u8])]) -> Manifest {
        Manifest {
            entries: files
                .iter()
                .map(|(p, d)| entry(gen::ENTRY_FILE, d.len() as u64, p))
                .collect(),
        }
    }

    fn fresh_dir(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("ava1-recv-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    /// One sink for every attempt of a job, and the source's list has changed in between, so the job
    /// starts over: nothing the sink still had open may take the new attempt's bytes. In a new folder
    /// the old handle's file is deleted (the file would be missing from a finished job); in a merge the
    /// ids have moved, and it is another file's.
    #[tokio::test]
    async fn a_job_that_starts_over_on_the_same_sink_writes_none_of_the_old_files() {
        for merge in [false, true] {
            let job = [0x71 + u8::from(merge); 16];
            let d = fresh_dir(&format!("same-sink-{merge}"));
            let (root, jobs) = (d.join("got"), d.join("jobs"));
            if merge {
                std::fs::create_dir_all(&root).unwrap();
            }
            let (a, b) = (
                vec![0xa1u8; 2 * GROUP as usize],
                vec![0xb2u8; 3 * GROUP as usize],
            );
            let sink: Arc<dyn Sink> = Arc::new(LocalSink::new(root.clone(), false));
            let (t, router, mut peer, _keep) =
                attempt(job, &named(&[("b", &b), ("c", &a)]), &sink, &jobs);
            send_group(&router, job, 0, &b, 0).await;
            send_group(&router, job, 1, &a, 0).await;
            until(&mut peer, Durable::TYPE).await;
            t.abort(); // the session drops
            let _ = t.await;
            // "a" is new: every id has moved by one.
            let (t, router, _peer, _keep) = attempt(
                job,
                &named(&[("a", &a), ("b", &b), ("c", &a)]),
                &sink,
                &jobs,
            );
            for (id, data) in [(0, &a), (1, &b), (2, &a)] {
                send_file(&router, job, id, data).await;
            }
            let r = ended(t).await;
            assert!(r.is_ok(), "merge {merge}: {:?}", r.err());
            for (name, data) in [("a", &a), ("b", &b), ("c", &a)] {
                let got = std::fs::read(root.join(name));
                assert!(
                    got.as_ref().is_ok_and(|g| g == data),
                    "merge {merge}: {name} is not what was sent ({:?} bytes)",
                    got.map(|g| g.len())
                );
            }
            let _ = std::fs::remove_dir_all(&d);
        }
    }

    /// The same without a new list: the unfinished folder was deleted between two attempts.
    #[tokio::test]
    async fn an_unfinished_folder_deleted_between_two_attempts_is_written_again() {
        let job = [0x73; 16];
        let d = fresh_dir("part-deleted");
        let (root, jobs) = (d.join("got"), d.join("jobs"));
        let b = vec![0xb2u8; 3 * GROUP as usize];
        let m = named(&[("b", &b)]);
        let sink: Arc<dyn Sink> = Arc::new(LocalSink::new(root.clone(), false));
        let (t, router, mut peer, _keep) = attempt(job, &m, &sink, &jobs);
        send_group(&router, job, 0, &b, 0).await;
        until(&mut peer, Durable::TYPE).await;
        t.abort();
        let _ = t.await;
        std::fs::remove_dir_all(d.join("got.ava-part")).unwrap();
        let (t, router, _peer, _keep) = attempt(job, &m, &sink, &jobs);
        send_file(&router, job, 0, &b).await;
        let r = ended(t).await;
        assert!(r.is_ok(), "{:?}", r.err());
        assert!(
            std::fs::read(root.join("b")).is_ok_and(|g| g == b),
            "the job is done and its file is not there"
        );
        let _ = std::fs::remove_dir_all(&d);
    }

    /// A file that goes missing from the unfinished folder while the job runs: the job must not end
    /// well without it, and the next attempt asks for it again.
    #[tokio::test]
    async fn a_new_folder_with_a_file_missing_or_cut_short_is_not_called_done() {
        for cut in [false, true] {
            let job = [0x74 + u8::from(cut); 16];
            let d = fresh_dir(&format!("incomplete-{cut}"));
            let (root, jobs) = (d.join("got"), d.join("jobs"));
            let b = vec![0xb2u8; 3 * GROUP as usize];
            let m = named(&[("a", &b), ("b", &b)]);
            let gate = Arc::new(Gate::default());
            let sink: Arc<dyn Sink> = Arc::new(HookSink {
                inner: LocalSink::new(root.clone(), false),
                hooks: Hooks {
                    look: Some(gate.clone()),
                    relay: false,
                },
                prepare: None,
                write: None,
                finish: None,
            });
            let (t, router, _peer, _keep) = attempt(job, &m, &sink, &jobs);
            send_file(&router, job, 0, &b).await;
            send_file(&router, job, 1, &b).await;
            gate.entered(1).await;
            let part = d.join("got.ava-part/b");
            if cut {
                std::fs::write(&part, b"short").unwrap();
            } else {
                std::fs::remove_file(&part).unwrap();
            }
            gate.open();
            let r = ended(t).await;
            assert!(
                matches!(&r, Err(SendError::Refused { status, .. }) if *status == gen::ERR_IO),
                "cut {cut}: {r:?}"
            );
            assert!(
                !root.exists(),
                "cut {cut}: an incomplete folder was put in place"
            );
            let sink: Arc<dyn Sink> = Arc::new(LocalSink::new(root.clone(), false));
            let (t, router, _peer, _keep) = attempt(job, &m, &sink, &jobs);
            send_file(&router, job, 1, &b).await;
            let r = ended(t).await;
            assert!(r.is_ok(), "cut {cut}: {:?}", r.err());
            for name in ["a", "b"] {
                assert_eq!(
                    std::fs::read(root.join(name)).unwrap(),
                    b,
                    "cut {cut}: {name}"
                );
            }
            let _ = std::fs::remove_dir_all(&d);
        }
    }

    /// A caller that has some of the files elsewhere (a backup beside its earlier version) says so with a
    /// hint: they never come, and the job ends well without them.
    #[tokio::test]
    async fn a_new_folder_ends_well_without_the_files_its_caller_has_elsewhere() {
        let job = [0x78; 16];
        let d = fresh_dir("elsewhere");
        let (root, jobs) = (d.join("got"), d.join("jobs"));
        let b = vec![0xb2u8; 2 * GROUP as usize];
        let m = Arc::new(named(&[("kept", &b), ("new", &b)]));
        let sink: Arc<dyn Sink> = Arc::new(HookSink {
            inner: LocalSink::new(root.clone(), false).with_log(false, PackOpts::default()),
            hooks: Hooks {
                look: None,
                relay: true,
            },
            prepare: None,
            write: None,
            finish: None,
        });
        let hint = Need {
            done: BTreeSet::from([0]),
            ..Need::default()
        };
        let Wired {
            mut link,
            router,
            _keep,
            ..
        } = wired(job, None);
        let o = staged_opts(&jobs);
        let t = tokio::spawn(async move { run(&mut link, m, Some(hint), sink, o).await });
        send_file(&router, job, 1, &b).await;
        let r = ended(t).await;
        assert!(r.is_ok(), "{:?}", r.err());
        assert_eq!(std::fs::read(root.join("new")).unwrap(), b);
        assert!(!root.join("kept").exists());
        let _ = std::fs::remove_dir_all(&d);
    }

    /// The next attempt waits for a write the dropped one left running: it would land among its files.
    #[tokio::test]
    async fn the_next_attempt_waits_for_a_write_of_the_dropped_one() {
        let job = [0x76; 16];
        let d = fresh_dir("late-write");
        let (root, jobs) = (d.join("got"), d.join("jobs"));
        let (old, new) = (
            vec![0x0eu8; 2 * GROUP as usize],
            vec![0x1fu8; 3 * GROUP as usize],
        );
        let gate = Arc::new(Gate::default());
        let sink: Arc<dyn Sink> = Arc::new(HookSink {
            inner: LocalSink::new(root.clone(), false),
            hooks: Hooks::default(),
            prepare: None,
            write: Some(gate.clone()),
            finish: None,
        });
        let (t, router, _peer, _keep) = attempt(job, &named(&[("old", &old)]), &sink, &jobs);
        send_group(&router, job, 0, &old, 0).await;
        gate.entered(1).await;
        t.abort();
        let _ = t.await;
        let (t, router, mut peer, _keep) = attempt(job, &named(&[("new", &new)]), &sink, &jobs);
        // Its map would be the first sign of it (the link sends a ping of its own).
        let early = tokio::time::timeout(Duration::from_millis(500), async {
            while peer.recv().await.unwrap().ty != gen::JobMap::TYPE {}
        })
        .await
        .is_ok();
        gate.open();
        assert!(
            !early,
            "an attempt began while a write of the one before still ran"
        );
        send_file(&router, job, 0, &new).await;
        let r = ended(t).await;
        assert!(r.is_ok(), "{:?}", r.err());
        assert!(std::fs::read(root.join("new")).unwrap() == new);
        let _ = std::fs::remove_dir_all(&d);
    }

    /// A finished job whose list has changed since, on the sink that finished it: the folder is in its
    /// place, so the changes are made there. Staged again, they would end as a second folder that
    /// cannot replace the first.
    #[tokio::test]
    async fn a_finished_job_with_a_new_list_is_updated_in_place_on_the_same_sink() {
        let job = [0x77; 16];
        let d = fresh_dir("finished-new-list");
        let (root, jobs) = (d.join("got"), d.join("jobs"));
        let b = vec![0xb2u8; 2 * GROUP as usize];
        let sink: Arc<dyn Sink> = Arc::new(LocalSink::new(root.clone(), false));
        let (t, router, _peer, _keep) = attempt(job, &named(&[("b", &b)]), &sink, &jobs);
        send_file(&router, job, 0, &b).await;
        ended(t).await.unwrap();
        let (t, router, _peer, _keep) = attempt(job, &named(&[("a", &b), ("b", &b)]), &sink, &jobs);
        send_file(&router, job, 0, &b).await;
        send_file(&router, job, 1, &b).await;
        let r = ended(t).await;
        assert!(r.is_ok(), "{:?}", r.err());
        for name in ["a", "b"] {
            assert_eq!(std::fs::read(root.join(name)).unwrap(), b, "{name}");
        }
        assert!(!d.join("got.ava-part").exists());
        let _ = std::fs::remove_dir_all(&d);
    }

    pub(super) mod audit_1036;
}
