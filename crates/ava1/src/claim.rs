//! Two jobs that write the same file names, one after the other, into one place (SPEC.md §11.6). Each trusts its own
//! journal: one that stopped on the way and goes on later would take what the other has written since for its own. So
//! the one that starts makes the other forget the files both name, before it writes its first byte.
use std::collections::HashSet;
use std::io;
use std::path::{Path, PathBuf};

use crate::gen;
use crate::journal::{self, Journal, Record, State};
use crate::manifest::Manifest;

/// Where a job writes: the folder its names lie in, and for a single file its name there.
struct Place {
    dir: PathBuf,
    one: Option<String>,
}

impl Place {
    /// `staged`: into the unfinished folder beside `root`.
    fn of(root: &str, single: bool, staged: bool) -> Place {
        let p = Path::new(root);
        match (single, p.parent(), p.file_name()) {
            (true, Some(up), Some(name)) => Place {
                dir: up.to_path_buf(),
                one: Some(name.to_string_lossy().into_owned()),
            },
            _ => Place {
                dir: PathBuf::from(if staged {
                    format!("{root}.ava-part")
                } else {
                    root.to_string()
                }),
                one: None,
            },
        }
    }
    /// The folder's one name whatever links lead to it, without regard to case: many drives fold it, and on the others
    /// a file that starts over for nothing costs only time.
    fn key(&self) -> String {
        let (mut have, mut rest) = (self.dir.as_path(), Vec::new());
        let real = loop {
            if let Ok(p) = std::fs::canonicalize(have) {
                break p;
            }
            // It is not there yet: the nearest folder around it that is.
            match (have.parent(), have.file_name()) {
                (Some(up), Some(name)) => {
                    rest.push(name.to_owned());
                    have = up;
                }
                _ => break have.to_path_buf(),
            }
        };
        let full: PathBuf = rest.iter().rev().fold(real, |p, n| p.join(n));
        fold(&full.to_string_lossy())
    }
    /// The files of `m`, each with its id, as `key/name`.
    fn names<'a>(
        &'a self,
        key: &'a str,
        m: &'a Manifest,
    ) -> impl Iterator<Item = (u32, String)> + 'a {
        m.entries
            .iter()
            .enumerate()
            .filter(|(_, e)| e.kind == gen::ENTRY_FILE)
            .map(move |(i, e)| {
                let name = self.one.as_deref().unwrap_or(&e.path);
                (i as u32, format!("{key}/{}", fold(name)))
            })
    }
}

fn fold(s: &str) -> String {
    s.replace('\\', "/").to_lowercase()
}

/// An error that says nothing about what is there: only then can the other job not be judged.
pub(crate) fn unknown(e: &io::Error) -> bool {
    !matches!(
        e.kind(),
        io::ErrorKind::NotFound | io::ErrorKind::InvalidData | io::ErrorKind::NotADirectory
    )
}

/// An error that is over in a moment: no descriptor or memory left, a file that another program has open (on Windows a virus
/// scanner is enough), a network drive that does not answer.
pub(crate) fn passes(e: &io::Error) -> bool {
    use io::ErrorKind::*;
    let kind = matches!(
        e.kind(),
        Interrupted
            | WouldBlock
            | TimedOut
            | OutOfMemory
            | ResourceBusy
            | ExecutableFileBusy
            | StaleNetworkFileHandle
            | NetworkDown
            | NetworkUnreachable
            | HostUnreachable
    );
    // Windows: another program uses the file, or a part of it.
    let in_use = cfg!(windows) && matches!(e.raw_os_error(), Some(32 | 33));
    kind || in_use || crate::recv::is_fd_exhausted(e)
}

/// Another job's record could not be read or changed. An error when that may pass: not knowing is not "nobody". Otherwise that
/// job is passed over: nobody can go on with it either, and it must not hold up all others for good.
fn judge(dir: &Path, e: io::Error) -> io::Result<()> {
    if passes(&e) {
        return Err(io::Error::new(e.kind(), format!("{}: {e}", dir.display())));
    }
    if unknown(&e) {
        eprintln!("[ava1] the job in {} is passed over: {e}", dir.display());
    }
    Ok(())
}

/// The other job directories of `jobs_dir`, each with the Open of its journal.
fn others(jobs_dir: &Path, me: &Path) -> io::Result<Vec<(PathBuf, gen::JnlOpen)>> {
    let rd = match std::fs::read_dir(jobs_dir) {
        Err(e) if !unknown(&e) => return Ok(Vec::new()),
        rd => rd?,
    };
    let mut out = Vec::new();
    for e in rd {
        let dir = e?.path();
        if dir == me {
            continue;
        }
        match Journal::peek(&dir) {
            Ok(Some(open)) if open.kind == gen::JOB_DOWNLOAD && !open.root.is_empty() => {
                out.push((dir, open))
            }
            Err(e) => judge(&dir, e)?,
            _ => {}
        }
    }
    Ok(out)
}

/// The job of directory `me` is about to write the files of `m` to `root`. Other unfinished jobs of `jobs_dir` that name
/// one of them there give it up, durably. One that is running keeps its own (`busy` says so): two running jobs in one
/// place are for the application to rule out.
pub(crate) fn take_names(
    jobs_dir: &Path,
    me: &Path,
    root: &str,
    flags: u32,
    staged: bool,
    m: &Manifest,
    busy: &dyn Fn(&Path) -> io::Result<bool>,
) -> io::Result<()> {
    let single = flags & gen::JF_SINGLE_FILE != 0;
    let mine = Place::of(root, single, staged);
    let key = mine.key();
    let mut names: Option<HashSet<String>> = None;
    for (dir, open) in others(jobs_dir, me)? {
        let theirs = Place::of(
            &open.root,
            open.flags & gen::JF_SINGLE_FILE != 0,
            open.staged & 1 != 0,
        );
        let their_key = theirs.key();
        let within =
            |a: &str, b: &str| a == b || a.strip_prefix(b).is_some_and(|r| r.starts_with('/'));
        if !(within(&key, &their_key) || within(&their_key, &key)) {
            continue;
        }
        // What it has is on a drive that is not connected, not where this one writes.
        let one = open.flags & gen::JF_SINGLE_FILE != 0;
        if crate::drive::is_away(&dir, Path::new(&open.root), one) {
            continue;
        }
        let recs = match busy(&dir).and_then(|b| {
            if b {
                Ok(None)
            } else {
                Journal::read(&dir).map(Some)
            }
        }) {
            Err(e) => {
                judge(&dir, e)?;
                continue;
            }
            Ok(None) => continue,
            Ok(Some(r)) => r,
        };
        let mut st = State::default();
        recs.iter().for_each(|r| st.apply(r));
        if st.finished == Some(gen::STATUS_OK) {
            continue; // it ended: its files are their owner's
        }
        let their_m = match journal::read_manifest(&dir) {
            Err(e) if passes(&e) => return judge(&dir, e),
            r => r.ok().filter(|t| t.hash() == open.manifest_hash),
        };
        let held: HashSet<u32> = st
            .done
            .iter()
            .chain(st.ranges.keys())
            .chain(st.roots.keys())
            .copied()
            .collect();
        let lost: Vec<u32> = match &their_m {
            Some(t) => {
                let names =
                    names.get_or_insert_with(|| mine.names(&key, m).map(|(_, n)| n).collect());
                theirs
                    .names(&their_key, t)
                    .filter(|(id, n)| held.contains(id) && names.contains(n))
                    .map(|(id, _)| id)
                    .collect()
            }
            None => held.into_iter().collect(), // its list cannot be read, so none of it can be trusted
        };
        if lost.is_empty() {
            continue;
        }
        let forget = || {
            let (mut j, recs) = Journal::open(&dir)?;
            let mut st = State::default();
            recs.iter().for_each(|r| st.apply(r));
            lost.iter().for_each(|id| st.apply(&Record::Reset(*id)));
            st.finished = None;
            j.compact(&open, &st)
        };
        match forget() {
            // Another user's: this one cannot change it.
            Err(e) if cfg!(unix) && e.kind() == io::ErrorKind::PermissionDenied => judge(&dir, e)?,
            r => r.map_err(|e| io::Error::new(e.kind(), format!("{}: {e}", dir.display())))?,
        }
    }
    Ok(())
}

/// Whether both names lead to one folder. One that is not there is not the other.
fn same_folder(a: &str, b: &str) -> io::Result<bool> {
    #[cfg(unix)]
    let which = |p: &str| {
        use std::os::unix::fs::MetadataExt;
        std::fs::metadata(p).map(|m| (m.dev(), m.ino()))
    };
    #[cfg(not(unix))]
    let which = |p: &str| std::fs::canonicalize(p);
    match (which(a), which(b)) {
        (Ok(a), Ok(b)) => Ok(a == b),
        (Err(e), _) | (_, Err(e)) if unknown(&e) => Err(e),
        _ => Ok(false),
    }
}

/// The unfinished jobs of `jobs_dir` other than `me` that still have files in the unfinished folder of `root`. Another job there
/// would deliver the files of all as one folder.
pub(crate) fn unfinished_there(
    jobs_dir: &Path,
    me: &Path,
    root: &Path,
) -> io::Result<Vec<PathBuf>> {
    let mut there = Vec::new();
    let root = root.to_string_lossy();
    if std::fs::symlink_metadata(format!("{root}.ava-part")).is_err_and(|e| !unknown(&e)) {
        return Ok(there);
    }
    for (dir, open) in others(jobs_dir, me)? {
        if open.staged & 1 == 0 || fold(&open.root) != fold(&root) {
            continue;
        }
        // `Foo` and `foo` are two folders on a drive that tells them apart.
        if open.root != root
            && !same_folder(
                &format!("{}.ava-part", open.root),
                &format!("{root}.ava-part"),
            )?
        {
            continue;
        }
        match Journal::read(&dir) {
            Ok(r) if !r.iter().any(|r| matches!(r, Record::Done(gen::STATUS_OK))) => {
                there.push(dir)
            }
            Ok(_) => {}
            Err(e) => judge(&dir, e)?,
        }
    }
    Ok(there)
}

/// Removes the part files of the unfinished files `ids` of a job that wrote the list `m` into a folder that was there
/// (or one single file). Never through a link, and never a finished file.
pub(crate) fn drop_parts(open: &gen::JnlOpen, m: &Manifest, ids: &[u32]) {
    let root = Path::new(&open.root);
    let single = open.flags & gen::JF_SINGLE_FILE != 0;
    for e in ids.iter().filter_map(|id| m.entry(*id)) {
        if e.kind != gen::ENTRY_FILE || !crate::recv::plain_relative(&e.path) {
            continue;
        }
        let fin = if single {
            root.to_path_buf()
        } else {
            root.join(&e.path)
        };
        let up = fin.parent().unwrap_or(root);
        let through_a_link = up
            .ancestors()
            .take_while(|a| *a != root && a.starts_with(root))
            .any(|a| std::fs::symlink_metadata(a).is_ok_and(|md| md.file_type().is_symlink()));
        let part = crate::recv::part_of(&fin);
        if !through_a_link && std::fs::symlink_metadata(&part).is_ok_and(|md| md.is_file()) {
            let _ = std::fs::remove_file(&part);
        }
    }
}
