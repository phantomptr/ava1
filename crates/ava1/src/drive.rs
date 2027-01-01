//! Which drive a job's files are on (SPEC.md §14.3). One that is pulled out may leave its mount point behind, an empty
//! folder: a job that goes on there finds everything gone, forgets what the drive has, and fills the wrong one.
use std::path::Path;

/// A file in the job directory: the mount point of the drive the job writes to, `/` when it has none of its own.
#[cfg(unix)]
const NOTE: &str = "drive";

#[cfg(unix)]
mod unix {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::MetadataExt;
    use std::path::{Path, PathBuf};

    fn device(p: &Path) -> Option<u64> {
        std::fs::metadata(p).ok().map(|m| m.dev())
    }

    pub(super) fn is_mount(p: &Path) -> bool {
        #[cfg(test)]
        if super::TEST_MOUNTS.lock().unwrap().iter().any(|m| m == p) {
            return std::fs::read_dir(p).is_ok_and(|mut d| d.next().is_some());
        }
        match (device(p), p.parent().and_then(device)) {
            (Some(here), Some(around)) => here != around,
            _ => false,
        }
    }

    /// Where the drive is mounted that `p` is on, or would be.
    pub(super) fn mount_of(p: &Path) -> Option<PathBuf> {
        let p = std::path::absolute(p).ok()?;
        let there = p.ancestors().find(|a| a.is_dir())?;
        let real = std::fs::canonicalize(there).ok()?;
        let mount = real.ancestors().find(|a| is_mount(a));
        Some(mount.unwrap_or(Path::new("/")).to_path_buf())
    }

    pub(super) fn noted(job: &Path) -> Option<PathBuf> {
        let was = std::fs::read(job.join(super::NOTE)).ok()?;
        // Anything else a power cut has left so: it says nothing.
        let whole = was.first() == Some(&b'/') && !was.contains(&0);
        whole.then(|| PathBuf::from(OsStr::from_bytes(&was)))
    }
}

/// Folders that count as mount points, each with a drive in it as long as it is not empty.
#[cfg(test)]
pub(crate) static TEST_MOUNTS: std::sync::Mutex<Vec<std::path::PathBuf>> =
    std::sync::Mutex::new(Vec::new());

/// Notes the drive that `root` is on in the job directory `job`. Best effort: a job without a note is taken up as it ever was.
#[cfg(unix)]
pub(crate) fn note(job: &Path, root: &Path) {
    use std::os::unix::ffi::OsStrExt;
    let Some(now) = unix::mount_of(root) else {
        return;
    };
    if unix::noted(job).as_ref() == Some(&now) {
        return;
    }
    let tmp = job.join("drive.tmp");
    let write = || {
        let mut f = std::fs::File::create(&tmp)?;
        std::io::Write::write_all(&mut f, now.as_os_str().as_bytes())?;
        crate::recv::sys_fsync(&f)?;
        drop(f);
        std::fs::rename(&tmp, job.join(NOTE))
    };
    let done = write();
    if done.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
}

/// Whether the drive that the job of directory `job` wrote to is not connected: where it was mounted is no mount point now, and
/// where the job's files go there is nothing at all.
#[cfg(unix)]
pub(crate) fn is_away(job: &Path, root: &Path, single: bool) -> bool {
    let Some(was) = unix::noted(job) else {
        return false;
    };
    if was == Path::new("/") || unix::is_mount(&was) {
        return false;
    }
    let empty =
        |p: &Path| std::fs::read_dir(p).is_ok_and(|mut d| d.next().is_none()) || !p.exists();
    let into = if single {
        root.parent().unwrap_or(root)
    } else {
        root
    };
    empty(into) && empty(&crate::recv::part_of(root))
}

/// A drive that is not connected has no letter here, and nothing can be made on it.
#[cfg(not(unix))]
pub(crate) fn note(_job: &Path, _root: &Path) {}

#[cfg(not(unix))]
pub(crate) fn is_away(_job: &Path, _root: &Path, _single: bool) -> bool {
    false
}
