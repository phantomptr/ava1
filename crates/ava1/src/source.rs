//! Where a sender reads from (SPEC.md §11). Paths are relative to the source's root and
//! '/'-separated; "" is the root itself.
use std::io::{self, Read, Seek, SeekFrom};
use std::path::PathBuf;

/// An error of the system with the file it is about: what the `io::Error` of [`SendError::Source`](crate::send::SendError)
/// holds then. The error itself is its [`source`](std::error::Error::source), with its `raw_os_error`.
#[derive(Debug)]
pub struct FileError {
    /// The file or folder, as this side names it.
    pub path: String,
    /// What the system said.
    pub cause: io::Error,
}

impl std::fmt::Display for FileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.path, self.cause)
    }
}

impl std::error::Error for FileError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.cause)
    }
}

/// `e` with the file it is about, of the same kind. An error that a [`Source`] or a sink made itself stays as it is: the
/// application looks for its own type in it. So does one that says that no descriptor is left: what waits for one asks for its
/// number.
pub(crate) fn at_path(path: impl std::fmt::Display, cause: io::Error) -> io::Error {
    if cause.get_ref().is_some() || crate::recv::is_fd_exhausted(&cause) {
        return cause;
    }
    let path = path.to_string();
    io::Error::new(cause.kind(), FileError { path, cause })
}

/// Positioned reads from one open file. Readers run on their own threads, so each holds
/// its own `ReadAt`.
pub trait ReadAt: Send {
    /// Reads up to `buf.len()` bytes starting at byte `off` of the file and returns how many
    /// were read; 0 means `off` is at or past the end. May return fewer bytes than asked
    /// (see [`read_full_at`]).
    fn read_at(&mut self, off: u64, buf: &mut [u8]) -> io::Result<usize>;
    /// Which version of the file this is now, asked of the open file. The sender compares it before
    /// and after its reads: a file written to meanwhile is read again (a small one) or named in
    /// [`Progress::changed_files`](crate::send::Progress::changed_files). `None` (the default):
    /// this backend cannot say, and no change is noticed. Asked twice per file, so it should be cheap.
    fn stamp(&mut self) -> Option<FileStamp> {
        None
    }
    /// What tells this file from another one that took its place with the same size and date: numbers that no program
    /// sets back, such as its change time, its inode and its drive. `None` (the default): this backend has none.
    fn identity(&mut self) -> Option<[u64; 4]> {
        None
    }
}

/// A version of a file: a write to the file changes it (see [`ReadAt::stamp`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FileStamp {
    /// Length in bytes.
    pub size: u64,
    /// Last write, in seconds since the Unix epoch, by the same clock as [`SourceMeta::mtime`]. On a
    /// resumed file it is compared with the manifest's; 0 where the two cannot be compared (an entry of
    /// an archive), and only the stamps before and after the reads are.
    pub mtime: u64,
    /// The part of the last write's time below a second, in nanoseconds; 0 when unknown.
    pub nanos: u32,
}

/// Reads until `buf` is full or the file ends; returns the bytes read.
pub fn read_full_at(r: &mut dyn ReadAt, off: u64, buf: &mut [u8]) -> io::Result<usize> {
    let mut n = 0;
    while n < buf.len() {
        match r.read_at(off + n as u64, &mut buf[n..]) {
            Ok(0) => break,
            Ok(k) => n += k,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(n)
}

/// What a [`Source`] reports about one entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct SourceMeta {
    /// Length in bytes; 0 for a directory.
    pub size: u64,
    /// Seconds since the Unix epoch.
    pub mtime: u64,
    /// Permission bits. [`LocalSource`] reports the file mode's `0o7777` bits on Unix, and
    /// `0o755` for a directory or `0o644` for a file on other platforms.
    pub mode: u32,
    /// Whether the entry is a directory.
    pub is_dir: bool,
}

/// A tree a sender reads files from: local disk ([`LocalSource`]) or any other backend.
/// `rel` is always a path relative to the source's root (module docs).
pub trait Source: Send + Sync {
    /// Opens the file at `rel` for positioned reads.
    fn open(&self, rel: &str) -> io::Result<Box<dyn ReadAt>>;
    /// Direct children of `rel`: (name, metadata).
    fn list(&self, rel: &str) -> io::Result<Vec<(String, SourceMeta)>>;
    /// Metadata of the entry at `rel` ("" is the root).
    fn stat(&self, rel: &str) -> io::Result<SourceMeta>;
    /// Whether a range of a file can be read a second time later in the job. A receiver then asks for a
    /// block that arrived damaged on its own (SPEC.md §13.6). `false` for a source that passes its bytes on
    /// once (a relay reading another connection): the whole file is checked at its end, as before.
    /// With `true`, reads of an open file may go back, by any distance and any number of times: once for
    /// each damaged block. A source that unpacks as it reads must not limit them.
    fn can_reread(&self) -> bool {
        true
    }
    /// Called once when the upload that reads this source is ending, before its readers
    /// are joined. A source whose reads can park on something other than a disk (a
    /// relay waiting for another connection's bytes) uses it to wake them, so an ended
    /// job does not wait for a stall bound. Reads after `close` may fail. Must not block.
    fn close(&self) {}
}

/// Any `Read + Seek` as a `ReadAt` (seeks only when the position differs).
pub struct SeekReader<T> {
    inner: T,
    pos: Option<u64>,
}

impl<T> SeekReader<T> {
    /// Wraps `inner`; the first read always seeks.
    pub fn new(inner: T) -> Self {
        Self { inner, pos: None }
    }
}

impl<T: Read + Seek + Send> ReadAt for SeekReader<T> {
    fn read_at(&mut self, off: u64, buf: &mut [u8]) -> io::Result<usize> {
        if self.pos != Some(off) {
            self.inner.seek(SeekFrom::Start(off))?;
        }
        let n = self.inner.read(buf)?;
        self.pos = Some(off + n as u64);
        Ok(n)
    }
}

/// An open file of this computer's disk.
struct LocalFile(SeekReader<std::fs::File>);

impl ReadAt for LocalFile {
    fn read_at(&mut self, off: u64, buf: &mut [u8]) -> io::Result<usize> {
        self.0.read_at(off, buf)
    }

    fn stamp(&mut self) -> Option<FileStamp> {
        let m = self.0.inner.metadata().ok()?;
        let t = m
            .modified()
            .ok()?
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        Some(FileStamp {
            size: m.len(),
            mtime: t.as_secs(),
            nanos: t.subsec_nanos(),
        })
    }

    #[cfg(unix)]
    fn identity(&mut self) -> Option<[u64; 4]> {
        use std::os::unix::fs::MetadataExt;
        let m = self.0.inner.metadata().ok()?;
        Some([m.ctime() as u64, m.ctime_nsec() as u64, m.ino(), m.dev()])
    }

    #[cfg(windows)]
    fn identity(&mut self) -> Option<[u64; 4]> {
        use std::os::windows::fs::MetadataExt;
        Some([self.0.inner.metadata().ok()?.creation_time(), 0, 0, 0])
    }
}

/// This computer's disk under `root`.
pub struct LocalSource {
    root: PathBuf,
}

impl LocalSource {
    /// A source rooted at the directory or file `root`. Symlinks under it are followed.
    pub fn new(root: PathBuf) -> Self {
        Self { root }
    }

    fn path(&self, rel: &str) -> PathBuf {
        if rel.is_empty() {
            self.root.clone()
        } else {
            self.root.join(rel)
        }
    }
}

pub(crate) fn meta_of(m: &std::fs::Metadata) -> SourceMeta {
    let mtime = m
        .modified()
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map_or(0, |d| d.as_secs());
    #[cfg(unix)]
    let mode = std::os::unix::fs::PermissionsExt::mode(&m.permissions()) & 0o7777;
    #[cfg(not(unix))]
    let mode = if m.is_dir() { 0o755 } else { 0o644 };
    SourceMeta {
        size: if m.is_dir() { 0 } else { m.len() },
        mtime,
        mode,
        is_dir: m.is_dir(),
    }
}

/// What happens to a folder while [`LocalSource`] lists it: called with the number of names it has looked at before each.
#[cfg(test)]
pub(crate) type Meanwhile = Box<dyn FnMut(usize) + Send>;
/// By folder.
#[cfg(test)]
pub(crate) static MEANWHILE: std::sync::Mutex<Vec<(PathBuf, Meanwhile)>> =
    std::sync::Mutex::new(Vec::new());

impl Source for LocalSource {
    fn open(&self, rel: &str) -> io::Result<Box<dyn ReadAt>> {
        let f = std::fs::File::open(self.path(rel))?;
        Ok(Box::new(LocalFile(SeekReader::new(f))))
    }

    fn list(&self, rel: &str) -> io::Result<Vec<(String, SourceMeta)>> {
        let (mut out, mut gone) = (Vec::new(), Vec::new());
        let here = || {
            let at = self.path(rel);
            std::fs::read_dir(&at).map_err(|e| at_path(at.display(), e))
        };
        for e in here()? {
            let e = e?;
            #[cfg(test)]
            if let Some((_, f)) =
                (MEANWHILE.lock().unwrap().iter_mut()).find(|(at, _)| *at == self.path(rel))
            {
                f(out.len() + gone.len());
            }
            let Ok(name) = e.file_name().into_string() else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "a file name is not UTF-8",
                ));
            };
            // Symlinks are followed (metadata, not symlink_metadata), as the older uploader did: a link
            // to a file elsewhere is read under its in-tree name, a dangling one fails the
            // walk, and a cycle fails at the OS's symlink limit (MAX_PATH at the latest).
            let m = match std::fs::metadata(e.path()) {
                Ok(m) => m,
                // Deleted since the folder named it: it is not in it any more. (A dangling link is.)
                Err(err)
                    if err.kind() == io::ErrorKind::NotFound
                        && std::fs::symlink_metadata(e.path())
                            .is_err_and(|e| e.kind() == io::ErrorKind::NotFound) =>
                {
                    gone.push(e.path());
                    continue;
                }
                Err(err) => {
                    let p = e.path();
                    return Err(io::Error::new(
                        err.kind(),
                        format!("{}: {err}", p.display()),
                    ));
                }
            };
            // A pipe, socket or device is not a file to send: opening one can block for ever.
            if m.is_dir() || m.is_file() {
                out.push((name, meta_of(&m)));
            }
        }
        // A drive or a network folder that is away says the same of every file on it, and may leave an empty folder in its place.
        if !gone.is_empty() {
            let empty = here()?.next().is_none();
            let back = gone.iter().find(|p| std::fs::symlink_metadata(p).is_ok());
            if let Some(p) = back.or(gone.first().filter(|_| rel.is_empty() && empty)) {
                let p = p.display().to_string();
                return Err(crate::manifest::away_for_a_moment(&p));
            }
        }
        Ok(out)
    }

    fn stat(&self, rel: &str) -> io::Result<SourceMeta> {
        let m = std::fs::metadata(self.path(rel))?;
        if !m.is_dir() && !m.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "not a file or a folder",
            ));
        }
        Ok(meta_of(&m))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    /// A `ReadAt` over a byte string that caps each read at `chunk` bytes and
    /// returns `interrupts` Interrupted errors before any data.
    struct ChopReader {
        data: Vec<u8>,
        chunk: usize,
        interrupts: usize,
    }

    impl ReadAt for ChopReader {
        fn read_at(&mut self, off: u64, buf: &mut [u8]) -> io::Result<usize> {
            if self.interrupts > 0 {
                self.interrupts -= 1;
                return Err(io::Error::new(io::ErrorKind::Interrupted, "injected"));
            }
            let off = off as usize;
            if off >= self.data.len() {
                return Ok(0);
            }
            let n = self.chunk.min(buf.len()).min(self.data.len() - off);
            buf[..n].copy_from_slice(&self.data[off..off + n]);
            Ok(n)
        }
    }

    #[test]
    fn read_full_at_accumulates_short_reads_and_retries_interrupts() {
        let data: Vec<u8> = (0..100u8).collect();
        let mut r = ChopReader {
            data: data.clone(),
            chunk: 3,
            interrupts: 2,
        };
        let mut buf = [0u8; 80];
        assert_eq!(read_full_at(&mut r, 7, &mut buf).unwrap(), 80);
        assert_eq!(&buf[..], &data[7..87]);
    }

    #[test]
    fn read_full_at_stops_at_end_of_file() {
        let data: Vec<u8> = (0..100u8).collect();
        let mut r = ChopReader {
            data: data.clone(),
            chunk: 10,
            interrupts: 0,
        };
        let mut buf = [0u8; 200];
        assert_eq!(read_full_at(&mut r, 50, &mut buf).unwrap(), 50);
        assert_eq!(&buf[..50], &data[50..]);
        assert_eq!(read_full_at(&mut r, 150, &mut buf).unwrap(), 0);
    }

    #[test]
    fn seek_reader_reads_at_offsets_and_reuses_the_position() {
        let data: Vec<u8> = (0..16u8).collect();
        let mut r = SeekReader::new(Cursor::new(data.clone()));
        let mut buf = [0u8; 4];
        r.read_at(5, &mut buf).unwrap();
        assert_eq!(&buf, &data[5..9]);
        // Same offset: no seek, but the read still starts there.
        r.read_at(5, &mut buf).unwrap();
        assert_eq!(&buf, &data[5..9]);
        // Jump back, then continue from the new position without a further seek.
        r.read_at(0, &mut buf).unwrap();
        assert_eq!(&buf, &data[0..4]);
        r.read_at(4, &mut buf).unwrap();
        assert_eq!(&buf, &data[4..8]);
    }
}
