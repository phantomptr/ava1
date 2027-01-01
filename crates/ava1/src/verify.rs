//! Verification groups (SPEC.md §13). A file is hashed in 1 MiB groups; each group's
//! BLAKE3 chaining value is computed where the bytes are, and the file's root is merged
//! from them, so a resume never re-reads durable data to finish a hash.
use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};

use blake3::hazmat::{merge_subtrees_non_root, merge_subtrees_root, HasherExt, Mode};

/// One verification group in bytes: 1 MiB (`crate::gen::GROUP_SHIFT` = 20).
pub const GROUP: u64 = 1 << crate::gen::GROUP_SHIFT;

/// The number of groups a file of `size` bytes covers: `ceil(size / GROUP)`
/// (0 for an empty file).
pub fn groups(size: u64) -> u64 {
    size.div_ceil(GROUP)
}

/// The chaining value of group `index` (non-root). Only a file of two or more groups
/// has group CVs; a smaller file's root is `blake3::hash` of its bytes.
pub fn group_cv(data: &[u8], index: u64) -> [u8; 32] {
    let mut h = blake3::Hasher::new();
    h.set_input_offset(index * GROUP);
    h.update(data);
    h.finalize_non_root()
}

/// What each group of `data` hashes to, `data` being a run of whole groups at byte `off` of a file of
/// `size` bytes (the last one shorter at the end of the file): the group's chaining value, or the file's
/// root when it has only one group (SPEC.md §13.6).
pub fn group_hashes(size: u64, off: u64, data: &[u8]) -> Vec<[u8; 32]> {
    if groups(size) < 2 {
        return vec![*blake3::hash(data).as_bytes()];
    }
    data.chunks(GROUP as usize)
        .enumerate()
        .map(|(k, g)| group_cv(g, off / GROUP + k as u64))
        .collect()
}

fn left_len(n: usize) -> usize {
    let mut p = 1;
    while p * 2 < n {
        p *= 2;
    }
    p
}

fn merge(cvs: &[[u8; 32]]) -> [u8; 32] {
    if cvs.len() == 1 {
        return cvs[0];
    }
    let l = left_len(cvs.len());
    merge_subtrees_non_root(&merge(&cvs[..l]), &merge(&cvs[l..]), Mode::Hash)
}

/// The root of a file of `cvs.len()` >= 2 groups.
pub fn root_from_cvs(cvs: &[[u8; 32]]) -> [u8; 32] {
    assert!(cvs.len() >= 2, "a file of one group has no group CVs");
    let l = left_len(cvs.len());
    *merge_subtrees_root(&merge(&cvs[..l]), &merge(&cvs[l..]), Mode::Hash).as_bytes()
}

/// Collects a file's group hashes in any order; yields its root when complete.
pub struct FileHasher {
    size: u64,
    cvs: Vec<Option<[u8; 32]>>,
    single: Option<[u8; 32]>,
}

impl FileHasher {
    /// A hasher for a file of `size` bytes with no groups known yet (an empty file's
    /// root is known at once).
    pub fn new(size: u64) -> Self {
        let n = groups(size);
        Self {
            size,
            cvs: if n >= 2 {
                vec![None; n as usize]
            } else {
                Vec::new()
            },
            single: (size == 0).then_some(*blake3::hash(&[]).as_bytes()),
        }
    }

    /// `data` is all of group `index` (shorter only for the last group). Panics when `index` is
    /// past the last group: callers index groups of the bytes they read from the file's own
    /// extent, so that is a caller bug, never input.
    pub fn add_group(&mut self, index: u64, data: &[u8]) {
        if self.cvs.is_empty() {
            self.single = Some(*blake3::hash(data).as_bytes());
        } else {
            self.cvs[index as usize] = Some(group_cv(data, index));
        }
    }

    /// Records what [`group_hashes`] computed for group `index`. Panics like
    /// [`add_group`](Self::add_group).
    pub(crate) fn set_hash(&mut self, index: u64, h: [u8; 32]) {
        if self.cvs.is_empty() {
            self.single = Some(h);
        } else {
            self.cvs[index as usize] = Some(h);
        }
    }

    /// What [`group_hashes`] computed for group `index`, when known.
    pub(crate) fn hash(&self, index: u64) -> Option<[u8; 32]> {
        if self.cvs.is_empty() {
            self.single
        } else {
            self.cv(index)
        }
    }

    /// Records group `index`'s chaining value computed elsewhere (an outboard, on resume).
    /// Ignored for a file of fewer than two groups or an `index` past the last group.
    pub fn set_cv(&mut self, index: u64, cv: [u8; 32]) {
        if let Some(slot) = self.cvs.get_mut(index as usize) {
            *slot = Some(cv);
        }
    }

    /// Group `index`'s chaining value if known; always `None` for a file of fewer than two
    /// groups.
    pub fn cv(&self, index: u64) -> Option<[u8; 32]> {
        self.cvs.get(index as usize).copied().flatten()
    }

    /// Every group's chaining value, `None` where it is not known; empty for a file of fewer than two groups.
    pub(crate) fn cvs(&self) -> &[Option<[u8; 32]>] {
        &self.cvs
    }

    /// The group indices still needed before [`root`](Self::root) can answer; `[0]` for
    /// an unhashed file of one group.
    pub fn missing(&self) -> Vec<u64> {
        if self.cvs.is_empty() {
            return if self.single.is_some() {
                Vec::new()
            } else {
                vec![0]
            };
        }
        (0..self.cvs.len() as u64)
            .filter(|i| self.cvs[*i as usize].is_none())
            .collect()
    }

    /// The file's BLAKE3 root (SPEC.md §13.1) once every group is known, else `None`.
    pub fn root(&self) -> Option<[u8; 32]> {
        if self.cvs.is_empty() {
            return self.single;
        }
        let all: Option<Vec<[u8; 32]>> = self.cvs.iter().copied().collect();
        all.map(|v| root_from_cvs(&v))
    }

    /// The file size this hasher was made for, in bytes.
    pub fn size(&self) -> u64 {
        self.size
    }
}

/// The most groups one outboard holds (4 TiB of file, 128 MiB of CVs). A larger declared size
/// is refused rather than allocated.
pub const MAX_OUTBOARD_GROUPS: u64 = 1 << 22;

/// Group CVs on disk: slot i at byte i*32; an all-zero slot is "not yet known".
///
/// `put` only remembers a CV; `sync` writes the new ones into their slots and makes them durable. A receiver journals
/// a group only after that, so a slot a crash left half written is one no journal names, and a resume compares every
/// group with its slot anyway (SPEC.md §13.4). A file is open only while it is read or synced: a job can have
/// thousands of large files on the way.
///
/// One instance per path at a time: a second one does not see what the first has not synced.
pub struct Outboard {
    path: PathBuf,
    groups: u64,
    /// The slots by pages, a page only once one of its slots is known: the size of a file is its sender's word, and
    /// costs nothing until its bytes arrive. All zero: not known, as on disk.
    pages: Vec<Option<Box<[[u8; 32]]>>>,
    /// Put since the last `sync`.
    staged: std::collections::BTreeSet<u64>,
}

/// Slots of one page.
const PAGE: usize = 1024;

impl Outboard {
    fn slot(&mut self, i: u64) -> &mut [u8; 32] {
        let (page, at) = (i as usize / PAGE, i as usize % PAGE);
        let len = (self.groups as usize - page * PAGE).min(PAGE);
        &mut self.pages[page].get_or_insert_with(|| vec![[0; 32]; len].into())[at]
    }

    /// How many slots it holds in memory.
    pub(crate) fn in_memory(&self) -> usize {
        self.pages.iter().flatten().map(|p| p.len()).sum()
    }

    /// Opens the outboard at `path` for a file of `groups` groups and reads the slots it already holds. The file is
    /// made by the first [`sync`](Self::sync) that has something to write. Fails with `InvalidInput` when `groups` is
    /// more than [`MAX_OUTBOARD_GROUPS`].
    pub fn open(path: &Path, groups: u64) -> io::Result<Self> {
        // The group count comes from a size a peer declared: refuse an absurd one before
        // allocating `groups * 32` bytes for it.
        if groups > MAX_OUTBOARD_GROUPS {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{groups} groups is more than an outboard holds"),
            ));
        }
        let mut ob = Self {
            path: path.to_owned(),
            groups,
            pages: vec![None; (groups as usize).div_ceil(PAGE)],
            staged: std::collections::BTreeSet::new(),
        };
        match File::open(path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
            Ok(f) => {
                // A tail that is not a whole slot (a crash mid-write, a manual truncation) is not
                // an error: the slots it covers are simply unknown.
                let len = f.metadata()?.len().min(groups * 32) / 32;
                let mut raw = vec![0u8; PAGE * 32];
                for page in 0..len.div_ceil(PAGE as u64) {
                    let first = page * PAGE as u64;
                    let raw = &mut raw[..(len - first).min(PAGE as u64) as usize * 32];
                    read_exact_at(&f, raw, first * 32)?;
                    for (k, cv) in raw.as_chunks::<32>().0.iter().enumerate() {
                        if *cv != [0; 32] {
                            *ob.slot(first + k as u64) = *cv;
                        }
                    }
                }
            }
        }
        Ok(ob)
    }

    /// Group `i`'s CV, or `None` when it is not known yet or `i` is past the last group.
    pub fn get(&self, i: u64) -> Option<[u8; 32]> {
        let page = self.pages.get(i as usize / PAGE)?.as_ref()?;
        page.get(i as usize % PAGE)
            .copied()
            .filter(|cv| *cv != [0; 32])
    }

    /// Takes group `i`'s CV; it reaches the drive at the next [`sync`](Self::sync). Panics when `i` is past the
    /// last group.
    pub fn put(&mut self, i: u64, cv: &[u8; 32]) -> io::Result<()> {
        assert!(i < self.groups, "group {i} of {}", self.groups);
        let slot = self.slot(i);
        if slot != cv {
            *slot = *cv;
            self.staged.insert(i);
        }
        Ok(())
    }

    /// Makes the CVs taken since the last one durable. After an error they are written again by the next. `true`: the
    /// file is new, and is there for good only once its folder is synced too.
    pub fn sync(&mut self) -> io::Result<bool> {
        if self.staged.is_empty() {
            return Ok(false);
        }
        let new = !self.path.exists();
        let f = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(&self.path)?;
        let (mut run, mut from) = (Vec::new(), 0);
        for &i in &self.staged {
            if !run.is_empty() && from + run.len() as u64 / 32 != i {
                write_all_at(&f, &run, from * 32)?;
                run.clear();
            }
            if run.is_empty() {
                from = i;
            }
            run.extend_from_slice(&self.get(i).unwrap_or_default());
        }
        write_all_at(&f, &run, from * 32)?;
        // The drive's own cache is flushed by the journal record that follows, for every file at once.
        crate::recv::sys_fsync(&f)?;
        self.staged.clear();
        Ok(new)
    }
}

/// Read exactly `buf.len()` bytes at `off` (shared with the receiver).
pub(crate) fn read_exact_at(f: &File, buf: &mut [u8], off: u64) -> io::Result<()> {
    #[cfg(unix)]
    {
        std::os::unix::fs::FileExt::read_exact_at(f, buf, off)
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        let mut buf = buf;
        let mut read = 0u64;
        while !buf.is_empty() {
            let n = f.seek_read(buf, off + read)?;
            if n == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            read += n as u64;
            buf = &mut buf[n..];
        }
        Ok(())
    }
}

/// Write all of `buf` at `off` (shared with the receiver).
pub(crate) fn write_all_at(f: &File, buf: &[u8], off: u64) -> io::Result<()> {
    #[cfg(unix)]
    {
        std::os::unix::fs::FileExt::write_all_at(f, buf, off)
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        let mut buf = buf;
        let mut written = 0u64;
        while !buf.is_empty() {
            let n = f.seek_write(buf, off + written)?;
            written += n as u64;
            buf = &buf[n..];
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_absurd_declared_size_is_refused_before_it_allocates() {
        let d = std::env::temp_dir().join(format!("p5a-ob-{}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        for groups in [MAX_OUTBOARD_GROUPS + 1, u64::MAX / 32 + 1, u64::MAX] {
            let e = Outboard::open(&d.join("x.ob"), groups)
                .err()
                .expect("refused");
            assert_eq!(e.kind(), io::ErrorKind::InvalidInput);
        }
        assert!(Outboard::open(&d.join("y.ob"), 1000).is_ok());
        let _ = std::fs::remove_dir_all(&d);
    }

    fn data(n: usize) -> Vec<u8> {
        (0..n).map(|i| (i * 31 + 7) as u8).collect()
    }

    fn cvs_of(d: &[u8]) -> Vec<[u8; 32]> {
        d.chunks(GROUP as usize)
            .enumerate()
            .map(|(i, g)| group_cv(g, i as u64))
            .collect()
    }

    #[test]
    fn roots_from_group_cvs_equal_plain_blake3() {
        let g = GROUP as usize;
        for n in [
            g + 1,
            2 * g,
            2 * g + 1023,
            3 * g + 5000,
            5 * g,
            6 * g,
            7 * g + 7,
            7 * g + 1,
            8 * g + 1024,
            9 * g - 1,
            12 * g + 1,
        ] {
            let d = data(n);
            assert_eq!(
                root_from_cvs(&cvs_of(&d)),
                *blake3::hash(&d).as_bytes(),
                "{n}"
            );
        }
    }

    #[test]
    fn the_file_hasher_handles_every_size_class() {
        let g = GROUP as usize;
        for n in [0, 1, 1024, 1025, g - 1, g, g + 1, 3 * g + 17] {
            let d = data(n);
            let mut h = FileHasher::new(n as u64);
            // feed groups out of order
            let mut idx: Vec<usize> = (0..d.chunks(g).count()).collect();
            idx.reverse();
            for i in idx {
                let s = i * g;
                assert!(h.root().is_none() || n == 0);
                h.add_group(i as u64, &d[s..(s + g).min(n)]);
            }
            assert_eq!(h.root(), Some(*blake3::hash(&d).as_bytes()), "{n}");
            assert!(h.missing().is_empty());
        }
    }

    #[test]
    fn cvs_restored_from_an_outboard_finish_the_root_without_rereading() {
        let g = GROUP as usize;
        let d = data(4 * g + 3);
        let dir = std::env::temp_dir().join(format!("ava1-ob-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("1.ob");
        let _ = std::fs::remove_file(&p);
        {
            let mut ob = Outboard::open(&p, 5).unwrap();
            for (i, cv) in cvs_of(&d).iter().enumerate().take(3) {
                ob.put(i as u64, cv).unwrap();
            }
            ob.sync().unwrap();
        }
        let ob = Outboard::open(&p, 5).unwrap();
        let mut h = FileHasher::new(d.len() as u64);
        for i in 0..5 {
            if let Some(cv) = ob.get(i) {
                h.set_cv(i, cv);
            }
        }
        assert_eq!(h.missing(), vec![3, 4]);
        h.add_group(3, &d[3 * g..4 * g]);
        h.add_group(4, &d[4 * g..]);
        assert_eq!(h.root(), Some(*blake3::hash(&d).as_bytes()));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn the_outboard_writes_only_what_is_new_and_leaves_no_file_open() {
        let dir = std::env::temp_dir().join(format!("ava1-ob-new-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("n.ob");
        let _ = std::fs::remove_file(&p);
        let mut ob = Outboard::open(&p, 1000).unwrap();
        ob.sync().unwrap();
        assert!(!p.exists(), "nothing to write yet");
        for i in [0u64, 1, 2, 7, 8, 999] {
            ob.put(i, &[i as u8 + 1; 32]).unwrap();
        }
        ob.sync().unwrap();
        assert_eq!(std::fs::metadata(&p).unwrap().len(), 32_000);
        // Somebody else's bytes in a slot this one did not put again stay: it was not written.
        let mut raw = std::fs::read(&p).unwrap();
        raw[32..64].copy_from_slice(&[0xee; 32]);
        std::fs::write(&p, &raw).unwrap();
        ob.put(1, &[2; 32]).unwrap(); // the same again
        ob.put(500, &[5; 32]).unwrap();
        ob.sync().unwrap();
        let again = Outboard::open(&p, 1000).unwrap();
        assert_eq!(again.get(1), Some([0xee; 32]));
        assert_eq!(
            (again.get(500), again.get(3), again.get(999)),
            (Some([5; 32]), None, Some([232; 32]))
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn the_outboard_tolerates_a_torn_tail() {
        // A crash mid-write can leave a length that is not a whole number of slots; the
        // whole slots are still true and the rest is simply unknown. This used to panic.
        let dir = std::env::temp_dir().join(format!("ava1-ob-torn-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join("t.ob");
        let _ = std::fs::remove_file(&p);
        let mut raw = vec![0u8; 32 + 8];
        raw[..32].copy_from_slice(&[7u8; 32]);
        std::fs::write(&p, &raw).unwrap();
        let ob = Outboard::open(&p, 3).expect("a torn tail is not an error");
        assert_eq!(ob.get(0), Some([7u8; 32]));
        assert_eq!(ob.get(1), None);
        assert_eq!(ob.get(2), None);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
