//! Manifests (SPEC.md §11): what a job moves, in file_id order.
use std::io;

use crate::gen::{ManifestEntry, ManifestPage, ENTRY_DIR, ENTRY_FILE};
use crate::source::Source;
use crate::wire::Message;

/// The longest path a manifest may carry, in bytes of UTF-8 (SPEC.md §11.2).
pub const MAX_PATH: usize = 1024;
/// A page's encoded size limit: under the 64 KiB control cap with room for the MAC.
pub const PAGE_BYTES: usize = 60 * 1024;
/// The most entries a manifest may hold (SPEC.md §11.7; the C node's `AVA1_MAX_ENTRIES`): a
/// receiver refuses growth past it, so a peer cannot make it buffer pages without end.
pub const MAX_ENTRIES: usize = 4_000_000;

/// Why a manifest path, or a manifest, was refused (SPEC.md §11.2).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PathError {
    /// The path is "".
    #[error("path is empty")]
    Empty,
    /// The path is longer than [`MAX_PATH`] bytes.
    #[error("path is longer than {MAX_PATH} bytes")]
    TooLong,
    /// The path starts with '/'.
    #[error("path is absolute")]
    Absolute,
    /// A '/'-separated component is empty, "." or "..".
    #[error("path has an empty, '.' or '..' component")]
    BadComponent,
    /// The path contains a NUL byte.
    #[error("path contains NUL")]
    Nul,
    /// Not a path: a malformed manifest. Every other variant maps to `ERR_PATH` on the
    /// wire; this one maps to `ERR_PROTOCOL`.
    #[error("file ids are not consecutive at {0}")]
    Gap(u32),
    /// The files' sizes add up to more than 64 bits can hold.
    #[error("the files' sizes overflow")]
    SizeOverflow,
    /// More than [`MAX_ENTRIES`] entries: a malformed manifest, like `Gap`.
    #[error("the manifest has more than {MAX_ENTRIES} entries")]
    TooMany,
}

/// What a merge receiver appends to a file's path for its part file (SPEC.md §11.6).
pub const PART_SUFFIX: &str = ".ava-part";

/// In a merge (SPEC.md §11.6) a file `P` is written as `P.ava-part` beside it, so a manifest that
/// also names `P.ava-part` (in any letter case: a drive may fold it) would have the two share a
/// name: one's bytes would land in the other. Returns the first such pair as (the file, the entry
/// at its part name), or `None`. Costs one pass, and a set only as large as the entries whose name
/// ends in the suffix.
pub fn part_name_clash(m: &Manifest) -> Option<(u32, u32)> {
    let n = PART_SUFFIX.len();
    let parts: std::collections::HashMap<String, u32> = m
        .entries
        .iter()
        .enumerate()
        .filter(|(_, e)| {
            e.path.len() > n
                && e.path.is_char_boundary(e.path.len() - n)
                && e.path[e.path.len() - n..].eq_ignore_ascii_case(PART_SUFFIX)
        })
        .map(|(i, e)| (e.path[..e.path.len() - n].to_lowercase(), i as u32))
        .collect();
    if parts.is_empty() {
        return None;
    }
    m.entries.iter().enumerate().find_map(|(i, e)| {
        (e.kind == ENTRY_FILE)
            .then(|| parts.get(&e.path.to_lowercase()))
            .flatten()
            .map(|&q| (i as u32, q))
    })
}

/// The first two entries with the same path under `key`, as (earlier, later): with
/// it lowercased, the names a case-folding drive makes one.
pub(crate) fn name_clash<K: std::hash::Hash + Eq>(
    entries: &[Entry],
    key: impl Fn(&str) -> K,
) -> Option<(u32, u32)> {
    let mut seen = std::collections::HashMap::with_capacity(entries.len());
    entries
        .iter()
        .enumerate()
        .find_map(|(i, e)| seen.insert(key(&e.path), i as u32).map(|q| (q, i as u32)))
}

/// Checks `p` against the manifest path rules of SPEC.md §11.2; a receiver runs it on
/// every path before touching the filesystem.
pub fn check_path(p: &str) -> Result<(), PathError> {
    if p.is_empty() {
        return Err(PathError::Empty);
    }
    if p.len() > MAX_PATH {
        return Err(PathError::TooLong);
    }
    if p.starts_with('/') {
        return Err(PathError::Absolute);
    }
    if p.contains('\0') {
        return Err(PathError::Nul);
    }
    if p.split('/').any(|c| c.is_empty() || c == "." || c == "..") {
        return Err(PathError::BadComponent);
    }
    Ok(())
}

/// One manifest entry: a file or a directory. Its `file_id` is its index in
/// [`Manifest::entries`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Entry {
    /// `ENTRY_FILE` or `ENTRY_DIR`.
    pub kind: u8,
    /// Permission bits, as the source reported them.
    pub mode: u32,
    /// Length in bytes (0 for a directory as [`walk`] builds it).
    pub size: u64,
    /// Seconds since the Unix epoch; 0 when the source reports none (SPEC.md §11.4).
    pub mtime: u64,
    /// Relative to the job root, '/'-separated (SPEC.md §11.2).
    pub path: String,
    /// Set only under the verify policy.
    pub root: Option<[u8; 32]>,
}

impl Entry {
    fn wire(&self, file_id: u32, with_root: bool) -> ManifestEntry {
        ManifestEntry {
            file_id,
            kind: self.kind,
            mode: self.mode,
            size: self.size,
            mtime: self.mtime,
            path: self.path.clone(),
            root: if with_root { self.root } else { None },
        }
    }
}

/// The entries a job moves (SPEC.md §11.3).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Manifest {
    /// Every entry in `file_id` order: depth first, siblings sorted by name, when built by
    /// [`walk`].
    pub entries: Vec<Entry>,
}

impl Manifest {
    /// The entry with this `file_id` (SPEC.md §11.3 numbers them 0..), or `None` for an id
    /// no manifest carries: a frame naming one must not be able to panic its reader.
    pub fn entry(&self, id: u32) -> Option<&Entry> {
        self.entries.get(id as usize)
    }

    /// Whether `id` names a file entry (false for a directory or an unknown id).
    pub fn is_file(&self, id: u32) -> bool {
        self.entry(id).is_some_and(|e| e.kind == ENTRY_FILE)
    }

    /// How many entries are files.
    pub fn files(&self) -> u32 {
        self.entries.iter().filter(|e| e.kind == ENTRY_FILE).count() as u32
    }

    /// The files' total size; `None` when it does not fit in 64 bits (a manifest a peer
    /// invented: `from_pages` refuses it).
    pub fn checked_bytes(&self) -> Option<u64> {
        self.entries
            .iter()
            .filter(|e| e.kind == ENTRY_FILE)
            .try_fold(0u64, |a, e| a.checked_add(e.size))
    }

    /// The files' total size, saturating (a total this large is refused at `from_pages`, so
    /// only a hand-built manifest can reach the clamp).
    pub fn bytes(&self) -> u64 {
        self.checked_bytes().unwrap_or(u64::MAX)
    }

    /// BLAKE3 over `u32le(len) ‖ entry` for every entry, without ext (SPEC.md §11.3).
    pub fn hash(&self) -> [u8; 32] {
        let mut h = blake3::Hasher::new();
        for (i, e) in self.entries.iter().enumerate() {
            let b = e
                .wire(i as u32, false)
                .to_bytes()
                .expect("checked paths encode");
            h.update(&(b.len() as u32).to_le_bytes());
            h.update(&b);
        }
        *h.finalize().as_bytes()
    }

    /// The manifest's shape (SPEC.md §7.1.2, `ParkedJob.shape`): BLAKE3 over, for every entry in
    /// order, `kind (u8) ‖ size (u64le) ‖ path length (u16le) ‖ path`. Mtimes, modes and roots are
    /// left out, so the same tree read from another place has the same shape.
    pub fn shape(&self) -> [u8; 32] {
        let mut h = blake3::Hasher::new();
        for e in &self.entries {
            h.update(&[e.kind]);
            h.update(&e.size.to_le_bytes());
            h.update(&(e.path.len() as u16).to_le_bytes());
            h.update(e.path.as_bytes());
        }
        *h.finalize().as_bytes()
    }

    /// Splits the manifest into `ManifestPage`s for `job_id`, each at most [`PAGE_BYTES`]
    /// encoded, carrying each entry's `root` when set. An empty manifest gives one empty
    /// page.
    pub fn pages(&self, job_id: [u8; 16]) -> Vec<ManifestPage> {
        let mut pages = Vec::new();
        let mut cur: Vec<ManifestEntry> = Vec::new();
        // job_id + records length + ext count
        let base = 16 + 4 + 2;
        let mut size = base;
        for (i, e) in self.entries.iter().enumerate() {
            let w = e.wire(i as u32, true);
            let n = 4 + w.to_bytes().expect("checked paths encode").len();
            if size + n > PAGE_BYTES && !cur.is_empty() {
                pages.push(ManifestPage {
                    job_id,
                    entries: std::mem::take(&mut cur),
                });
                size = base;
            }
            size += n;
            cur.push(w);
        }
        if !cur.is_empty() || pages.is_empty() {
            pages.push(ManifestPage {
                job_id,
                entries: cur,
            });
        }
        pages
    }

    /// Whether two entries have the same path.
    pub(crate) fn has_twins(&self) -> bool {
        let mut seen = std::collections::HashSet::with_capacity(self.entries.len());
        !self.entries.iter().all(|e| seen.insert(e.path.as_str()))
    }

    /// Reassembles pages, checking ids are consecutive from 0, there are at most
    /// [`MAX_ENTRIES`], and every path is valid.
    pub fn from_pages(pages: impl IntoIterator<Item = ManifestPage>) -> Result<Self, PathError> {
        let mut entries = Vec::new();
        for p in pages {
            for w in p.entries {
                if w.file_id as usize != entries.len() {
                    return Err(PathError::Gap(w.file_id));
                }
                if entries.len() >= MAX_ENTRIES {
                    return Err(PathError::TooMany);
                }
                check_path(&w.path)?;
                entries.push(Entry {
                    kind: w.kind,
                    mode: w.mode,
                    size: w.size,
                    mtime: w.mtime,
                    path: w.path,
                    root: w.root,
                });
            }
        }
        let m = Self { entries };
        m.checked_bytes().ok_or(PathError::SizeOverflow)?;
        Ok(m)
    }
}

/// One more page of a manifest that holds `have` entries so far: its ids must go on from
/// `have` with no gap, and the total stay within [`MAX_ENTRIES`]. Returns the new total. A
/// receiver runs it on each page as it arrives, so a bad or endless manifest is refused at
/// once instead of being buffered until its end.
pub fn page_continues(have: usize, p: &ManifestPage) -> Result<usize, PathError> {
    for (k, w) in p.entries.iter().enumerate() {
        if w.file_id as usize != have + k {
            return Err(PathError::Gap(w.file_id));
        }
    }
    let n = have + p.entries.len();
    if n > MAX_ENTRIES {
        return Err(PathError::TooMany);
    }
    Ok(n)
}

/// Every directory and file under the source root, depth first, children sorted by name.
/// `exclude` sees each relative path; true leaves it (and a directory's subtree) out.
pub fn walk(src: &dyn Source, exclude: &dyn Fn(&str) -> bool) -> io::Result<Manifest> {
    let mut entries = Vec::new();
    let mut dirs = vec![String::new()];
    while let Some(dir) = dirs.pop() {
        // Also a folder that is not there any more ends it: it may have another name by now, or be somewhere else in the source.
        for (name, m) in src.list(&dir)? {
            let rel = if dir.is_empty() {
                name
            } else {
                format!("{dir}/{name}")
            };
            if exclude(&rel) {
                continue;
            }
            check_path(&rel)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, format!("{rel}: {e}")))?;
            if m.is_dir {
                dirs.push(rel.clone());
            }
            entries.push(Entry {
                kind: if m.is_dir { ENTRY_DIR } else { ENTRY_FILE },
                mode: m.mode,
                size: m.size,
                mtime: m.mtime,
                path: rel,
                root: None,
            });
        }
    }
    // Depth-first preorder with siblings sorted by name is exactly the order of the
    // paths' component lists (["a"] < ["a", "x"] < ["a2"]), whatever order we visited in.
    entries.sort_by(|a, b| a.path.split('/').cmp(b.path.split('/')));
    Ok(Manifest { entries })
}

/// What was not found while the source was listed is there after all.
pub(crate) fn away_for_a_moment(what: &str) -> io::Error {
    let why = format!("{what}: it was not there for a moment; try again");
    io::Error::new(io::ErrorKind::NotFound, why)
}

/// A one-file manifest for `rel` (JF_SINGLE_FILE). Its path is the file name.
pub fn single(src: &dyn Source, rel: &str) -> io::Result<Manifest> {
    let m = src.stat(rel)?;
    if m.is_dir {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "not a file"));
    }
    let name = rel.rsplit('/').next().unwrap_or(rel).to_string();
    check_path(&name).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
    Ok(Manifest {
        entries: vec![Entry {
            kind: ENTRY_FILE,
            mode: m.mode,
            size: m.size,
            mtime: m.mtime,
            path: name,
            root: None,
        }],
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_files_part_name_in_the_same_manifest_is_found_in_any_case() {
        let e = |kind, path: &str| Entry {
            kind,
            mode: 0o644,
            size: 1,
            mtime: 1,
            path: path.into(),
            root: None,
        };
        let m = |es: Vec<Entry>| Manifest { entries: es };
        assert_eq!(
            part_name_clash(&m(vec![e(ENTRY_FILE, "a"), e(ENTRY_FILE, "b")])),
            None
        );
        assert_eq!(
            part_name_clash(&m(vec![
                e(ENTRY_FILE, "d/x.ava-part"),
                e(ENTRY_FILE, "d/x")
            ])),
            Some((1, 0))
        );
        assert_eq!(
            part_name_clash(&m(vec![e(ENTRY_FILE, "x"), e(ENTRY_DIR, "X.AVA-PART")])),
            Some((0, 1))
        );
        // A folder has no part file; a bare ".ava-part" names no file's part.
        assert_eq!(
            part_name_clash(&m(vec![e(ENTRY_DIR, "x"), e(ENTRY_FILE, "x.ava-part")])),
            None
        );
        assert_eq!(part_name_clash(&m(vec![e(ENTRY_FILE, ".ava-part")])), None);
        // Not UTF-8 safe to slice blindly: a multi-byte name ending just short of the suffix.
        assert_eq!(part_name_clash(&m(vec![e(ENTRY_FILE, "éava-part")])), None);
    }
    use crate::source::LocalSource;

    fn e(path: &str, size: u64) -> Entry {
        Entry {
            kind: ENTRY_FILE,
            mode: 0o644,
            size,
            mtime: 1_700_000_000,
            path: path.into(),
            root: None,
        }
    }

    #[test]
    fn a_manifest_whose_sizes_overflow_is_refused() {
        let page = |sizes: &[u64]| ManifestPage {
            job_id: [0; 16],
            entries: sizes
                .iter()
                .enumerate()
                .map(|(i, &size)| crate::gen::ManifestEntry {
                    file_id: i as u32,
                    kind: ENTRY_FILE,
                    mode: 0o644,
                    size,
                    mtime: 0,
                    path: format!("f{i}"),
                    root: None,
                })
                .collect(),
        };
        let ok = Manifest::from_pages([page(&[u64::MAX - 1, 1])]).unwrap();
        assert_eq!(ok.bytes(), u64::MAX);
        let e = Manifest::from_pages([page(&[u64::MAX, 1])]).unwrap_err();
        assert_eq!(e, PathError::SizeOverflow);
        // Hand-built, the total saturates instead of wrapping or panicking.
        let big = Manifest {
            entries: vec![
                Entry {
                    kind: ENTRY_FILE,
                    mode: 0,
                    size: u64::MAX,
                    mtime: 0,
                    path: "a".into(),
                    root: None,
                },
                Entry {
                    kind: ENTRY_FILE,
                    mode: 0,
                    size: 5,
                    mtime: 0,
                    path: "b".into(),
                    root: None,
                },
            ],
        };
        assert_eq!(big.checked_bytes(), None);
        assert_eq!(big.bytes(), u64::MAX);
    }

    #[test]
    fn path_rules() {
        for ok in ["a", "a/b", "My..Game/x", "..rc1", "ü/日本", "a b/c"] {
            assert_eq!(check_path(ok), Ok(()), "{ok}");
        }
        let long = "x".repeat(MAX_PATH + 1);
        for bad in [
            "",
            "/a",
            "a//b",
            "a/",
            ".",
            "..",
            "a/../b",
            "a/./b",
            "a\0b",
            long.as_str(),
        ] {
            assert!(check_path(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn path_at_exactly_max_len_is_ok() {
        assert_eq!(check_path(&"x".repeat(MAX_PATH)), Ok(()));
        assert_eq!(
            check_path(&format!("{}/y", "x".repeat(MAX_PATH - 2))),
            Ok(())
        );
    }

    #[test]
    fn the_hash_covers_every_field_but_not_the_root() {
        let m = Manifest {
            entries: vec![e("a", 1), e("b", 2)],
        };
        let h = m.hash();
        let mut m2 = m.clone();
        m2.entries[1].root = Some([9; 32]);
        assert_eq!(m2.hash(), h);
        for f in [
            |x: &mut Entry| x.size += 1,
            |x: &mut Entry| x.mtime += 1,
            |x: &mut Entry| x.mode ^= 1,
            |x: &mut Entry| x.kind = ENTRY_DIR,
            |x: &mut Entry| x.path.push('z'),
        ] {
            let mut m3 = m.clone();
            f(&mut m3.entries[0]);
            assert_ne!(m3.hash(), h);
        }
    }

    #[test]
    fn pages_hold_every_entry_and_fit_a_control_frame() {
        let entries: Vec<Entry> = (0..5000)
            .map(|i| e(&format!("dir/{i:05}/{}", "n".repeat(i % 300 + 1)), i as u64))
            .collect();
        let m = Manifest { entries };
        let pages = m.pages([1; 16]);
        assert!(pages.len() > 1);
        let mut next = 0u32;
        for p in &pages {
            let len = p.to_bytes().unwrap().len();
            assert!(len <= PAGE_BYTES, "{len}");
            for x in &p.entries {
                assert_eq!(x.file_id, next);
                next += 1;
            }
        }
        assert_eq!(Manifest::from_pages(pages).unwrap(), m);
    }

    #[test]
    fn from_pages_refuses_gaps_and_bad_paths() {
        let m = Manifest {
            entries: vec![e("a", 1), e("b", 2)],
        };
        let mut p = m.pages([0; 16]);
        p[0].entries[1].file_id = 5;
        assert!(Manifest::from_pages(p).is_err());
        let mut p = m.pages([0; 16]);
        p[0].entries[0].path = "../x".into();
        assert!(Manifest::from_pages(p).is_err());
    }

    #[test]
    fn a_page_must_continue_the_ids_and_stay_within_max_entries() {
        let m = Manifest {
            entries: vec![e("a", 1), e("b", 2)],
        };
        let p = m.pages([0; 16]).remove(0);
        assert_eq!(page_continues(0, &p), Ok(2));
        // The same page again: its ids do not go on from 2.
        assert_eq!(page_continues(2, &p), Err(PathError::Gap(0)));
        let mut late = p.clone();
        late.entries[0].file_id = (MAX_ENTRIES - 1) as u32;
        late.entries[1].file_id = MAX_ENTRIES as u32;
        assert_eq!(
            page_continues(MAX_ENTRIES - 1, &late),
            Err(PathError::TooMany)
        );
        late.entries.pop();
        assert_eq!(page_continues(MAX_ENTRIES - 1, &late), Ok(MAX_ENTRIES));
    }

    #[test]
    fn empty_manifest_pages_to_one_empty_page_and_round_trips() {
        let m = Manifest::default();
        let pages = m.pages([7; 16]);
        assert_eq!(pages.len(), 1);
        assert!(pages[0].entries.is_empty());
        assert_eq!(pages[0].job_id, [7; 16]);
        assert_eq!(Manifest::from_pages(pages).unwrap(), m);
        assert_eq!((m.files(), m.bytes()), (0, 0));
        // An empty manifest's hash is BLAKE3 of nothing.
        assert_eq!(m.hash(), *blake3::hash(b"").as_bytes());
    }

    #[test]
    fn walk_is_depth_first_sorted_and_honours_excludes() {
        let d = std::env::temp_dir().join(format!("ava1-walk-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(d.join("b/c")).unwrap();
        std::fs::create_dir_all(d.join("a")).unwrap();
        std::fs::write(d.join("z.txt"), b"z").unwrap();
        std::fs::write(d.join("b/c/f"), b"ff").unwrap();
        std::fs::write(d.join("b/.DS_Store"), b"x").unwrap();
        let src = LocalSource::new(d.clone());
        let m = walk(&src, &|p: &str| p.ends_with(".DS_Store")).unwrap();
        let got: Vec<(&str, u8, u64)> = m
            .entries
            .iter()
            .map(|x| (x.path.as_str(), x.kind, x.size))
            .collect();
        assert_eq!(
            got,
            vec![
                ("a", ENTRY_DIR, 0),
                ("b", ENTRY_DIR, 0),
                ("b/c", ENTRY_DIR, 0),
                ("b/c/f", ENTRY_FILE, 2),
                ("z.txt", ENTRY_FILE, 1)
            ]
        );
        assert_eq!((m.files(), m.bytes()), (2, 3));
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn single_uses_the_basename_and_refuses_directories() {
        let d = std::env::temp_dir().join(format!("ava1-single-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(d.join("sub")).unwrap();
        std::fs::write(d.join("sub/f.txt"), b"hello").unwrap();
        let src = LocalSource::new(d.clone());
        let m = single(&src, "sub/f.txt").unwrap();
        assert_eq!(m.entries.len(), 1);
        let x = &m.entries[0];
        assert_eq!((x.kind, x.path.as_str(), x.size), (ENTRY_FILE, "f.txt", 5));
        assert!(single(&src, "sub").is_err());
        assert!(single(&src, "missing").is_err());
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[test]
    fn the_manifest_hash_matches_hand_written_bytes() {
        // SPEC.md §11.3: BLAKE3 over, for every entry in order, `u32le(len) ‖ entry`, the
        // entry without its ext. The bytes below are written out from the spec — not
        // through the generated encoder — so a wrong field order, endianness, length
        // prefix or ext handling cannot pass by agreeing with itself.
        let m = Manifest {
            entries: vec![
                Entry {
                    kind: ENTRY_DIR,
                    mode: 0o755,
                    size: 0,
                    mtime: 1_700_000_000,
                    path: "d".into(),
                    root: None,
                },
                Entry {
                    kind: ENTRY_FILE,
                    mode: 0o644,
                    size: 3,
                    mtime: 1_700_000_001,
                    path: "d/a".into(),
                    root: None,
                },
                Entry {
                    kind: ENTRY_FILE,
                    mode: 0o644,
                    size: 0,
                    mtime: 1_700_000_002,
                    path: "b".into(),
                    // Set, and must not reach the hash.
                    root: Some([0xAA; 32]),
                },
            ],
        };
        let mut e0 = Vec::new();
        e0.extend(0u32.to_le_bytes());
        e0.push(ENTRY_DIR);
        e0.extend(0o755u32.to_le_bytes());
        e0.extend(0u64.to_le_bytes());
        e0.extend(1_700_000_000u64.to_le_bytes());
        e0.extend(1u16.to_le_bytes());
        e0.extend(b"d");
        e0.extend(0u16.to_le_bytes());
        let mut e1 = Vec::new();
        e1.extend(1u32.to_le_bytes());
        e1.push(ENTRY_FILE);
        e1.extend(0o644u32.to_le_bytes());
        e1.extend(3u64.to_le_bytes());
        e1.extend(1_700_000_001u64.to_le_bytes());
        e1.extend(3u16.to_le_bytes());
        e1.extend(b"d/a");
        e1.extend(0u16.to_le_bytes());
        let mut e2 = Vec::new();
        e2.extend(2u32.to_le_bytes());
        e2.push(ENTRY_FILE);
        e2.extend(0o644u32.to_le_bytes());
        e2.extend(0u64.to_le_bytes());
        e2.extend(1_700_000_002u64.to_le_bytes());
        e2.extend(1u16.to_le_bytes());
        e2.extend(b"b");
        e2.extend(0u16.to_le_bytes());
        assert_eq!((e0.len(), e1.len(), e2.len()), (30, 32, 30));

        let mut framed = Vec::new();
        for e in [&e0, &e1, &e2] {
            framed.extend((e.len() as u32).to_le_bytes());
            framed.extend(e.iter());
        }
        assert_eq!(m.hash(), *blake3::hash(&framed).as_bytes());
    }

    #[cfg(unix)]
    #[test]
    fn the_walk_follows_a_symlink_and_refuses_a_dangling_one() {
        // §11 says nothing about links; the walk follows them, as the older uploader did. Pinned so the
        // consequence is deliberate: a link is uploaded under its in-tree name with its
        // target's size, and a link whose target is gone fails the walk rather than
        // silently producing a manifest that does not match the source tree.
        use std::os::unix::fs::symlink;
        let d = std::env::temp_dir().join(format!("ava1-symlink-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        std::fs::write(d.join("a"), b"abc").unwrap();
        symlink(d.join("a"), d.join("link")).unwrap();
        let src = LocalSource::new(d.clone());
        let m = walk(&src, &|_| false).unwrap();
        let l = m.entries.iter().find(|x| x.path == "link").unwrap();
        assert_eq!((l.kind, l.size), (ENTRY_FILE, 3));
        symlink(d.join("gone"), d.join("dead")).unwrap();
        assert!(walk(&src, &|_| false).is_err());
        std::fs::remove_dir_all(&d).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn a_symlink_cycle_ends_in_an_error_not_a_spin() {
        use std::os::unix::fs::symlink;
        let d = std::env::temp_dir().join(format!("ava1-cycle-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(d.join("sub")).unwrap();
        symlink(&d, d.join("sub/loop")).unwrap();
        let src = LocalSource::new(d.clone());
        // The OS's symlink limit or MAX_PATH, whichever comes first: an error either way.
        assert!(walk(&src, &|_| false).is_err());
        std::fs::remove_dir_all(&d).unwrap();
    }
}
