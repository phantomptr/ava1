//! Blocks that arrive other than they were read (SPEC.md §13.6): a 1 MiB block whose bytes changed
//! between the read of the source and the receiver's check is dropped and sent again on its own, and a
//! file whose whole hash does not match starts over. What is counted here ends a job that would
//! otherwise send the same bytes for ever.
use std::collections::HashMap;

use crate::verify::GROUP;

/// A block that arrives damaged this many times in a row ends the job (`ERR_VERIFY`).
pub const BLOCK_TRIES: u32 = 8;
/// The longest range a receiver asks for: what one chunk can carry.
pub(crate) const RANGE_MAX: u64 = 16 << 20;
/// A file whose whole hash does not match this many times ends the job (`ERR_VERIFY`).
pub const FILE_TRIES: u32 = 3;

/// How often each block arrived damaged in a row, and how often each file failed its whole check. Kept
/// in [`Progress::damage`](crate::send::Progress::damage), so a job's attempts share it: a connection
/// that drops now and then must not start the counts over.
#[derive(Debug, Default, Clone)]
pub struct Damage {
    blocks: HashMap<(u32, u64), u32>,
    files: HashMap<u32, u32>,
    /// The hash of the file list the numbers are of.
    list: Option<[u8; 32]>,
}

fn groups_of(off: u64, len: u64) -> std::ops::Range<u64> {
    off / GROUP..off.saturating_add(len).div_ceil(GROUP)
}

impl Damage {
    /// The attempt that begins has the file list of this hash. In another list the numbers are other files'.
    pub(crate) fn of_list(&mut self, hash: [u8; 32]) {
        if self.list.replace(hash).is_some_and(|was| was != hash) {
            self.blocks.clear();
            self.files.clear();
        }
    }

    /// The blocks of `off..off + len` arrived damaged once more: the most any of them has in a row.
    pub(crate) fn blocks_damaged(&mut self, file: u32, off: u64, len: u64) -> u32 {
        groups_of(off, len)
            .map(|g| {
                let n = self.blocks.entry((file, g)).or_default();
                *n += 1;
                *n
            })
            .max()
            .unwrap_or(0)
    }

    /// The blocks of `off..off + len` arrived whole.
    pub(crate) fn blocks_arrived(&mut self, file: u32, off: u64, len: u64) {
        if !self.blocks.is_empty() {
            let r = groups_of(off, len);
            self.blocks.retain(|(f, g), _| *f != file || !r.contains(g));
        }
    }

    /// The file's whole hash did not match once more: how often that is now.
    pub(crate) fn file_failed(&mut self, file: u32) -> u32 {
        let n = self.files.entry(file).or_default();
        *n += 1;
        *n
    }

    /// The file is finished, or the job gives up on it: a later try of the job starts its counts anew.
    pub(crate) fn file_done(&mut self, file: u32) {
        self.files.remove(&file);
        if !self.blocks.is_empty() {
            self.blocks.retain(|(f, _), _| *f != file);
        }
    }
}

/// How long a complete file whose root does not match waits for the root its sender sends after a range it
/// was asked for again; then the file starts over.
pub(crate) fn root_wait() -> std::time::Duration {
    std::time::Duration::from_millis(test::ROOT_WAIT_MS.load(std::sync::atomic::Ordering::Relaxed))
}

/// Whether the `n`th event of its kind in a job is logged: the first ones, then one in a hundred, so a
/// computer that damages much of what it sends does not fill the log.
pub(crate) fn logged(n: u64) -> bool {
    n <= 20 || n.is_multiple_of(100)
}

/// Why the job ends when a block never arrives whole.
pub(crate) fn block_gives_up(path: &str, off: u64) -> String {
    format!(
        "{path}: the block at byte {off} was damaged on the way {BLOCK_TRIES} times in a row (faulty memory \
         or network on the sending or the receiving device)"
    )
}

/// Why the job ends when a file never matches.
pub(crate) fn file_gives_up(path: &str) -> String {
    format!(
        "{path} was damaged on the way {FILE_TRIES} times: what arrived is not what was read (faulty memory \
         or network on the sending or the receiving device)"
    )
}

/// Tests only: changes a chunk's bytes after they were hashed and before they are sent, as a fault in
/// this computer's memory would, and shortens the wait for a newer root.
#[doc(hidden)]
pub mod test {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::Mutex;

    type Fault = Box<dyn FnMut(u32, u64, &mut [u8]) + Send>;
    pub static ROOT_WAIT_MS: AtomicU64 = AtomicU64::new(30_000);
    static ON: AtomicBool = AtomicBool::new(false);
    static FAULT: Mutex<Option<Fault>> = Mutex::new(None);

    /// `fault(file id, offset, bytes)` sees every chunk a random-access sender of this process makes.
    pub fn set(fault: Option<Fault>) {
        ON.store(fault.is_some(), Ordering::SeqCst);
        *FAULT.lock().unwrap_or_else(|e| e.into_inner()) = fault;
    }

    pub(crate) fn apply(file: u32, off: u64, data: &mut [u8]) {
        if ON.load(Ordering::Relaxed) {
            if let Some(f) = FAULT.lock().unwrap_or_else(|e| e.into_inner()).as_mut() {
                f(file, off, data);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_block_counts_only_what_it_was_damaged_in_a_row() {
        let mut d = Damage::default();
        assert_eq!(d.blocks_damaged(3, GROUP, 2 * GROUP), 1);
        assert_eq!(d.blocks_damaged(3, 2 * GROUP, 5), 2, "block 2 again");
        assert_eq!(d.blocks_damaged(4, 2 * GROUP, GROUP), 1, "another file's");
        d.blocks_arrived(3, 2 * GROUP, GROUP);
        assert_eq!(d.blocks_damaged(3, 2 * GROUP, GROUP), 1);
        assert_eq!(d.blocks_damaged(3, GROUP, GROUP), 2, "it had not arrived");
        d.file_done(3);
        assert_eq!(d.blocks_damaged(3, GROUP, GROUP), 1);
    }

    #[test]
    fn a_file_counts_until_it_is_done() {
        let mut d = Damage::default();
        let n = (d.file_failed(1), d.file_failed(1), d.file_failed(2));
        assert_eq!(n, (1, 2, 1));
        d.file_done(1);
        assert_eq!(d.file_failed(1), 1);
    }
}
