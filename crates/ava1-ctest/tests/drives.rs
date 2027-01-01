#![cfg(all(unix, ava1_ctest_storm))]
//! Drives this computer does not have (`csrc/drives.h`): one that takes `Save.dat` and `save.dat` for one file, one without file numbers, the
//! same folder under two mounts, one that is full or hangs, and a moment without memory. What a transfer reports as done is
//! there, nothing else is lost, and one bad drive is the trouble of those who use it. Build with `AVA1_CTEST_STORM=1`.
mod common;
#[path = "common/console.rs"]
mod console;

use std::ffi::c_char;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use ava1::gen::{self, JobMap};
use ava1::manifest::Manifest;
use ava1::send::SendError;
use ava1_ctest::{CApplyJob, CRecv, LogOpts};
use common::dir;
use console::*;

// The C server is a process-wide singleton: run this binary with `--test-threads=1`.

extern "C" {
    fn drives_mount(folder: *const c_char, kind: u32) -> i32;
    fn drives_room(folder: *const c_char, bytes: i64);
    fn drives_slow(call: i32, path: *const c_char, below: i32, ms: u32);
    fn drives_probed() -> u32;
    fn drives_watch(path: *const c_char);
    fn drives_synced() -> u32;
    fn drives_off();
    fn storm_no_memory(n: usize, times: u32);
    fn storm_no_memory_left() -> u32;
}
const IGNORES_CASE: u32 = 1;
const NO_FILE_NUMBERS: u32 = 2;
const NO_NUMBER: u32 = 4;
const OWN_NUMBER: u32 = 8;
const SECOND_MOUNT: u32 = 16;
const EVEN_SECONDS: u32 = 32;

#[derive(Clone, Copy)]
enum Call {
    Stat,
    Open,
    Sync,
    Unlink,
    Alloc,
}

/// The special drives of a test. They are ordinary folders again when it is dropped.
struct Drives(());
impl Drives {
    fn new() -> Drives {
        unsafe { drives_off() };
        Drives(())
    }
    fn with(at: &Path, kind: u32) -> Drives {
        let d = Drives::new();
        d.mount(at, kind);
        d
    }
    fn mount(&self, at: &Path, kind: u32) {
        std::fs::create_dir_all(at).unwrap();
        assert_eq!(unsafe { drives_mount(cstr(at).as_ptr(), kind) }, 0);
    }
    /// So many bytes fit on it; none: all.
    fn room(&self, at: &Path, bytes: Option<i64>) {
        unsafe { drives_room(cstr(at).as_ptr(), bytes.unwrap_or(-1)) };
    }
    /// The call takes `ms` at everything below `at`.
    fn slow(&self, call: Call, at: &Path, ms: u32) {
        unsafe { drives_slow(call as i32, cstr(at).as_ptr(), 1, ms) };
    }
    /// The call takes `ms` at this file or folder itself.
    fn slow_at(&self, call: Call, at: &Path, ms: u32) {
        unsafe { drives_slow(call as i32, cstr(at).as_ptr(), 0, ms) };
    }
}
impl Drop for Drives {
    fn drop(&mut self) {
        unsafe {
            drives_off();
            storm_no_memory(0, 0);
        }
    }
}

fn console(tag: &str, log: LogOpts) -> Console {
    let log = LogOpts {
        recover_every_ms: 100,
        ..log
    };
    Console::with(tag, log, 0)
}

/// `n` small files, each of the version `k`.
fn small(at: &Path, n: u32, k: u32) {
    for i in 0..n {
        write(&at.join(format!("f{i:03}")), 300 + i as usize, k * 1000 + i);
    }
}

/* ---- names and numbers ------------------------------------------------------------------ */

/// A folder with `Save.dat` and `save.dat` is moved or sent to a drive that takes the two for one. Both went into one file, everything was
/// reported as done, and a move deleted both from its source.
#[tokio::test(flavor = "multi_thread")]
async fn names_a_drive_cannot_tell_apart_are_refused() {
    let c = console("one-name", LogOpts::ON);
    let (src, usb) = (c.d.join("ssd/g"), c.d.join("usb"));
    for (k, name) in ["Save.dat", "save.dat", "other"].iter().enumerate() {
        write(&src.join(name), 100, k as u32);
    }
    let _drive = Drives::with(&usb, IGNORES_CASE);
    let s = c.session().await;
    let (code, why) = copy(&s, 1, &src, &usb.join("g"), gen::JF_MOVE).await;
    if code == 0 {
        assert_ne!(ended(&s, 1).await.0, 1, "the move is done");
    } else {
        assert!(!why.is_empty());
    }
    assert_eq!(names(&src), ["Save.dat", "other", "save.dat"]);
    let r = send(&s, 2, &src, &usb.join("g"), None).await;
    assert!(!matches!(r, Ok((0, _))), "the upload is done");
}

/// `Game.pkg` and `game.pkg` are uploaded at once to such a drive. They shared one part file, and the first one to end was reported as
/// done with parts of the other one in it.
#[tokio::test(flavor = "multi_thread")]
async fn two_uploads_to_one_name_in_other_letters_do_not_mix() {
    let c = console("two-names", LogOpts::ON);
    let (one, two) = (c.d.join("one/Game.pkg"), c.d.join("two/game.pkg"));
    write(&one, LARGE, 1);
    write(&two, LARGE, 2);
    let usb = c.d.join("usb");
    let _drive = Drives::with(&usb, IGNORES_CASE);
    let s = c.session().await;
    let first = Running::start(&s, 1, &one, &usb.join("Game.pkg"), |_| {});
    first.reaches(HALF.unwrap()).await;
    let second = send_once(&s, 2, &two, &usb.join("game.pkg"), None, |_| {}).await;
    assert!(
        matches!(second, Err(SendError::Refused { .. })),
        "{second:?}"
    );
    well(first.go_on().await);
    assert!(std::fs::read(usb.join("game.pkg")).unwrap() == content(LARGE, 1));
}

/// A folder is moved to itself under another spelling: in other letters on a drive that ignores them (with no file numbers to
/// tell, as on a console's exFAT and a Switch), or by the path of a second mount. Each file was written over itself, then
/// the move deleted its source, which was the destination. And `game.ava-part`, copied to `Game`, was cleared away as what an earlier
/// transfer to `Game` had left.
#[tokio::test(flavor = "multi_thread")]
async fn a_folder_is_not_moved_onto_itself_under_another_name() {
    let c = console("itself", LogOpts::ON);
    let s = c.session().await;
    let d = c.d.to_path_buf();
    std::fs::create_dir_all(d.join("user/data")).unwrap();
    std::os::unix::fs::symlink(d.join("user/data"), d.join("data")).unwrap();
    let exfat = IGNORES_CASE | NO_FILE_NUMBERS;
    let switch = exfat | NO_NUMBER;
    let both = gen::JF_MOVE | gen::JF_OVERWRITE;
    for (k, (kind, at, src, dest, flags)) in [
        (exfat, "usb", "usb/games/x", "usb/Games/x", both),
        (switch, "sd", "sd/games/x", "sd/Games/x", both),
        (exfat, "usb", "usb/games/x/f001", "usb/games/x/F001", both),
        (switch, "sd", "sd/games/x/f001", "sd/Games/x/f001", both),
        (SECOND_MOUNT, "data", "data/g", "user/data/g", both),
        (IGNORES_CASE, "usb", "usb/game.ava-part", "usb/Game", 0),
    ]
    .into_iter()
    .enumerate()
    {
        for p in ["games/x", "game.ava-part", "g"] {
            small(&d.join(at).join(p), 9, 1);
        }
        for f in files(&d.join(at)) {
            set_time(&d.join(at).join(f), 1_700_000_000);
        }
        let before = files(&d.join(at));
        let _drive = Drives::with(&d.join(at), kind);
        let job = k as u8 + 1;
        let (code, why) = copy(&s, job, &d.join(src), &d.join(dest), flags).await;
        if code == 0 {
            ended(&s, job).await;
        }
        assert_eq!(files(&d.join(at)), before, "{src} to {dest}: {code} {why}");
    }
}

/// An upload to `Game` was stopped, and somebody deleted the empty `Game` that held its place. A copy to `game`, the same folder on that
/// drive, cleared everything away that had been uploaded.
#[tokio::test(flavor = "multi_thread")]
async fn an_unfinished_upload_is_not_cleared_away_by_another_spelling() {
    let c = console("unfinished-name", LogOpts::OFF);
    let (src, other, usb) = (c.d.join("pc/g"), c.d.join("other"), c.d.join("usb"));
    small(&src, 10, 1);
    write(&src.join("big.bin"), LARGE, 1);
    small(&other, 3, 2);
    let _drive = Drives::with(&usb, IGNORES_CASE);
    let s = c.session().await;
    stopped(send(&s, 1, &src, &usb.join("Game"), half_with(10)).await);
    c.let_go(1).await;
    std::fs::remove_dir(usb.join("game")).unwrap(); // (the drive's own spelling)
    let had = files(&usb);
    for (job, name) in [(2, "Game"), (3, "game")] {
        let r = copy(&s, job, &other, &usb.join(name), 0).await;
        assert_ne!(r.0, 0, "a copy to {name}");
        assert_eq!(files(&usb), had);
    }
    let sent = well(send(&s, 1, &src, &usb.join("Game"), None).await);
    assert!(sent < 2 * MIB as u64, "it started over");
    assert_eq!(wrong(&src, &usb.join("game")), [""; 0]);
}

/// FAT keeps times in steps of two seconds. A folder sent again with "skip what is there" had half of its files sent each time.
#[tokio::test(flavor = "multi_thread")]
async fn what_is_there_is_skipped_on_a_drive_with_two_second_times() {
    let c = console("even-seconds", LogOpts::OFF);
    let (src, usb) = (c.d.join("pc/g"), c.d.join("usb"));
    small(&src, 10, 1);
    for (i, f) in files(&src).iter().enumerate() {
        set_time(&src.join(f), 1_700_000_000 + i as u64);
    }
    let _drive = Drives::with(&usb, EVEN_SECONDS);
    let s = c.session().await;
    for job in 1..=2 {
        let skip = |o: &mut ava1::send::SendOptions| o.policy = gen::POLICY_SKIP_EXISTING;
        let sent = well(send_with(&s, job, &src, &usb.join("g"), None, skip).await);
        assert_eq!(sent == 0, job == 2, "upload {job} sent {sent} bytes");
    }
    assert_eq!(wrong(&src, &usb.join("g")), [""; 0]);
}

/* ---- full ------------------------------------------------------------------------------- */

/// The drive gets full while a copy replaces small files. The file it was at was empty or cut then, and its old content was gone.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_that_fills_the_drive_leaves_no_half_of_a_file() {
    let c = console("half-file", LogOpts::ON);
    let (new, old, root) = (c.d.join("ssd/g"), c.d.join("old"), c.d.join("usb/g"));
    for i in 0..20 {
        for (at, k) in [(&new, 1), (&old, 2), (&root, 2)] {
            write(&at.join(format!("f{i:02}")), 15_000, k);
        }
    }
    let drive = Drives::new();
    drive.room(&c.d.join("usb"), Some(7 * 15_000 + 7000));
    let s = c.session().await;
    assert_eq!(copy(&s, 1, &new, &root, gen::JF_OVERWRITE).await.0, 0);
    let end = ended(&s, 1).await;
    assert_eq!(end.0, 2, "{end:?}");
    c.srv.knob("park_ms", 1);
    until("nothing of it runs any more", || {
        ava1_ctest::c_job_count() == 0
    })
    .await;
    let (not_new, mut neither) = (wrong(&new, &root), wrong(&old, &root));
    neither.retain(|f| not_new.contains(f));
    assert_eq!(neither, [""; 0], "neither the old file nor the new one");
}

/// After a power cut the small files of an upload that had ended are made again from the log, the only good copy. The drive was full in that
/// moment, or there was no memory for a short list: the log was deleted all the same, and the files stayed empty.
#[tokio::test(flavor = "multi_thread")]
async fn the_log_stays_until_its_files_are_whole_again() {
    for no_memory in [false, true] {
        let mut c = console("log-stays", LogOpts::ON);
        let (src, root) = (c.d.join("pc/g"), c.d.join("usb/g"));
        small(&src, 20, 1);
        std::fs::create_dir_all(&root).unwrap();
        let s = c.session().await;
        ava1_ctest::sweep_failures(-1); // they get no further than the log
        well(send(&s, 1, &src, &root, None).await);
        c.srv.stop_data_only();
        ava1_ctest::sweep_failures(0);
        for f in files(&src) {
            std::fs::write(root.join(&f), b"").unwrap(); // the power went
            set_time(&root.join(&f), 1_600_000_000);
        }
        let drive = Drives::new();
        if no_memory {
            unsafe { storm_no_memory(16 * 32, 3) }; // the first room of the list of what is in the log
        } else {
            drive.room(&c.d.join("usb"), Some(4000));
        }
        c.srv.start_data_again();
        c.recovered().await;
        tokio::time::sleep(Duration::from_millis(500)).await; // and it is tried again some times
        if no_memory {
            assert_eq!(unsafe { storm_no_memory_left() }, 0, "nobody needed it");
        } else {
            assert!(c.has_log(1), "the only good copy is gone");
        }
        drop(drive);
        c.settled(1).await;
        assert_eq!(wrong(&src, &root), [""; 0], "no memory: {no_memory}");
    }
}

/// The console's own drive, where the log of an upload is, is full, and the USB drive it goes to has room. "The destination drive is
/// full", said the console, and its user made room on the wrong one.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_drive_is_called_by_its_name() {
    let c = console("which-is-full", LogOpts::ON);
    let (src, usb) = (c.d.join("pc/g"), c.d.join("usb"));
    for i in 0..20 {
        write(&src.join(format!("f{i:02}")), 15_000, i);
    }
    let s = c.session().await;
    for (job, full) in [(1, "jobs"), (2, "usb")] {
        let drive = Drives::with(&usb, OWN_NUMBER);
        drive.room(&c.d.join(full), Some(40_000));
        let r = send(&s, job, &src, &usb.join(format!("g{job}")), None).await;
        assert!(matches!(r, Ok((gen::ERR_NO_SPACE, _))), "{r:?}");
        let why = status(&s, job).await.unwrap().current.unwrap_or_default();
        let named = (
            why.contains("the console's own drive"),
            why.contains("the destination drive"),
        );
        assert_eq!(
            named,
            (full == "jobs", full == "usb"),
            "{full} is full: {why}"
        );
    }
}

/// An upload fails, its drive is full, in the moment in which the console begins the log of its small files. The console crashed: every
/// transfer of every device was gone.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_drive_does_not_crash_the_console() {
    let c = console("crash", LogOpts::ON);
    let list = Manifest {
        entries: vec![entry("big.bin", LARGE as u64), entry("small", 100)],
    };
    let s = c.session().await;
    for job in 1..=5 {
        let drive = Drives::new();
        let usb = c.d.join("usb");
        drive.room(&usb, Some(0));
        let mut up = ByHand::new(&s, job, &usb.join(format!("g{job}")));
        assert_eq!(up.opens().await.status, 0);
        up.lists(&list, None).await;
        up.next::<JobMap>().await;
        drive.slow_at(Call::Sync, &c.job_dir(job), 300);
        let lane = up.lane().await;
        up.record(&lane, 1, 1, &content(100, 1)).await;
        tokio::time::sleep(Duration::from_millis(u64::from(job) * 10)).await;
        up.chunk(&lane, 2, 0, 0, &content(MIB, 1)).await;
        let end: gen::JobDone = up.next().await;
        assert_eq!(end.status, gen::ERR_NO_SPACE);
    }
}

/* ---- slow, or hanging ------------------------------------------------------------------- */

const HANGS: u32 = 4000;
/// It did not wait for that. (Else it takes a few milliseconds.)
const AT_ONCE: Duration = Duration::from_secs(3);

/// An upload into a folder on a hard disk has ended, and the console still makes its small files durable in their places, one by one. One that
/// is gone then is made again from the log, and one that differs was damaged by a power cut. What comes meanwhile, from or to that
/// folder, must not be undone by that.
struct Settling {
    c: Console,
    hdd: PathBuf,
    ssd: PathBuf,
    new: PathBuf,
    _drive: Drives,
}
impl Settling {
    async fn new(tag: &str) -> Settling {
        let log = LogOpts {
            sweep_age_ms: 500,
            ..LogOpts::ON
        };
        let c = console(tag, log);
        let (old, new) = (c.d.join("old"), c.d.join("new"));
        small(&old, 30, 1);
        small(&new, 30, 2);
        for f in files(&old) {
            set_time(&old.join(f), 1_600_000_000);
        }
        let (hdd, ssd) = (c.d.join("hdd/g"), c.d.join("ssd/g"));
        std::fs::create_dir_all(&hdd).unwrap();
        let drive = Drives::new();
        drive.slow(Call::Open, &hdd, 40);
        well(send(&c.session().await, 1, &old, &hdd, None).await);
        let left = ava1_ctest::c_unswept_global();
        assert!(left > 0, "nothing settles any more");
        Settling {
            c,
            hdd,
            ssd,
            new,
            _drive: drive,
        }
    }
    async fn moves(&self, from: &Path, to: &Path, flags: u32) {
        let s = self.c.another_device().await;
        let r = copy_when_free(&s, 2, from, to, gen::JF_MOVE | flags).await;
        assert_eq!(r, (0, String::new()));
        assert_eq!(ended(&s, 2).await, (1, String::new()));
    }
    async fn over(&self) {
        let left = || ava1_ctest::c_unswept_global();
        until("everything has settled", || left() == 0).await;
    }
}

/// The folder is moved to another drive. Its files came back where it had been.
#[tokio::test(flavor = "multi_thread")]
async fn a_folder_that_is_moved_while_it_settles_does_not_come_back() {
    let on = Settling::new("settling-away").await;
    on.moves(&on.hdd, &on.ssd, 0).await;
    on.over().await;
    assert_eq!(files(&on.hdd), [""; 0]);
    assert_eq!(wrong(&on.c.d.join("old"), &on.ssd), [""; 0]);
}

/// Newer versions are moved into the folder. The old ones replaced them, and the source was gone.
#[tokio::test(flavor = "multi_thread")]
async fn files_moved_into_a_folder_that_settles_are_not_replaced() {
    let on = Settling::new("settling-into").await;
    small(&on.ssd, 30, 2);
    on.moves(&on.ssd, &on.hdd, gen::JF_OVERWRITE).await;
    on.over().await;
    assert_eq!(wrong(&on.new, &on.hdd), [""; 0]);
}

/// Another device uploads newer versions. The old ones replaced them, and both uploads had ended as done.
#[tokio::test(flavor = "multi_thread")]
async fn a_newer_upload_to_a_folder_that_settles_is_not_replaced() {
    let on = Settling::new("settling-newer").await;
    let s = on.c.another_device().await;
    well(send(&s, 2, &on.new, &on.hdd, None).await);
    on.over().await;
    assert_eq!(wrong(&on.new, &on.hdd), [""; 0]);
}

/// A drive hangs. Questions of other devices had to wait for it while anybody's upload was listed there, and so had every new upload to
/// another drive when the one there had ended within the last week.
#[tokio::test(flavor = "multi_thread")]
async fn a_drive_that_hangs_is_the_trouble_of_its_users_alone() {
    let c = console("hangs", LogOpts::OFF);
    c.srv.knob("ended_ms", 100);
    let (bad, good) = (c.d.join("bad"), c.d.join("good"));
    std::fs::create_dir_all(&good).unwrap();
    write(&c.d.join("x.bin"), LARGE, 1);
    write(&c.d.join("y.bin"), 1000, 2);
    let (s, other) = (c.session().await, c.another_device().await);
    well(send(&s, 1, &c.d.join("y.bin"), &bad.join("y.bin"), None).await);
    until("it is no longer listed", || ava1_ctest::c_job_count() == 0).await;
    let drive = Drives::new();
    drive.slow(Call::Stat, &bad, HANGS);
    let t = Instant::now();
    well(send(&other, 2, &c.d.join("y.bin"), &good.join("1.bin"), None).await);
    assert!(t.elapsed() < AT_ONCE, "an ended upload's drive was asked");
    drive.slow(Call::Stat, &bad, 0);
    let up = Running::start(&s, 3, &c.d.join("x.bin"), &bad.join("x.bin"), |_| {});
    up.reaches(HALF.unwrap()).await;
    drive.slow(Call::Stat, &bad, HANGS);
    let new = {
        let (s, y, to) = (other.clone(), c.d.join("y.bin"), good.join("2.bin"));
        tokio::spawn(async move { send(&s, 4, &y, &to, None).await })
    };
    let mut longest = Duration::ZERO;
    while !new.is_finished() {
        let t = Instant::now();
        assert!(status(&other, 99).await.is_err());
        longest = longest.max(t.elapsed());
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        longest < AT_ONCE,
        "a question was answered after {longest:?}"
    );
    well(new.await.unwrap());
    drop(drive);
    well(up.go_on().await);
}

/// Whether two folders are one is asked by making a folder there, when the top folders of two drives have the same file number, as they
/// have. It was asked twice for each job of the last week, also those that had ended.
#[tokio::test(flavor = "multi_thread")]
async fn a_drive_is_not_asked_again_for_every_old_copy() {
    let c = console("asked", LogOpts::OFF);
    c.srv.knob("park_ms", 100);
    write(&c.d.join("f.bin"), 1000, 1);
    let drive = Drives::with(&c.d.join("usb0"), OWN_NUMBER);
    drive.mount(&c.d.join("usb1"), OWN_NUMBER);
    let s = c.session().await;
    for job in 1..=20 {
        let to = c.d.join(format!("usb1/f{job}.bin"));
        assert_eq!(copy(&s, job, &c.d.join("f.bin"), &to, 0).await.0, 0);
        assert_eq!(ended(&s, job).await.0, 1);
    }
    until("they are no longer listed", || {
        ava1_ctest::c_job_count() == 0
    })
    .await;
    unsafe { drives_probed() };
    assert_eq!(
        copy(&s, 21, &c.d.join("f.bin"), &c.d.join("usb0/g.bin"), 0)
            .await
            .0,
        0
    );
    assert_eq!(ended(&s, 21).await.0, 1);
    let asked = unsafe { drives_probed() };
    assert!(asked <= 2, "{asked} times");
}

/// An upload's device had been gone for the ten minutes for which the console keeps it open, and its drive hung. The console's housekeeping
/// waited with it: no other transfer that had ended left the table, no dead connection was noticed.
#[tokio::test(flavor = "multi_thread")]
async fn housekeeping_goes_on_while_a_drive_hangs() {
    let c = console("housekeeping", LogOpts::OFF);
    c.srv.knob("park_ms", 200);
    let list = Manifest {
        entries: vec![entry("big.bin", LARGE as u64)],
    };
    let wifi = c.wifi(None).await;
    let s = c.session_over(&wifi.addr.to_string(), 0).await;
    let mut up = ByHand::new(&s, 1, &c.d.join("dest"));
    assert_eq!(up.opens().await.status, 0);
    up.lists(&list, None).await;
    up.next::<JobMap>().await;
    let hangs = SlowWrites::by(HANGS);
    let lane = up.lane().await;
    up.chunk(&lane, 1, 0, 0, &content(MIB, 1)).await;
    let part = part_of(&c.d.join("dest")).join("big.bin");
    until("the write hangs", || part.exists()).await;
    wifi.kill_all();
    let (start, mut last, mut longest) = (Instant::now(), Instant::now(), Duration::ZERO);
    let mut ticks = ava1_ctest::house_ticks();
    while start.elapsed() < Duration::from_millis(u64::from(HANGS)) {
        let n = ava1_ctest::house_ticks();
        if n != ticks {
            (ticks, last) = (n, Instant::now());
        }
        longest = longest.max(last.elapsed());
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    drop(hangs);
    assert!(longest < AT_ONCE, "it stood still for {longest:?}");
    until("the upload has left the table", || {
        ava1_ctest::c_job_count() == 0
    })
    .await;
}

/// A copy that was cut off with the program is started again. First the console cleared away what the old one had left, which takes a drive
/// its time for each file, and every other upload and copy waited behind it.
#[tokio::test(flavor = "multi_thread")]
async fn nobody_waits_while_a_copys_files_are_deleted() {
    let mut c = console("deletes", LogOpts::OFF);
    let (src, data) = (c.d.join("usb/g"), c.d.join("data"));
    for i in 0..250 {
        write(&src.join(format!("f{i:03}")), 20_000, i); // (tiny ones would be copied all at once)
    }
    let (dest, part) = (data.join("g"), part_of(&data.join("g")));
    let drive = Drives::new();
    drive.slow(Call::Open, &src, 8); // it is copied for two seconds
    let s = c.session().await;
    assert_eq!(copy(&s, 1, &src, &dest, 0).await.0, 0);
    copied(&s, 1, 100).await;
    c.restart();
    drive.slow(Call::Open, &src, 0);
    let left = files(&part).len();
    assert!(
        (100..250).contains(&left),
        "{left} files: it was not cut off"
    );
    let s = c.session().await;
    drive.slow(Call::Unlink, &data, 20);
    let anew = {
        let (s, src, dest) = (s.clone(), src.clone(), dest.clone());
        tokio::spawn(async move { copy(&s, 2, &src, &dest, 0).await })
    };
    until("they are being deleted", || files(&part).len() < left).await;
    let r = copy(&s, 3, &src.join("f000"), &c.d.join("else/f000"), 0).await;
    assert_eq!(r, (0, String::new()));
    assert!(!anew.is_finished(), "it waited until they were gone");
    drive.slow(Call::Unlink, &data, 0);
    assert_eq!(anew.await.unwrap(), (0, String::new()));
    assert_eq!(ended(&s, 2).await.0, 1);
    assert_eq!(wrong(&src, &dest), [""; 0]);
}

/// An upload that was left for a week is taken up again in the moment in which the console clears such uploads away. Its files vanished below
/// it: it failed, or ended as done with some of them missing.
#[tokio::test(flavor = "multi_thread")]
async fn an_old_upload_taken_up_during_the_clean_up_loses_nothing() {
    let c = console("clean-up", LogOpts::OFF);
    let (src, dest) = (c.d.join("pc/g"), c.d.join("data/g"));
    small(&src, 100, 1);
    write(&src.join("z.bin"), LARGE, 2);
    let s = c.session().await;
    stopped(send(&s, 1, &src, &dest, half_with(100)).await);
    c.let_go(1).await;
    c.age(1, 8);
    assert_eq!(files(&part_of(&dest)).len(), 101);
    let drive = Drives::new();
    drive.slow(Call::Unlink, &c.d.join("data"), 10);
    let jobs = c.d.join("jobs");
    let gone = std::thread::spawn(move || clean_up(&jobs));
    until("it is being cleared away", || {
        files(&part_of(&dest)).len() < 101
    })
    .await;
    well(send(&s, 1, &src, &dest, None).await);
    assert_eq!(wrong(&src, &dest), [""; 0]);
    gone.join().unwrap();
}

/// A copy ran longer than ended ones are listed (ten minutes), and the drive took a moment to save its end. In that moment the console
/// forgot it: a client that asked every quarter of a second was told that there was no such copy, after the last byte.
#[tokio::test(flavor = "multi_thread")]
async fn a_long_copy_is_still_listed_when_it_has_ended() {
    let c = console("long-copy", LogOpts::OFF);
    c.srv.knob("park_ms", 1500);
    let src = c.d.join("usb/g");
    small(&src, 20, 1);
    let drive = Drives::new();
    drive.slow(Call::Open, &src, 90); // it runs for 1.8 s
    drive.slow_at(Call::Sync, &c.job_dir(1).join("journal"), 400);
    let s = c.session().await;
    assert_eq!(copy(&s, 1, &src, &c.d.join("data/g"), 0).await.0, 0);
    assert_eq!(ended(&s, 1).await, (1, String::new()));
    let (t, n) = (Instant::now(), ava1_ctest::house_ticks());
    until("housekeeping has looked at it", || {
        ava1_ctest::house_ticks() >= n + 2
    })
    .await;
    let st = status(&s, 1).await.map(|st| st.state);
    if t.elapsed() < Duration::from_secs(1) {
        // (else its time may be over)
        assert_eq!(st, Ok(Some(1)));
    }
}

/// The space of a large file is taken, which needs minutes on a slow drive. The other workers waited for it too, nobody saved the small
/// files meanwhile, and the sender heard nothing.
#[test]
fn a_job_says_that_it_goes_on_while_a_file_gets_its_space() {
    let d = dir("long-space");
    std::fs::create_dir_all(d.join("dest")).unwrap();
    let (one, big) = (content(100, 1), content(4 * BLOCK, 2));
    let list = Manifest {
        entries: vec![entry("big.bin", big.len() as u64), entry("small", 100)],
    };
    let drive = Drives::new();
    drive.slow(Call::Alloc, &d.join("dest"), HANGS);
    let job = CApplyJob::begin(&d.join("jobs"), &d.join("dest"), 0, &list, 0);
    job.record(1, &one, hash(&one));
    let t = Instant::now();
    blocks(&job, 0, &big, 0..4);
    let said = says();
    wait_for("it says that it goes on", &job, || says() >= said + 3);
    let waited = t.elapsed();
    drop(drive);
    job.root(0, hash(&big));
    assert_eq!(job.wait(MS as u32), 0, "{}", job.events());
    assert!(waited < AT_ONCE, "only when the file had its space");
}

/// Its user cancels an upload and discards it at once. On a slow drive its threads were still ending, and the console said that
/// another transfer was writing there: it was the cancelled one itself.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_upload_can_be_discarded_at_once_on_a_slow_drive() {
    let c = console("discard-at-once", LogOpts::OFF);
    let (src, dest) = (c.d.join("pc/g"), c.d.join("data/g"));
    write(&src.join("z.bin"), LARGE, 2);
    let drive = Drives::new();
    drive.slow(Call::Sync, &c.d.join("data"), 400);
    let s = c.session().await;
    for job in 1..=3u8 {
        let up = Running::start(&s, job, &src, &dest, |_| {});
        while up
            .progress
            .bytes_sent
            .load(std::sync::atomic::Ordering::Relaxed)
            == 0
        {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        tokio::time::sleep(Duration::from_millis(50)).await; // it is at the drive
        assert_eq!(cancel(&s, job).await, 0);
        let r = ava1::parked::discard(&s, [job; 16]).await;
        assert!(r.is_ok(), "upload {job}: {r:?}");
        assert!(!c.job_dir(job).exists());
    }
}

/* ---- without memory --------------------------------------------------------------------- */

/// For a moment the console has no memory for the list of files of an upload that is taken up again. It took that for a broken list, deleted
/// all that had been uploaded, and the upload began anew.
#[tokio::test(flavor = "multi_thread")]
async fn a_moment_without_memory_does_not_start_an_upload_over() {
    let mut c = console("no-memory", LogOpts::OFF);
    let (src, dest) = (c.d.join("pc/g"), c.d.join("data/g"));
    small(&src, 50, 1);
    write(&src.join("z.bin"), LARGE, 2);
    let s = c.session().await;
    stopped(send(&s, 1, &src, &dest, half_with(50)).await);
    c.restart();
    let _off = Drives::new();
    let n = std::fs::metadata(c.job_dir(1).join("manifest"))
        .unwrap()
        .len();
    unsafe { storm_no_memory(n as usize, 1) };
    let s = c.session().await;
    let sent = well(send(&s, 1, &src, &dest, None).await);
    assert_eq!(unsafe { storm_no_memory_left() }, 0, "nobody needed it");
    assert!(sent < 2 * MIB as u64, "it started over: {sent} bytes");
    assert_eq!(wrong(&src, &dest), [""; 0]);
}

/* ---- safe on the drive ------------------------------------------------------------------ */

/// The console says that a file is done when it is sure to be there after a power cut, and that takes a sync of its folder. None came
/// when the run before had renamed the file and not got further, nor when its part file had been deleted and was made anew.
#[test]
fn a_file_is_done_when_its_folder_is_synced_too() {
    let big = content(3 * BLOCK + 9, 7);
    let list = Manifest {
        entries: vec![entry("big.bin", big.len() as u64)],
    };
    const EIO: i32 = 5;
    let _off = Drives::new();
    for made_anew in [false, true] {
        let d = dir("folder-sync");
        let dest = d.join("dest");
        if !made_anew {
            write(&dest.join("big.bin"), 100, 1); // it is replaced: its folder is there
        }
        let r = CRecv::open(&d.join("jobs"), &dest, 0, gen::POLICY_REPLACE, 0);
        r.manifest(&list);
        r.wait_event("map status=0", MS);
        if made_anew {
            let part = part_of(&dest);
            blocks(&r, 0, &big, 0..3);
            r.wait_event("durable", MS);
            let r = r.restart(0);
            r.manifest(&list);
            r.wait_event("map status=0", MS);
            std::fs::remove_file(part.join("big.bin")).unwrap();
            blocks(&r, 0, &big, 3..4);
            r.root(0, hash(&big));
            r.wait_event("retry 0", MS);
            unsafe { drives_watch(cstr(&part).as_ptr()) };
            blocks(&r, 0, &big, 0..4);
            r.root(0, hash(&big));
            assert_eq!(r.wait(MS as u32), 0, "{}", r.events());
        } else {
            r.fault_fsync(Some(2), 1, EIO); // that of the folder
            blocks(&r, 0, &big, 0..4);
            r.root(0, hash(&big));
            assert_eq!(r.wait(MS as u32), i32::from(gen::ERR_IO), "{}", r.events());
            unsafe { drives_watch(cstr(&dest).as_ptr()) };
            let r = r.restart(0);
            r.manifest(&list);
            assert_eq!(r.wait(MS as u32), 0, "{}", r.events());
        }
        assert!(unsafe { drives_synced() } > 0, "made anew: {made_anew}");
        assert!(std::fs::read(dest.join("big.bin")).unwrap() == big);
    }
}
