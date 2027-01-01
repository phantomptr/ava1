#![cfg(unix)]
//! Copies and moves on the C node itself, and what runs beside them: a move deletes its source only when every byte of it is safe
//! somewhere else, a copy that was cancelled leaves nothing and does not come back, and one job does not wait for another one.
mod common;
#[path = "common/console.rs"]
mod console;

use std::path::Path;
use std::time::{Duration, Instant};

use ava1::gen::{self, JobMap, JobOpenAck, ManifestEnd, ManifestPage};
use ava1::manifest::Manifest;
use ava1::send::SendError;
use ava1::wire::FrameMessage;
use ava1_ctest::LogOpts;
use console::*;

// The C server is a process-wide singleton: run this binary with `--test-threads=1`.

const DONE: u8 = 1;
const FAILED: u8 = 2;

fn console(tag: &str) -> Console {
    let log = LogOpts {
        recover_every_ms: 100,
        ..LogOpts::ON
    };
    Console::with(tag, log, 0)
}

/// `n` small files in some folders, each of the version `k`.
fn small(at: &Path, n: u32, k: u32) {
    for i in 0..n {
        write(
            &at.join(format!("d{}/f{i:03}", i % 7)),
            300 + i as usize,
            k * 1000 + i,
        );
    }
}

/// Forty files that are copied one after the other for two seconds, not all at once as tiny ones are.
fn steady(c: &Console, at: &Path) {
    for i in 0..40 {
        write(&at.join(format!("d{}/f{i:02}", i % 7)), 200_000, i);
    }
    c.srv.knob("read_gap_ms", 50);
}

/* ---- the source of a copy or move ------------------------------------------------------- */

/// What a transfer left unfinished, `g.ava-part`, is copied or moved to its name, `g`. That is where a copy writes until it is whole: it
/// cleared its own source away first, and everything was gone.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_of_unfinished_files_to_their_own_name_is_refused() {
    let c = console("own-name");
    let s = c.session().await;
    let (folder, file) = (c.d.join("data/g"), c.d.join("data/disc.pkg"));
    small(&part_of(&folder), 20, 1);
    write(&part_of(&file), 3 * MIB, 2);
    let before = files(&c.d.join("data"));
    for (job, dest, flags) in [
        (1, &folder, 0),
        (2, &folder, gen::JF_MOVE),
        (3, &file, gen::JF_MOVE),
    ] {
        let (code, why) = copy(&s, job, &part_of(dest), dest, flags).await;
        if code == 0 {
            ended(&s, job).await;
        }
        assert_eq!(
            files(&c.d.join("data")),
            before,
            "copy {job}: ({code}) {why:?}"
        );
        assert_ne!(code, 0);
        assert!(!why.is_empty(), "refused without a word");
    }
}

/// The USB drive is pulled out while files are moved to it. Its mount point is an empty folder then: the move went on below that, said
/// that it was done, and deleted the source, with most files on no drive that anybody would look at.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_whose_drive_is_pulled_out_is_not_done() {
    for (job, there) in [(1, false), (2, true)] {
        // With a log the node waits ten seconds for such a drive: one of the two is without.
        let log = if there { LogOpts::OFF } else { LogOpts::ON };
        let c = Console::with("move-pulled", log, 0);
        let s = c.session().await;
        let d = c.d.join(format!("{job}"));
        let (src, kept, usb) = (d.join("ssd/g"), d.join("kept"), d.join("usb"));
        steady(&c, &src);
        steady(&c, &kept);
        std::fs::create_dir_all(if there { usb.join("g") } else { usb.clone() }).unwrap();
        let flags = gen::JF_MOVE | if there { gen::JF_OVERWRITE } else { 0 };
        let r = copy(&s, job, &src, &usb.join("g"), flags).await;
        assert_eq!(r, (0, String::new()));
        copied(&s, job, 4).await;
        std::fs::rename(&usb, d.join("unplugged")).unwrap();
        std::fs::create_dir(&usb).unwrap();
        c.srv.knob("read_gap_ms", 0);
        let end = ended(&s, job).await;
        assert_eq!(end.0, FAILED, "{end:?}");
        assert_eq!(wrong(&kept, &src), [""; 0], "gone from the source");
        assert_eq!(files(&usb), [""; 0], "below the mount point");
    }
}

/// A program saves a file again while a folder is moved, with the size and in the second it had. The move deleted it though it had copied
/// the version before; and where it had seen the change and left the file, it took it when it was started again.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_leaves_a_source_file_that_was_saved_again() {
    let c = console("saved-again");
    let (src, dest) = (c.d.join("usb/g"), c.d.join("data/g"));
    small(&src, 3, 1);
    let file = src.join("d0/f000");
    let was = std::fs::metadata(&file).unwrap().modified().unwrap();
    let size = std::fs::metadata(&file).unwrap().len() as usize;
    let s = c.session().await;
    c.srv.knob("copy_delete_delay_ms", 700);
    assert_eq!(copy(&s, 1, &src, &dest, gen::JF_MOVE).await.0, 0);
    until("everything is copied", || c.srv.copy_delete_active()).await;
    write(&file, size, 99);
    let f = std::fs::File::options().write(true).open(&file).unwrap();
    f.set_modified(was).unwrap();
    let end = ended(&s, 1).await;
    c.srv.knob("copy_delete_delay_ms", 0);
    assert!(file.exists(), "the last version is nowhere: {end:?}");
    assert_eq!(end.0, FAILED, "{end:?}");
    assert_eq!(copy_when_free(&s, 1, &src, &dest, gen::JF_MOVE).await.0, 0);
    let end = ended(&s, 1).await;
    let moved = std::fs::read(dest.join("d0/f000")).unwrap() == content(size, 99);
    assert!(
        file.exists() || moved,
        "the last version is nowhere: {end:?}"
    );
}

/// A move ends when its source is gone. The console stopped between the last copied byte and that: asked after its start it said "done",
/// so nobody started the move again, and the source stayed. And one that had really ended was an error when its client, back after more
/// than ten minutes, started it once more to be sure: its source could not be read.
#[tokio::test(flavor = "multi_thread")]
async fn a_move_is_done_once_its_source_is_gone_and_stays_done() {
    let mut c = console("move-end");
    let (src, dest, kept) = (c.d.join("usb/g"), c.d.join("data/g"), c.d.join("kept"));
    small(&src, 30, 1);
    small(&kept, 30, 1);
    let s = c.session().await;
    c.srv.knob("copy_crash_before_delete", 1);
    assert_eq!(copy(&s, 1, &src, &dest, gen::JF_MOVE).await.0, 0);
    until("everything is copied", || c.srv.copy_delete_active()).await;
    c.restart();
    let s = c.session().await;
    let r = status(&s, 1).await;
    assert_eq!(
        r.err(),
        Some(gen::ERR_UNKNOWN_JOB),
        "and its source is there"
    );
    assert_eq!(
        copy(&s, 1, &src, &dest, gen::JF_MOVE).await,
        (0, String::new())
    );
    assert_eq!(ended(&s, 1).await, (DONE, String::new()));
    assert!(!src.exists());
    ava1_ctest::c_reap_far(); // more than ten minutes later
    assert_eq!(status(&s, 1).await.map(|st| st.state), Ok(Some(DONE)));
    let r = copy_when_free(&s, 1, &src, &dest, gen::JF_MOVE).await;
    assert_eq!(r, (0, String::new()), "the same move again");
    assert_eq!(ended(&s, 1).await.0, DONE);
    assert_eq!(wrong(&kept, &dest), [""; 0]);
}

/// Nodes of some versions left a `param.json.ava-hold` beside the param.json of a game. In a copy the real param.json waits under that
/// very name until the end, so both were written to one file, and the copy had the wrong one for its param.json.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_with_the_name_of_one_that_waits_is_copied_as_it_is() {
    let c = console("name-held");
    let s = c.session().await;
    let src = c.d.join("usb/g");
    small(&src, 5, 1);
    write(&src.join("sce_sys/param.json"), 200, 7);
    write(&src.join("sce_sys/param.json.ava-hold"), 200, 8);
    for (job, flags) in [(1, 0), (2, gen::JF_OVERWRITE)] {
        let dest = c.d.join(format!("data/{job}"));
        if flags != 0 {
            write(&dest.join("sce_sys/param.json"), 100, 6);
        }
        assert_eq!(copy(&s, job, &src, &dest, flags).await.0, 0);
        assert_eq!(ended(&s, job).await, (DONE, String::new()));
        assert_eq!(wrong(&src, &dest), [""; 0], "copy {job}");
    }
}

/* ---- one after another ------------------------------------------------------------------ */

/// Copies that failed kept the descriptors of their large files for the ten minutes for which they are listed: after two or three of them
/// every large file on the console, in copies and uploads of all devices, waited for that at 0 B/s.
#[tokio::test(flavor = "multi_thread")]
async fn copies_that_failed_give_their_descriptors_back() {
    let c = console("failed-many");
    let src = c.d.join("usb/g");
    for i in 0..4 {
        write(&src.join(format!("big{i}.bin")), 2 * MIB, i);
    }
    let s = c.session().await;
    c.srv.knob("fd_budget", 32); // a small host
    c.srv.fault_prealloc(Some(3)); // no room for the last file
    for job in 1..=6 {
        let dest = c.d.join(format!("data/{job}"));
        let there = job % 2 == 0;
        if there {
            std::fs::create_dir_all(&dest).unwrap();
        }
        let flags = if there { gen::JF_OVERWRITE } else { 0 };
        assert_eq!(copy(&s, job, &src, &dest, flags).await.0, 0);
        assert_eq!(ended(&s, job).await.0, FAILED);
    }
    c.srv.fault_prealloc(None);
    let dest = c.d.join("data/last");
    assert_eq!(copy(&s, 7, &src, &dest, 0).await.0, 0);
    let end = tokio::time::timeout(Duration::from_secs(30), ended(&s, 7)).await;
    c.srv.knob("fd_budget", 0);
    assert_eq!(end.expect("it stands still").0, DONE);
    assert_eq!(wrong(&src, &dest), [""; 0]);
}

/// A finished copy is listed for ten minutes. After 32 files, copied one by one, the list was full, and every further copy and every upload
/// of every device was refused as busy.
#[tokio::test(flavor = "multi_thread")]
async fn a_pick_of_many_files_can_be_copied_one_by_one() {
    let c = console("pick");
    small(&c.d.join("usb"), 36, 1);
    let s = c.session().await;
    for (k, f) in files(&c.d.join("usb")).iter().enumerate() {
        let (job, src, dest) = (
            k as u8 + 1,
            c.d.join("usb").join(f),
            c.d.join("data").join(f),
        );
        let r = copy(&s, job, &src, &dest, gen::JF_SINGLE_FILE).await;
        assert_eq!(r, (0, String::new()), "file {}", k + 1);
        assert_eq!(ended(&s, job).await.0, DONE);
    }
    let (one, up) = (c.d.join("usb/d0/f000"), c.d.join("up"));
    well(send_once(&s, 99, &one, &up, None, |_| {}).await);
}

/// An upload to a place had ended, and its folder was deleted. A copy to that place, cancelled, then left all it had written, as if that
/// belonged to the upload, and the same copy was refused from then on. So was one after a copy that was cut off with the program.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_to_a_place_where_an_upload_ended_leaves_nothing_either() {
    let mut c = console("place-ended");
    let (src, dest) = (c.d.join("usb/g"), c.d.join("data/g"));
    steady(&c, &src);
    let s = c.session().await;
    well(send(&s, 1, &src, &dest, None).await);
    c.settled(1).await;
    std::fs::remove_dir_all(&dest).unwrap();
    assert_eq!(copy(&s, 2, &src, &dest, 0).await.0, 0);
    copied(&s, 2, 4).await;
    assert_eq!(cancel(&s, 2).await, 0);
    until("nothing of it is left", || {
        !part_of(&dest).exists() && !dest.exists()
    })
    .await;
    assert_eq!(
        copy_when_free(&s, 3, &src, &dest, 0).await,
        (0, String::new())
    );
    copied(&s, 3, 4).await;
    c.restart();
    assert!(
        part_of(&dest).exists() && dest.exists(),
        "it was not cut off"
    );
    let s = c.session().await;
    assert_eq!(
        copy_when_free(&s, 4, &src, &dest, 0).await,
        (0, String::new())
    );
    assert_eq!(ended(&s, 4).await, (DONE, String::new()));
    assert_eq!(wrong(&src, &dest), [""; 0]);
    assert!(!part_of(&dest).exists());
}

/// A copy into a folder that was there was cut off when it had just made its part files, each with its file's whole size, and had noted
/// nothing of them yet. Taken up again and cancelled, it left them for good.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_copy_that_was_cut_off_before_leaves_no_part_files() {
    let mut c = console("cut-parts");
    let (src, dest) = (c.d.join("usb/g"), c.d.join("data/g"));
    for i in 0..4 {
        write(&src.join(format!("big{i}.bin")), 2 * MIB, i);
    }
    write(&dest.join("mine.txt"), 10, 9);
    let parts = || {
        names(&dest)
            .iter()
            .filter(|n| n.ends_with(".ava-part"))
            .count()
    };
    let slow = SlowWrites::by(300);
    let s = c.session().await;
    assert_eq!(copy(&s, 1, &src, &dest, gen::JF_OVERWRITE).await.0, 0);
    until("it has part files", || parts() >= 2).await;
    c.srv.stop_data_only();
    // The power went in its first moment: the journal has its first record, which is there before anything is written.
    let journal = c.job_dir(1).join("journal");
    let b = std::fs::read(&journal).unwrap();
    let first = 8 + 8 + u32::from_le_bytes(b[8..12].try_into().unwrap()) as usize;
    std::fs::write(&journal, &b[..first]).unwrap();
    assert!(parts() >= 2);
    c.srv.start_data_again();
    let s = c.session().await;
    assert_eq!(copy(&s, 1, &src, &dest, gen::JF_OVERWRITE).await.0, 0);
    assert_eq!(cancel(&s, 1).await, 0);
    drop(slow);
    c.let_go(1).await;
    assert_eq!(names(&dest), ["mine.txt"]);
}

/* ---- beside each other ------------------------------------------------------------------ */

/// `g.ava-part` of an upload that runs is a folder like any other to whoever looks. A move of it was let in: it took the upload's files
/// away, and both failed.
#[tokio::test(flavor = "multi_thread")]
async fn the_unfinished_folder_of_a_running_upload_cannot_be_moved_away() {
    let c = console("part-moved");
    let (src, dest) = (c.d.join("pc/g"), c.d.join("data/g"));
    small(&src, 30, 1);
    write(&src.join("big.bin"), LARGE, 2);
    let s = c.session().await;
    let up = Running::start(&s, 1, &src, &dest, |_| {});
    up.reaches(half_with(30).unwrap()).await;
    let r = copy(
        &s,
        2,
        &part_of(&dest),
        &c.d.join("data/other"),
        gen::JF_MOVE,
    )
    .await;
    assert_eq!(r.0, gen::ERR_BUSY, "{}", r.1);
    well(up.go_on().await);
    assert_eq!(wrong(&src, &dest), [""; 0]);
}

extern "C" {
    /// 1 when a source is being listed.
    static mut ava1_copy_test_walk_active: i32;
}

/// The connection drops while the source of a copy is listed, and the client starts it again, as it may: the same copy is listed twice. Its
/// user cancels it once the first one runs; the second listing ended, found no such copy, and began it once more.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_copy_does_not_begin_again() {
    let c = console("cancel-twice");
    let (src, dest) = (c.d.join("usb/g"), c.d.join("data/g"));
    small(&src, 100, 1);
    let s = c.session().await;
    let start = || {
        let (s, src, dest) = (s.clone(), src.clone(), dest.clone());
        tokio::spawn(async move { copy(&s, 1, &src, &dest, gen::JF_MOVE).await })
    };
    c.srv.knob("read_gap_ms", 50);
    c.srv.knob("copy_walk_delay_ms", 1500); // a big folder on a slow drive
    let first = start();
    until("the source is listed", || c.srv.copy_walk_active()).await;
    unsafe { ava1_copy_test_walk_active = 0 };
    c.srv.knob("copy_walk_delay_ms", 2500);
    let second = start();
    until("it is listed twice", || c.srv.copy_walk_active()).await;
    assert_eq!(first.await.unwrap().0, 0);
    assert_eq!(cancel(&s, 1).await, 0);
    let r = second.await.unwrap();
    c.srv.knob("copy_walk_delay_ms", 0);
    c.srv.knob("read_gap_ms", 0);
    assert_eq!(r.0, gen::ERR_CANCELLED, "{}", r.1);
    c.let_go(1).await;
    assert_eq!(files(&src).len(), 100);
    assert!(!dest.exists() && !part_of(&dest).exists());
}

/// Two stopped uploads hold all the memory for uploads, and a write of one of them hangs on its drive. The next upload, to another drive, needs
/// that memory: the console let the first one go and waited for its threads, with every other upload and copy behind it.
#[tokio::test(flavor = "multi_thread")]
async fn an_upload_to_a_drive_that_hangs_holds_up_nobody_else() {
    const HANGS: Duration = Duration::from_secs(4);
    let c = console("hung-write");
    let list = Manifest {
        entries: vec![entry("big.bin", 20 * MIB as u64)],
    };
    let wifi = c.wifi(None).await;
    let s = c.session_over(&wifi.addr.to_string(), 0).await;
    let mut ups = [1, 2].map(|job| ByHand::new(&s, job, &c.d.join(format!("to{job}"))));
    assert_eq!(ups[0].opens().await.status, 0);
    ups[0].lists(&list, None).await;
    ups[0].next::<JobMap>().await;
    assert_eq!(ups[1].opens().await.status, 0);
    let slow = SlowWrites::by(HANGS.as_millis() as u32);
    let lane = ups[0].lane().await;
    ups[0].chunk(&lane, 1, 0, 0, &content(MIB, 1)).await;
    until("the write hangs", || {
        part_of(&c.d.join("to1")).join("big.bin").exists()
    })
    .await;
    let over = Instant::now() + HANGS;
    wifi.kill_all();
    until("both are parked", || {
        c.srv.job_attached([1; 16]) == 0 && c.srv.job_attached([2; 16]) == 0
    })
    .await;
    let s = c.another_device().await;
    let mut third = ByHand::new(&s, 3, &c.d.join("to3"));
    let mut fourth = ByHand::new(&s, 4, Path::new("/../nowhere")); // refused for its path, whatever else is the matter
    third.link.control.send(&third.open).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let in_time = Instant::now() + Duration::from_secs(1) < over; // (on a very slow computer this shows nothing)
    assert_eq!(fourth.opens().await.status, gen::ERR_PATH);
    let waited = Instant::now() >= over;
    drop(slow);
    assert!(!in_time || !waited, "the answer came when the drive did");
    let a: JobOpenAck = third.next().await;
    assert!(a.status == 0 || a.status == gen::ERR_BUSY, "{a:?}");
}

/// The list of files of a download could go out before the answer to its JobOpen, and a receiver drops what comes before that: the download
/// stood still for ten minutes.
#[tokio::test(flavor = "multi_thread")]
async fn the_list_of_a_download_comes_after_the_answer() {
    ava1_ctest::c_set_read_allowed(true);
    let c = console("list-after");
    let src = c.d.join("src");
    for i in 0..600 {
        write(&src.join(format!("{i:03}-{}", "x".repeat(200))), 1, i); // long names: a list of several pages
    }
    let s = c.session().await;
    for (job, ms) in [(1, 0), (2, 30), (3, 100)] {
        c.srv.knob("ack_delay_ms", ms);
        let mut down = ByHand::new(&s, job, &src);
        down.open.kind = gen::JOB_DOWNLOAD;
        down.open.credit = Some(8 << 20);
        down.open.run = Some(7);
        down.link.control.send(&down.open).await.unwrap();
        let first = [ManifestPage::TYPE, ManifestEnd::TYPE, JobOpenAck::TYPE];
        let first = down.next_of(&first).await;
        assert_eq!(first.ty, JobOpenAck::TYPE, "{ms} ms until the answer");
        down.next::<ManifestEnd>().await;
        down.cancels().await;
    }
    c.srv.knob("ack_delay_ms", 0);
}

/// A copy that is refused says why, in words; some came without any. And a name that is too long was "busy, try again", for ever.
#[tokio::test(flavor = "multi_thread")]
async fn a_refusal_says_why() {
    let c = console("words");
    let src = c.d.join("usb/g");
    small(&src, 100, 1);
    let s = c.session().await;
    c.srv.knob("read_gap_ms", 50);
    assert_eq!(copy(&s, 1, &src, &c.d.join("data/g"), 0).await.0, 0);
    let busy = copy(&s, 2, &src, &c.d.join("data/g"), 0).await;
    c.srv.knob("read_gap_ms", 0);
    let gone = copy(&s, 3, &c.d.join("usb/none"), &c.d.join("data/x"), 0).await;
    std::os::unix::fs::symlink("nowhere", src.join("dangling")).unwrap();
    let unlisted = copy(&s, 4, &src, &c.d.join("data/y"), 0).await;
    assert_eq!(
        (busy.0, gone.0, unlisted.0),
        (gen::ERR_BUSY, gen::ERR_PATH, gen::ERR_IO)
    );
    for r in [busy, gone, unlisted] {
        assert!(!r.1.is_empty(), "{r:?}");
    }
    for (job, n) in [(5, 300), (6, 250)] {
        let long = c.d.join("x".repeat(n)); // the second one is too long with ".ava-part" behind it
        let r = send_once(&s, job, &c.d.join("usb/g/d0"), &long, None, |_| {}).await;
        let busy = matches!(
            r,
            Err(SendError::Refused {
                status: gen::ERR_BUSY,
                ..
            })
        );
        assert!(
            !busy && !matches!(r, Ok((0, _))),
            "a name of {n} bytes: {r:?}"
        );
    }
}
