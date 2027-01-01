#![cfg(unix)]
//! Uploads to the C node that are stopped, taken up again, doubled or cut off, and what else happens at their place
//! meanwhile: what is reported as done is there with every byte right, and what belongs to somebody else stays his.
mod common;
#[path = "common/console.rs"]
mod console;

use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use ava1::gen::{self, Credit, Durable, JobDone, JobMap, JobOpenAck, Received, Status};
use ava1::manifest::Manifest;
use ava1::send::SendError;
use ava1::wire::FrameMessage;
use ava1_ctest::{c_b3_group_cv, CApplyJob, CRecv, LogOpts};
use common::dir;
use console::*;

// The C server is a process-wide singleton: run this binary with `--test-threads=1`.

/* ---- two uploads to one new folder ------------------------------------------------------ */

/// What happens at one place, `games/g`, which is no folder yet. Upload A brings one version of a game there and upload B
/// another one, with the same names and sizes but one.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Step {
    /// A is stopped on its way; it has all its files, and its last step fails; it goes through.
    AStops,
    AFails,
    A,
    /// The same for B.
    BStops,
    BFails,
    B,
    /// The user deletes `g.ava-part`, or `g`, by hand.
    PartGone,
    FolderGone,
    /// A's source has one more file.
    Grows,
    /// The program on the console is started anew.
    Restart,
}
use Step::*;

/// The two versions have the same names and sizes, and other bytes and times; each has one file of its own.
fn version(d: &Path, k: u32) {
    let at = 1_700_000_000 + u64::from(k) * 86_400;
    for i in 0..6 {
        write(
            &d.join(format!("a/s{i}.bin")),
            2000 + i * 10,
            k * 100 + i as u32,
        );
    }
    write(&d.join(format!("a/only{k}.bin")), 1500, k);
    write(&d.join("big.bin"), LARGE, k);
    for f in files(d) {
        set_time(&d.join(f), at);
    }
}

/// Plays `steps` at a place of its own, the `no`th on this console, and says what went wrong; None when one of them had
/// nothing to do.
async fn play(c: &mut Console, no: u8, steps: &[Step]) -> Option<Vec<String>> {
    let mut s = c.session().await;
    let w = c.d.join(format!("h{no}"));
    let (one, two, root) = (w.join("v1"), w.join("v2"), w.join("games/g"));
    version(&one, 1);
    version(&two, 2);
    std::fs::create_dir_all(w.join("games")).unwrap();
    let (a, b) = (2 * no + 1, 2 * no + 2);
    let mut bad = Vec::new();
    // What `g` holds for certain: the version that ended there last, as long as nobody has touched it.
    let mut whole: Option<&PathBuf> = None;
    // (ended once, the other one has written there since): its files count as they are then, if they are there (SPEC.md §13.4).
    let mut ended = [(false, false); 2];
    for (k, &step) in steps.iter().enumerate() {
        let at = format!("step {k}, {step:?}");
        match step {
            AStops | AFails | A | BStops | BFails | B => {
                let me = usize::from(matches!(step, BStops | BFails | B));
                let (job, src) = [(a, &one), (b, &two)][me];
                let stop = if matches!(step, AStops | BStops) {
                    HALF
                } else {
                    None
                };
                let r = {
                    let _fails = matches!(step, AFails | BFails).then(NoRename::on);
                    send(&s, job, src, &root, stop).await
                };
                let refused =
                    matches!(r, Err(SendError::Refused { .. }) | Ok((gen::ERR_EXISTS, _)));
                if !refused {
                    ended[1 - me].1 = ended[1 - me].0;
                }
                match &r {
                    Ok((0, _)) => {
                        let mut x = wrong(src, &root);
                        if ended[me] == (true, true) {
                            x.retain(|f| !root.join(f).exists());
                        } else {
                            ended[me] = (true, false);
                        }
                        if !x.is_empty() {
                            bad.push(format!(
                                "{at}: it ended as done, and these files are wrong: {x:?}"
                            ));
                        }
                        whole = Some(src);
                    }
                    Err(SendError::Cancelled) => whole = None, // some of its files may be in place
                    Ok((gen::ERR_IO, _)) if matches!(step, AFails | BFails) => whole = None,
                    _ if refused => {
                        let taken = matches!(&r, Err(SendError::Refused { message, .. }) if message.starts_with(TAKEN));
                        let exists = matches!(
                            r,
                            Ok((gen::ERR_EXISTS, _))
                                | Err(SendError::Refused {
                                    status: gen::ERR_EXISTS,
                                    ..
                                })
                        );
                        if taken {
                            let other = [b, a][me];
                            if !unfinished(&s).await.iter().any(|p| p.job_id[0] == other) {
                                bad.push(format!("{at}: {r:?}, and there is no other one"));
                            }
                        } else if !exists || files(&root).is_empty() {
                            bad.push(format!("{at}: {r:?}"));
                        }
                        // And it has changed nothing in a folder that was finished.
                        if let Some(v) =
                            whole.filter(|v| **v != one || !steps[..k].contains(&Grows))
                        {
                            let x = wrong(v, &root);
                            if !x.is_empty() {
                                bad.push(format!("{at}: {r:?}, and it changed {x:?}"));
                            }
                        }
                    }
                    _ => bad.push(format!("{at}: {r:?}")),
                }
                if matches!(r, Err(SendError::Cancelled)) {
                    c.let_go(job).await;
                }
            }
            PartGone | FolderGone => {
                for job in [a, b] {
                    c.settled(job).await; // or what is deleted now would come back out of its log
                }
                let p = if step == PartGone {
                    part_of(&root)
                } else {
                    root.clone()
                };
                if std::fs::remove_dir_all(p).is_err() {
                    return None;
                }
                if step == FolderGone {
                    whole = None;
                    ended.iter_mut().for_each(|e| e.1 = false); // what comes there now is new
                }
            }
            Grows => {
                let f = one.join("a/added.bin");
                if f.exists() {
                    return None;
                }
                write(&f, 5000, 9);
            }
            Restart => {
                if k > 0 && steps[k - 1] == Restart {
                    return None;
                }
                c.restart();
                s = c.session().await;
            }
        }
        if !bad.is_empty() {
            break;
        }
    }
    // What is unfinished is given up: nothing of it stays.
    for job in [a, b] {
        let t = Instant::now();
        while let Err(e) = ava1::parked::discard(&s, [job; 16]).await {
            match e {
                ava1::Ava1Error::Refused {
                    code: gen::ERR_UNKNOWN_JOB,
                    ..
                } => break,
                ava1::Ava1Error::Refused {
                    code: gen::ERR_BUSY,
                    ..
                } if t.elapsed() < LONG => tokio::time::sleep(Duration::from_millis(10)).await,
                e => {
                    bad.push(format!("discard: {e}"));
                    break;
                }
            }
        }
    }
    if part_of(&root).exists() && bad.is_empty() {
        bad.push(format!("left behind: {:?}", files(&part_of(&root))));
    }
    let _ = std::fs::remove_dir_all(&w);
    Some(bad)
}

/// As an application's own settings, but what waits in a log is looked at ten times a second, not every ten seconds.
fn console(tag: &str) -> Console {
    let log = LogOpts {
        recover_every_ms: 100,
        ..LogOpts::ON
    };
    Console::with(tag, log, 0)
}

async fn histories(tag: &str, all: &[&[Step]]) {
    let mut c = console(tag);
    for (no, steps) in all.iter().enumerate() {
        let bad = play(&mut c, no as u8, steps).await;
        let bad = bad.expect("a step had nothing to do");
        assert!(bad.is_empty(), "{steps:?}: {bad:?}");
    }
}

/// The first version of a game is stopped on its way, the next one is sent to the same place and ends well, and the user
/// deletes what is left beside it. The first one, taken up again, found files with its names in the game's folder, counted
/// them as its own and ended as done: a mix of both versions. The same when it had had all its files but for the last
/// step, and when its source had changed since.
#[tokio::test(flavor = "multi_thread")]
async fn a_stopped_upload_does_not_take_another_ones_folder_for_its_own() {
    histories(
        "two-folder",
        &[
            &[AStops, B, PartGone, A],
            &[AFails, B, PartGone, A],
            &[AFails, B, PartGone, Grows, A],
        ],
    )
    .await;
}

/// An upload ended and its folder was deleted since. Sent again, it counted the files in `g.ava-part` as its own, though another
/// upload had left them there: nothing was sent, and it ended as done. Or it was stopped, and its user cleared away by hand what it had
/// left and sent the next version, which stopped too: the first one went on from its journal among the other one's files.
#[tokio::test(flavor = "multi_thread")]
async fn an_upload_sent_again_does_not_take_what_another_one_left_for_its_own() {
    histories(
        "two-part",
        &[
            &[A, FolderGone, BStops, Restart, FolderGone, A],
            &[AStops, PartGone, FolderGone, BStops, A],
        ],
    )
    .await;
}

/// A game is sent, deleted on the console and sent again. That second upload could not go on after a pause or a restart:
/// "an unfinished upload still has files there", for a week, and there was none that one could discard.
#[tokio::test(flavor = "multi_thread")]
async fn an_upload_to_a_place_where_another_one_ended_goes_on_after_a_pause() {
    histories(
        "two-pause",
        &[
            &[A, FolderGone, BStops, B],
            &[A, FolderGone, BStops, Restart, B],
        ],
    )
    .await;
}

/* ---- what is another one's -------------------------------------------------------------- */

/// A week after an upload has ended the clean-up collects its record. It took what has the upload's names by then for what
/// that one had left: the unfinished files of the next upload to the same place, a game's param.json that the next update held
/// back (which then ended as done with the old one), and a folder that the user had emptied.
#[tokio::test(flavor = "multi_thread")]
async fn the_clean_up_of_an_upload_that_ended_leaves_everything_else_alone() {
    let mut c = console("clean-ended");
    let d = c.d.to_path_buf();
    let (v1, v2, game) = (d.join("v1"), d.join("v2"), d.join("games/g"));
    for (v, k) in [(&v1, 1), (&v2, 2)] {
        version(v, k);
        write(&v.join("sce_sys/param.json"), 100 + k as usize, k);
    }
    std::fs::create_dir_all(&game).unwrap(); // the game is there, and these are updates
    write(&d.join("letter/hello.txt"), 500, 3);
    let (inbox, disc) = (d.join("inbox"), d.join("disc.pkg"));
    let s = c.session().await;
    // Three uploads end: an update, whose small files settle behind its end, a folder and a single file.
    well(send(&s, 1, &v1, &game, None).await);
    well(send(&s, 2, &d.join("letter"), &inbox, None).await);
    well(send(&s, 3, &v1.join("big.bin"), &disc, None).await);
    for job in 1..=3 {
        c.settled(job).await;
    }
    // Then the next update is stopped on its way, and so is another version of the file. The user empties the folder.
    stopped(send(&s, 4, &v2, &game, half_with(8)).await);
    stopped(send(&s, 5, &v2.join("big.bin"), &disc, HALF).await);
    std::fs::remove_file(inbox.join("hello.txt")).unwrap();
    for job in [4, 5] {
        c.let_go(job).await;
        c.settled(job).await;
    }
    c.restart(); // as a console does in a week
    (1..=3).for_each(|job| c.age(job, 8));
    assert_eq!(c.clean_up(), 3, "the records of the three that ended");
    for p in [
        "games/g/big.bin.ava-part",
        "games/g/sce_sys/param.json.ava-hold",
        "disc.pkg.ava-part",
        "inbox",
    ] {
        assert!(d.join(p).exists(), "{p} is gone");
    }
    // Both go on where they were, and the game gets its new param.json.
    let s = c.session().await;
    for (job, src, root) in [(4, &v2, &game), (5, &v2.join("big.bin"), &disc)] {
        let sent = well(send(&s, job, src, root, None).await);
        assert!(sent < LARGE as u64, "upload {job} started over: {sent}");
    }
    assert_eq!(wrong(&v2, &game), [""; 0]);
}

/// The list of unfinished uploads that an application shows is a moment old. Its user discards one in it, which has ended
/// since, or whose file is being sent again as a new upload: the running one lost its unfinished file, and failed.
#[tokio::test(flavor = "multi_thread")]
async fn a_discard_of_an_old_upload_leaves_the_running_one_alone() {
    let c = console("discard-old");
    let (one, two) = (c.d.join("v1.pkg"), c.d.join("v2.pkg"));
    write(&one, LARGE, 1);
    write(&two, LARGE, 2);
    let s = c.session().await;
    for (job, stop) in [(1, HALF), (3, None)] {
        let root = c.d.join(format!("to/{job}.pkg"));
        let first = send(&s, job, &one, &root, stop).await;
        assert_eq!(first.is_ok(), stop.is_none(), "{first:?}");
        let next = Running::start(&s, job + 1, &two, &root, |_| {});
        next.reaches(HALF.unwrap()).await;
        let r = ava1::parked::discard(&s, [job; 16]).await;
        assert!(part_of(&root).exists(), "it deleted the file ({r:?})");
        well(next.go_on().await);
        assert!(std::fs::read(&root).unwrap() == std::fs::read(&two).unwrap());
    }
}

/* ---- a drive that is not connected ------------------------------------------------------ */

/// Uploads to a USB drive are stopped, and the drive is pulled out. Its empty mount point looks like a folder whose files
/// somebody has deleted: an upload taken up again forgot all it had and went on below the mount point; a discard and the
/// clean-up forgot what is on the drive; and the small files of one that had ended, which a power cut had damaged, were made again
/// below the mount point, and the log with the only good copy deleted.
#[tokio::test(flavor = "multi_thread")]
async fn what_is_on_a_drive_that_is_away_waits_for_it() {
    let mut c = console("drive-away");
    let d = c.d.to_path_buf();
    version(&d.join("v1"), 1);
    write(&d.join("small/a.txt"), 3000, 7);
    write(&d.join("small/b.txt"), 4000, 8);
    let usb = Usb::at(&d.join("mnt/usb0"));
    let at = d.join("mnt/usb0");
    std::fs::create_dir_all(at.join("there")).unwrap();
    std::fs::create_dir_all(at.join("ended")).unwrap();
    // A new folder, one that was there, a file and the whole of the drive.
    let src = [
        d.join("v1"),
        d.join("v1"),
        d.join("v1/big.bin"),
        d.join("v1"),
    ];
    let roots = [
        at.join("new"),
        at.join("there"),
        at.join("disc.pkg"),
        at.clone(),
    ];
    let s = c.session().await;
    for (k, root) in roots.iter().enumerate() {
        let small = if src[k].is_dir() { 7 } else { 0 };
        stopped(send(&s, k as u8 + 1, &src[k], root, half_with(small)).await);
        c.let_go(k as u8 + 1).await;
    }
    ava1_ctest::sweep_failures(-1); // its small files get no further than the log
    well(send(&s, 9, &d.join("small"), &at.join("ended"), None).await);
    c.srv.stop_data_only();
    ava1_ctest::sweep_failures(0);
    assert!(c.has_log(9), "nothing is left to settle");
    write(&at.join("ended/b.txt"), 0, 0); // the power went
    usb.unplug();
    c.srv.start_data_again();
    c.recovered().await;
    let s = c.session().await;
    for (k, root) in roots.iter().enumerate() {
        let job = k as u8 + 1;
        let r = send(&s, job, &src[k], root, None).await;
        let away = matches!(
            r,
            Err(SendError::Refused {
                status: gen::ERR_IO,
                ..
            })
        );
        assert!(away, "upload {job}, without the drive: {r:?}");
        let r = ava1::parked::discard(&s, [job; 16]).await;
        assert!(r.is_err(), "discard {job} forgot what is on the drive");
        c.age(job, 8);
    }
    assert_eq!(c.clean_up(), 0, "records of files on the drive are gone");
    assert_eq!(usb.below_the_mount_point(), [""; 0]);
    assert!(c.has_log(9), "the only good copy is gone");
    usb.plug_in();
    c.settled(9).await;
    assert_eq!(wrong(&d.join("small"), &at.join("ended")), [""; 0]);
    for (k, root) in roots.iter().enumerate() {
        let sent = well(send(&s, k as u8 + 1, &src[k], root, None).await);
        assert!(sent < 2 * MIB as u64, "upload {} started over", k + 1);
        if src[k].is_dir() {
            assert_eq!(wrong(&src[k], root), [""; 0]);
        } else {
            assert!(std::fs::read(&src[k]).unwrap() == std::fs::read(root).unwrap());
        }
    }
}

extern "C" {
    fn geteuid() -> u32;
}

/// The same where nobody may write to the mount point, and the console does not know it for one: the attempt without the drive
/// failed, and had forgotten all progress before it did.
#[tokio::test(flavor = "multi_thread")]
async fn an_attempt_that_cannot_write_forgets_no_progress() {
    use std::os::unix::fs::PermissionsExt;
    if unsafe { geteuid() } == 0 {
        return; // root writes everywhere
    }
    let mut c = console("drive-readonly");
    let d = c.d.to_path_buf();
    version(&d.join("v1"), 1);
    let (at, away) = (d.join("usb0"), d.join("unplugged"));
    std::fs::create_dir(&at).unwrap();
    let mode = |m| std::fs::set_permissions(&at, std::fs::Permissions::from_mode(m)).unwrap();
    let src = [d.join("v1"), d.join("v1/big.bin")];
    let roots = [at.join("game"), at.join("disc.pkg")];
    let s = c.session().await;
    for k in 0..2 {
        let small = if src[k].is_dir() { 7 } else { 0 };
        stopped(send(&s, k as u8 + 1, &src[k], &roots[k], half_with(small)).await);
        c.let_go(k as u8 + 1).await;
        c.settled(k as u8 + 1).await;
    }
    std::fs::rename(&at, &away).unwrap();
    std::fs::create_dir(&at).unwrap();
    mode(0o555);
    c.restart();
    let s = c.session().await;
    for k in 0..2 {
        let r = send(&s, k as u8 + 1, &src[k], &roots[k], None).await;
        assert!(!matches!(r, Ok((0, _))), "upload {} ended well", k + 1);
    }
    mode(0o755);
    std::fs::remove_dir(&at).unwrap();
    std::fs::rename(&away, &at).unwrap();
    for k in 0..2 {
        let sent = well(send(&s, k as u8 + 1, &src[k], &roots[k], None).await);
        assert!(
            sent < 2 * MIB as u64,
            "upload {} started over: {sent}",
            k + 1
        );
    }
    assert_eq!(wrong(&src[0], &roots[0]), [""; 0]);
}

/* ---- sessions and runs of one job ------------------------------------------------------- */

/// An upload is stopped while its data is still on the way, a file is taken out of its source, and it is started again at once:
/// every later file has the number of the one before it now. What came late was taken for the new run's: files with the
/// content of their neighbours, and the upload ended as done.
#[tokio::test(flavor = "multi_thread")]
async fn data_of_an_earlier_run_is_not_taken_for_the_next_one() {
    let c = console("earlier-run");
    let s = c.session().await;
    let root = c.d.join("dest");
    let (one, two, three) = ([1u8; 1000], [2u8; 1000], [3u8; 1000]);
    let list = |names: &[&str]| Manifest {
        entries: names.iter().map(|n| entry(n, 1000)).collect(),
    };
    let mut up = ByHand::new(&s, 1, &root);
    assert_eq!(up.opens().await.status, 0);
    up.lists(&list(&["one", "two", "three"]), Some(1)).await;
    assert_eq!(up.next::<JobMap>().await.status, 0);
    up.cancels().await;
    assert_eq!(up.opens_when_free().await.status, 0);
    up.lists(&list(&["two", "three"]), Some(100)).await;
    assert_eq!(up.next::<JobMap>().await.status, 0);
    let lane = up.lane().await;
    for (seq, id, data) in [(7, 0, one), (8, 1, two), (100, 0, two), (101, 1, three)] {
        up.record(&lane, seq, id, &data).await; // 7 and 8 are late: "one" and "two" of the first list
    }
    assert_eq!(up.next::<JobDone>().await.status, 0);
    assert!(std::fs::read(root.join("two")).unwrap() == two, "two");
    assert!(std::fs::read(root.join("three")).unwrap() == three, "three");
}

/// The connection is lost while the console looks at what it has, and the next session's list has one file more. The answer to
/// the first list went to that session, which took it for its own: "all is there", and the new file was never sent.
#[tokio::test(flavor = "multi_thread")]
async fn a_session_gets_the_answer_to_its_own_list() {
    let c = console("own-answer");
    let (src, root) = (c.d.join("src"), c.d.join("there"));
    write(&src.join("z.txt"), 3000, 1);
    write(&root.join("z.txt"), 3000, 1);
    for d in [&src, &root] {
        set_time(&d.join("z.txt"), 1_700_000_000);
    }
    c.srv.set_map_delay_ms(1500); // the answer is ready, and takes its time
    let skip = |o: &mut ava1::send::SendOptions| o.policy = gen::POLICY_SKIP_EXISTING;
    let wifi = c.wifi(None).await;
    let s = c.session_over(&wifi.addr.to_string(), 0).await;
    let up = Running::start(&s, 1, &src, &root, skip);
    let journal = c.job_dir(1).join("journal");
    until("the console has the list", || journal.exists()).await;
    wifi.kill_all();
    assert!(matches!(up.end().await, Err(SendError::Disconnected(_))));
    write(&src.join("a.txt"), 4000, 2);
    let s = c.session().await;
    let r = send_with(&s, 1, &src, &root, None, skip).await;
    c.srv.set_map_delay_ms(0);
    well(r);
    assert_eq!(wrong(&src, &root), [""; 0]);
}

/// An application starts its node anew after the network went away in the middle of an upload. The reader that still waited for
/// the rest of a frame gave its bytes back after the count of them had been set to zero: from then on "too much data in flight"
/// was the answer to every upload, until the program ended.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_started_anew_while_data_arrives_takes_uploads() {
    let mut c = Console::start("frame-restart", LogOpts::ON, 0, 1500);
    let src = c.d.join("src");
    version(&src, 1);
    let wifi = c.wifi(Some(3 << 20)).await;
    let s = c.session_over(&wifi.addr.to_string(), 0).await;
    let up = Running::start(&s, 1, &src, &c.d.join("one"), |_| {});
    up.may_go_on();
    let sent = || up.progress.bytes_sent.load(Ordering::Relaxed);
    until("the small files are there", || sent() > 0).await;
    tokio::time::sleep(Duration::from_millis(200)).await; // the first piece of the large one takes a second
    wifi.blackhole(true);
    tokio::time::sleep(Duration::from_millis(200)).await;
    c.restart();
    until("the old reader is gone", || c.srv.conns() == 0).await;
    let s = c.session().await;
    let r = Running::start(&s, 2, &src, &c.d.join("two"), |_| {});
    r.may_go_on();
    let r = tokio::time::timeout(Duration::from_secs(20), r.end()).await;
    well(r.expect("nothing is taken any more"));
}

/// Two sessions of a device follow each other while the drive is slow. What the console gave back for data of the first went to
/// the second before the answer to its JobOpen; a sender drops what comes before that, and its window stayed as much smaller.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_session_gets_its_whole_window_with_the_answer_and_after_it() {
    const WINDOW: u64 = 64 << 20;
    let c = console("window");
    let root = c.d.join("dest");
    let list = Manifest {
        entries: vec![entry("big.bin", 40 * MIB as u64)],
    };
    let piece = vec![7u8; MIB];
    let wifi = c.wifi(None).await;
    let over = wifi.addr.to_string();
    let slow = SlowWrites::by(300); // four at a time
    {
        let s = c.session_over(&over, 0).await;
        let mut up = ByHand::new(&s, 1, &root);
        assert_eq!(up.opens().await.credit, WINDOW);
        up.lists(&list, None).await;
        up.next::<JobMap>().await;
        let lane = up.lane().await;
        for k in 0..32 {
            up.chunk(&lane, k, 0, u64::from(k) << 20, &piece).await;
        }
        for _ in 0..32 {
            up.next::<Received>().await;
        }
        wifi.kill_all();
    }
    c.srv.knob("ack_delay_ms", 900); // each answer waits this long after the session has the job
    until("the first session is over", || {
        c.srv.job_attached([1; 16]) == 0
    })
    .await;
    {
        let s = c.session_over(&over, 0).await;
        let up = ByHand::new(&s, 1, &root);
        up.link.control.send(&up.open).await.unwrap();
        until("the second has the job", || {
            c.srv.job_attached([1; 16]) == 1
        })
        .await;
        wifi.kill_all(); // it never hears the answer
    }
    tokio::time::sleep(Duration::from_millis(400)).await;
    let s = c.session().await;
    let mut up = ByHand::new(&s, 1, &root);
    up.link.control.send(&up.open).await.unwrap();
    let first = up.next_of(&[Credit::TYPE, JobOpenAck::TYPE]).await;
    drop(slow);
    c.srv.knob("ack_delay_ms", 0);
    assert_eq!(first.ty, JobOpenAck::TYPE, "credit came before the answer");
    let answer: JobOpenAck = first.decode().unwrap();
    assert_eq!(answer.status, 0, "{:?}", answer.message);
    let mut window = answer.credit;
    while window < WINDOW {
        window += up.next::<Credit>().await.bytes;
    }
    assert_eq!(window, WINDOW, "more than the console takes");
}

/// The application that opened an upload hangs, or its task is dropped, before the list of files is sent, and its session lives
/// on. Two of those held all the memory for uploads: every other one was refused as long as that session lasted.
#[tokio::test(flavor = "multi_thread")]
async fn an_upload_whose_list_never_comes_gives_its_memory_back() {
    let c = console("no-list");
    c.srv.knob("progress_ms", 400);
    let s = c.session().await;
    let mut ups = [1, 2, 3].map(|job| ByHand::new(&s, job, &c.d.join(format!("to{job}"))));
    assert_eq!(ups[0].opens().await.status, 0);
    assert_eq!(ups[1].opens().await.status, 0);
    let third = ups[2].opens_when_free().await;
    assert_eq!(third.status, 0, "{:?}", third.message);
}

/// A file with nothing in it, as large as no test could read, which is cut off however the test ends.
struct Huge(PathBuf);
impl Huge {
    const SIZE: u64 = 256 << 30;
    fn at(p: PathBuf) -> Huge {
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        let f = std::fs::File::create(&p).unwrap();
        f.set_len(Huge::SIZE).unwrap();
        Huge(p)
    }
}
impl Drop for Huge {
    fn drop(&mut self) {
        let _ = std::fs::File::create(&self.0);
    }
}

/// Under the verify policy the console reads the files it has to their end before it answers. It said nothing meanwhile, and after
/// ten minutes of silence a sender gives up; and after a cancel it read on: the destination stayed busy, and the node could not
/// be stopped, for a quarter of an hour with a big file.
#[tokio::test(flavor = "multi_thread")]
async fn a_long_check_says_that_it_goes_on_and_ends_when_it_is_cancelled() {
    let mut c = console("long-check");
    let root = c.d.join("there");
    let _huge = Huge::at(root.join("disc.iso"));
    let mut disc = entry("disc.iso", Huge::SIZE);
    disc.root = Some([9; 32]);
    let list = Manifest {
        entries: vec![disc],
    };
    let s = c.session().await;
    let mut up = ByHand::new(&s, 1, &root);
    up.open.policy = gen::POLICY_VERIFY;
    assert_eq!(up.opens().await.status, 0);
    up.lists(&list, None).await;
    for k in 0..4 {
        let f = up.next_of(&[Status::TYPE, JobMap::TYPE]).await;
        assert_eq!(f.ty, Status::TYPE, "message {k}: the check is over?");
    }
    up.cancels().await;
    let again = up.opens_when_free().await;
    assert_eq!(again.status, 0, "after the cancel: {:?}", again.message);
    up.lists(&list, None).await;
    up.next::<Status>().await;
    let stop = Instant::now();
    c.restart();
    assert!(
        stop.elapsed() < LONG / 2,
        "stopping took {:?}",
        stop.elapsed()
    );
}

/// An upload with many small files is stopped and goes on. Before it was answered, each of those was made durable in its place,
/// one sync after the other, and every other upload and copy on the console waited for that; senders gave up after 30 s.
#[tokio::test(flavor = "multi_thread")]
async fn a_resume_with_many_files_to_settle_holds_up_nobody() {
    let log = LogOpts {
        sweep_age_ms: 600_000,
        recover_every_ms: 600_000,
        ..LogOpts::ON
    };
    let c = Console::with("settle-open", log, 0);
    let (src, other) = (c.d.join("src"), c.d.join("other"));
    for i in 0..200 {
        write(&src.join(format!("a/s{i:03}.bin")), 300, i);
    }
    write(&src.join("big.bin"), LARGE, 7);
    write(&other.join("x.txt"), 300, 8);
    let s = c.session().await;
    stopped(send(&s, 1, &src, &c.d.join("dest"), half_with(200)).await);
    c.let_go(1).await;
    assert!(c.has_log(1), "its small files have settled");
    c.srv.knob("sweep_delay_ms", 300); // a slow drive
    let up = Running::start(&s, 1, &src, &c.d.join("dest"), |_| {});
    tokio::time::sleep(Duration::from_millis(200)).await;
    let s2 = c.another_device().await;
    let r = send(&s2, 2, &other, &c.d.join("elsewhere"), None).await;
    let waits = c.has_log(1);
    c.srv.knob("sweep_delay_ms", 0);
    well(r);
    assert!(
        waits,
        "another device's upload waited until all files of this one had settled"
    );
    well(up.go_on().await);
}

/* ---- uploads that fail ------------------------------------------------------------------ */

/// While a new folder is uploaded, something is put at its place: the upload ends with "the files are in .ava-part". It could not go on
/// once the place was free, was in no list of unfinished uploads, and after a week the clean-up deleted its files.
#[tokio::test(flavor = "multi_thread")]
async fn an_upload_whose_place_was_taken_goes_on_once_it_is_free() {
    let mut c = console("place-taken");
    let (src, root) = (c.d.join("src"), c.d.join("dest"));
    version(&src, 1);
    let s = c.session().await;
    let up = Running::start(&s, 1, &src, &root, |_| {});
    up.reaches(HALF.unwrap()).await;
    write(&root.join("scanner.db"), 100, 2);
    let r = up.go_on().await;
    assert!(matches!(r, Ok((gen::ERR_EXISTS, _))), "{r:?}");
    assert_eq!(wrong(&src, &part_of(&root)), [""; 0], "what it was told");
    c.restart();
    let s = c.session().await;
    let list: Vec<u8> = unfinished(&s).await.iter().map(|p| p.job_id[0]).collect();
    assert_eq!(list, [1], "the unfinished uploads");
    c.age(1, 8);
    assert_eq!(c.clean_up(), 0);
    assert_eq!(wrong(&src, &part_of(&root)), [""; 0], "a week later");
    std::fs::remove_dir_all(&root).unwrap();
    assert_eq!(well(send(&s, 1, &src, &root, None).await), 0, "sent again");
    assert_eq!(wrong(&src, &root), [""; 0]);
}

/// Right after an upload had failed its user could not discard it: for ten seconds "the upload is running" was the answer.
#[tokio::test(flavor = "multi_thread")]
async fn an_upload_that_failed_can_be_discarded_at_once() {
    let c = console("discard-failed");
    c.srv.knob("ended_ms", 600_000); // how long an ended upload stays in the console's table
    let (src, root) = (c.d.join("src"), c.d.join("there"));
    write(&src.join("x.bin"), 20_000, 1);
    std::fs::create_dir_all(root.join("x.bin/in-the-way")).unwrap(); // a folder where the file must go
    let s = c.session().await;
    let r = send(&s, 1, &src, &root, None).await;
    assert!(matches!(r, Ok((gen::ERR_IO, _))), "{r:?}");
    assert_eq!(unfinished(&s).await.len(), 1);
    let t = Instant::now();
    while let Err(e) = ava1::parked::discard(&s, [1; 16]).await {
        assert!(t.elapsed() < LONG / 2, "{e}"); // (a moment: the answer to its sender is on its way)
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(!c.job_dir(1).exists());
}

/// A power cut leaves the journal of an unfinished upload empty. The upload was "busy, try again" from then on, for good; and as
/// its small files still waited in a log, each copy of other folders on the console began 20 seconds later and every move was refused.
#[tokio::test(flavor = "multi_thread")]
async fn a_journal_lost_in_a_power_cut_stops_nothing() {
    let log = LogOpts {
        sweep_age_ms: 600_000,
        recover_every_ms: 600_000,
        ..LogOpts::ON
    };
    let mut c = Console::with("lost-journal", log, 0);
    let d = c.d.to_path_buf();
    let (src, root) = (d.join("src"), d.join("dest"));
    version(&src, 1);
    write(&d.join("usb/a/f.bin"), 5000, 2);
    write(&d.join("usb/b/f.bin"), 5000, 3);
    let s = c.session().await;
    stopped(send(&s, 1, &src, &root, half_with(7)).await);
    c.let_go(1).await;
    c.srv.stop_data_only();
    assert!(c.has_log(1));
    std::fs::write(c.job_dir(1).join("journal"), b"").unwrap();
    c.srv.start_data_again();
    let s = c.session().await;
    let t = Instant::now();
    let r = copy(&s, 2, &d.join("usb/a"), &d.join("a"), 0).await;
    assert_eq!(r, (0, String::new()));
    assert!(t.elapsed() < Duration::from_secs(12), "{:?}", t.elapsed());
    let r = copy(&s, 3, &d.join("usb/b"), &d.join("b"), gen::JF_MOVE).await;
    assert_eq!(r, (0, String::new()));
    well(send(&s, 1, &src, &root, None).await);
    assert_eq!(wrong(&src, &root), [""; 0]);
}

/* ---- names ------------------------------------------------------------------------------ */

/// A list that names a file twice ended as done with one of the two, and a move then deleted both sources.
#[tokio::test(flavor = "multi_thread")]
async fn a_list_that_names_a_file_twice_is_refused() {
    let c = console("named-twice");
    let s = c.session().await;
    let mut up = ByHand::new(&s, 1, &c.d.join("dest"));
    assert_eq!(up.opens().await.status, 0);
    let list = Manifest {
        entries: vec![entry("save.dat", 5), entry("save.dat", 6)],
    };
    up.lists(&list, None).await;
    let map: JobMap = up.next().await;
    assert_eq!(map.status, gen::ERR_PATH, "{:?}", map.message);
}

/// An update of a game is stopped. Its new param.json waits beside the old one under another name, `param.json.ava-hold`, for the end.
/// Somebody deletes that odd file: the update went on, took the old param.json for the new one and ended as done with it. Or the update is
/// discarded, or the file leaves the source before it goes on: the odd file stayed for good, and a copy of that game got it as its
/// param.json.
#[tokio::test(flavor = "multi_thread")]
async fn a_param_json_that_waits_for_the_end_is_neither_lost_nor_left() {
    let c = console("held");
    let s = c.session().await;
    for (job, fate) in [(1, "deleted"), (2, "discarded"), (3, "left the source")] {
        let (src, game) = (
            c.d.join(format!("src{job}")),
            c.d.join(format!("game{job}")),
        );
        let json = Path::new("sce_sys/param.json");
        version(&src, 2);
        write(&src.join(json), 120, 2);
        write(&game.join(json), 100, 1);
        set_time(&game.join(json), 1_600_000_000);
        stopped(send(&s, job, &src, &game, half_with(8)).await);
        c.let_go(job).await;
        c.settled(job).await;
        let waits = game.join("sce_sys/param.json.ava-hold");
        assert!(waits.exists());
        match fate {
            "deleted" => std::fs::remove_file(&waits).unwrap(),
            "discarded" => ava1::parked::discard(&s, [job; 16]).await.unwrap(),
            _ => std::fs::remove_file(src.join(json)).unwrap(),
        }
        if fate != "discarded" {
            well(send(&s, job, &src, &game, None).await);
            assert_eq!(wrong(&src, &game), [""; 0], "{fate}");
        }
        assert_eq!(names(&game.join("sce_sys")), ["param.json"], "{fate}");
        let version = if fate == "deleted" {
            content(120, 2)
        } else {
            content(100, 1)
        };
        assert!(std::fs::read(game.join(json)).unwrap() == version, "{fate}");
    }
}

/* ---- the files themselves --------------------------------------------------------------- */

extern "C" {
    fn ava1_test_recv_set_flags(flags: u32);
    fn ava1_test_rb_corrupt(n: i32, at: u64);
    fn ava1_test_rb_corrupt_left() -> i32;
    fn ava1_test_apply_done_bytes() -> u64;
    fn ava1_test_apply_grow_journal(n: u32) -> i32;
    fn ava1_test_hold_batch_synced(on: i32);
    fn ava1_test_batch_synced_held() -> u32;
    fn ava1_test_apply_chunk_cvs(
        id: u32,
        off: u64,
        d: *const u8,
        len: usize,
        cvs: *const u8,
        n: usize,
    ) -> i32;
}

fn with_hash(path: &str, d: &[u8]) -> ava1::manifest::Entry {
    let mut e = entry(path, d.len() as u64);
    e.root = Some(hash(d));
    e
}

/// A file of the source changed and has the size and the time it had: a program put the time back, or the source knows none. Only its
/// hash in the list tells. An upload that went on kept the old one as finished, also when it was told to check; and when the console
/// could not write its journal in that moment, the attempt after that did.
#[test]
fn a_file_that_changed_at_its_old_size_and_time_is_sent_again() {
    let (old, new, other) = ([1u8; 3000], [2u8; 3000], [3u8; 3000]);
    let list = |a: &[u8]| Manifest {
        entries: vec![with_hash("a", a), with_hash("b", &other)],
    };
    assert_eq!(
        list(&old).hash(),
        list(&new).hash(),
        "the lists differ elsewhere"
    );
    for (flags, stuck) in [(0, false), (gen::JF_REVERIFY, false), (0, true)] {
        let d = dir("changed-alike");
        let r = CRecv::open(&d.join("jobs"), &d.join("dest"), 0, gen::POLICY_VERIFY, 0);
        r.manifest(&list(&old));
        r.wait_event("map status=0", MS);
        r.record(0, &old, hash(&old));
        r.wait_event("durable files=0+1", MS);
        unsafe { ava1_test_recv_set_flags(flags) };
        let mut r = r.restart(0);
        if stuck {
            let in_the_way = d.join("jobs").join("07".repeat(16)).join("journal.tmp");
            std::fs::create_dir(&in_the_way).unwrap();
            r.manifest(&list(&new));
            r.wait_event("map status=12", MS); // ERR_IO: the journal could not be written
            std::fs::remove_dir(&in_the_way).unwrap();
            r = r.restart(0);
        }
        r.manifest(&list(&new));
        let map = r.wait_event("map status=0", MS);
        assert!(!map.contains("done=0+1"), "flags {flags}, {stuck}: {map}");
        r.record(0, &new, hash(&new));
        r.record(1, &other, hash(&other));
        assert_eq!(r.wait(MS as u32), 0, "{}", r.events());
        assert!(
            std::fs::read(d.join("dest/a")).unwrap() == new,
            "the old one"
        );
    }
}

/// An upload is taken up again, and its unfinished file is deleted once the console has said what it has of it. The next piece made the
/// file anew, and the upload ended as done, with zeros where the earlier pieces had been.
#[test]
fn an_unfinished_file_that_is_gone_is_asked_for_from_its_start() {
    let d = dir("part-gone");
    std::fs::create_dir_all(d.join("dest")).unwrap();
    let big = content(4 * BLOCK + 77, 4);
    let list = Manifest {
        entries: vec![entry("big.bin", big.len() as u64)],
    };
    let r = CRecv::open(&d.join("jobs"), &d.join("dest"), 0, gen::POLICY_REPLACE, 0);
    r.manifest(&list);
    r.wait_event("map status=0", MS);
    blocks(&r, 0, &big, 0..2);
    r.wait_event("durable", MS);
    let r = r.restart(0);
    r.manifest(&list);
    let map = r.wait_event("map status=0", MS);
    assert!(map.contains("partial=1"), "{map}");
    std::fs::remove_file(d.join("dest/big.bin.ava-part")).unwrap();
    blocks(&r, 0, &big, 2..5);
    r.root(0, hash(&big));
    wait_for("an answer", &r, || {
        ["retry 0", "done "].iter().any(|k| r.events().contains(k))
    });
    if r.events().contains("retry 0") {
        blocks(&r, 0, &big, 0..5);
        r.root(0, hash(&big));
    }
    assert_eq!(r.wait(MS as u32), 0, "{}", r.events());
    assert!(
        std::fs::read(d.join("dest/big.bin")).unwrap() == big,
        "holes"
    );
}

/// The console reads a file back and finds it damaged on the drive: three times over, and the upload fails; or once, and then it is
/// stopped. Its user switches the reading back off and tries again. The journal still called every byte durable, and the upload ended
/// as done with the bytes that were known to be wrong.
#[test]
fn bytes_found_wrong_on_the_drive_are_not_kept_by_the_next_try() {
    let big = content(3 * BLOCK + 5, 3);
    let list = Manifest {
        entries: vec![entry("big.bin", big.len() as u64)],
    };
    for stopped in [false, true] {
        let d = dir("read-back-bad");
        std::fs::create_dir_all(d.join("dest")).unwrap();
        let (jobs, dest) = (d.join("jobs"), d.join("dest"));
        let r = CRecv::open(&jobs, &dest, gen::JF_READBACK, gen::POLICY_REPLACE, 0);
        r.manifest(&list);
        r.wait_event("map status=0", MS);
        unsafe { ava1_test_rb_corrupt(if stopped { 1 } else { 1000 }, 5) };
        let saved = |blocks_: std::ops::Range<usize>| {
            let before = r.events().matches("durable").count();
            blocks(&r, 0, &big, blocks_);
            events(&r, "durable", before + 1);
        };
        // The damaged block goes in a batch of its own: a resume looks at the last batch only.
        if stopped {
            saved(0..1);
            let found = || unsafe { ava1_test_rb_corrupt_left() } == 0;
            wait_for("the damaged block is read back", &r, found);
            saved(1..3);
        } else {
            for round in 1..=3 {
                saved(0..1);
                blocks(&r, 0, &big, 1..4);
                r.root(0, hash(&big));
                if round < 3 {
                    events(&r, "retry 0 1", round);
                }
            }
            assert_eq!(
                r.wait(MS as u32),
                i32::from(gen::ERR_VERIFY),
                "{}",
                r.events()
            );
        }
        unsafe {
            ava1_test_rb_corrupt(0, 0);
            ava1_test_recv_set_flags(0);
        }
        let r = r.restart(0);
        r.manifest(&list);
        let map = r.wait_event("map status=0", MS);
        let from = match (map.contains("partial=1"), stopped) {
            (false, _) => 0, // as it should be: from the start
            (true, true) => 3,
            (true, false) => 4,
        };
        blocks(&r, 0, &big, from..4);
        r.root(0, hash(&big));
        assert_eq!(r.wait(MS as u32), 0, "{}", r.events());
        assert!(
            std::fs::read(d.join("dest/big.bin")).unwrap() == big,
            "stopped: {stopped}"
        );
    }
}

/* ---- work that takes long --------------------------------------------------------------- */

/// One file takes long to finish (it is read back from its first byte, minutes for a big one). Once the journal had grown past 2 MiB
/// the job waited for that before it wrote it anew: nothing was saved or reported, the sender gave up after ten minutes, and the next
/// run stood still again. In a folder of very many files such a wait never ended.
#[test]
fn a_file_that_takes_long_to_finish_does_not_stop_the_others() {
    let d = dir("long-finish");
    std::fs::create_dir_all(d.join("dest")).unwrap();
    let big = content(2 * BLOCK, 6);
    let list = Manifest {
        entries: vec![
            entry("a.bin", big.len() as u64),
            entry("b.bin", big.len() as u64),
        ],
    };
    let job = CApplyJob::begin(&d.join("jobs"), &d.join("dest"), 0, &list, 0);
    job.hold_commits(true);
    blocks(&job, 0, &big, 0..2);
    job.root(0, hash(&big));
    wait_for("the first one is about to finish", &job, || {
        job.commits_inflight() == 1
    });
    assert_eq!(unsafe { ava1_test_apply_grow_journal(2 << 20) }, 0);
    let (saved, said) = (job.events().matches("durable").count(), says());
    blocks(&job, 1, &big, 0..1);
    events(&job, "durable", saved + 1);
    wait_for("it says that it goes on", &job, || says() >= said + 2);
    assert_eq!(job.commits_inflight(), 1);
    job.hold_commits(false);
    blocks(&job, 1, &big, 1..2);
    job.root(1, hash(&big));
    assert_eq!(job.wait(MS as u32), 0, "{}", job.events());
    assert!(std::fs::read(d.join("dest/b.bin")).unwrap() == big);
}

/// As many complete files as the console has workers were read back at once: nothing of any other file was written meanwhile, for
/// minutes with big ones, and nothing was reported.
#[test]
fn reading_files_back_leaves_a_worker_for_the_rest() {
    let d = dir("read-back-workers");
    std::fs::create_dir_all(d.join("dest")).unwrap();
    let big = content(2 * BLOCK, 6);
    let list = Manifest {
        entries: (0..6)
            .map(|i| entry(&format!("f{i}.bin"), big.len() as u64))
            .collect(),
    };
    knob(c"rb_never_live", 1); // each is read once it is complete
    let job = CApplyJob::begin(&d.join("jobs"), &d.join("dest"), gen::JF_READBACK, &list, 0);
    knob(c"rb_commit_delay_ms", 20_000);
    let slow = SlowWrites::by(300);
    for i in 0..4 {
        blocks(&job, i, &big, 0..2);
        job.root(i, hash(&big));
    }
    blocks(&job, 4, &big, 0..1); // it is being written when the others are complete, and waits to be saved then
    wait_for("the first ones are read back", &job, || {
        job.commits_inflight() >= 3
    });
    std::thread::sleep(Duration::from_millis(600));
    drop(slow);
    let (got, said) = (taken(), says());
    blocks(&job, 4, &big, 1..2);
    blocks(&job, 5, &big, 0..2);
    wait_for("the others are written", &job, || {
        taken() >= got + 3 * BLOCK as u64
    });
    wait_for("it says that it goes on", &job, || says() >= said + 2);
    let still = job.commits_inflight();
    knob(c"rb_commit_delay_ms", 0);
    knob(c"rb_never_live", 0);
    assert!(still >= 3, "only once those were through");
    job.root(4, hash(&big));
    job.root(5, hash(&big));
    assert_eq!(job.wait(MS as u32), 0, "{}", job.events());
}

/// At the end of a new folder its last small files are made durable in their places, one after the other: sixty thousand of them when
/// the log is full. The console said nothing meanwhile, and after ten minutes of silence the sender gave up, at 100 %.
#[tokio::test(flavor = "multi_thread")]
async fn settling_the_last_small_files_says_that_it_goes_on() {
    let log = LogOpts {
        sweep_age_ms: 600_000, // all of them are left for the end
        ..LogOpts::ON
    };
    let c = Console::with("settle-says", log, 0);
    let one = content(100, 5);
    let n = 400;
    let list = Manifest {
        entries: (0..n).map(|i| entry(&format!("s{i:03}"), 100)).collect(),
    };
    let s = c.session().await;
    let mut up = ByHand::new(&s, 1, &c.d.join("dest"));
    assert_eq!(up.opens().await.status, 0);
    up.lists(&list, None).await;
    up.next::<JobMap>().await;
    c.srv.knob("sweep_delay_ms", 6); // a drive that needs this long for a small file
    let lane = up.lane().await;
    for i in 0..n {
        up.record(&lane, i, i, &one).await;
    }
    let mut saved = 0;
    while saved < n {
        let d: Durable = up.next().await;
        saved += d.files.iter().map(|r| r.count).sum::<u32>();
    }
    let mut said = 0;
    while up.next_of(&[Status::TYPE, JobDone::TYPE]).await.ty == Status::TYPE {
        said += 1;
    }
    c.srv.knob("sweep_delay_ms", 0);
    assert!(said > 0, "not a word while it was busy for seconds");
}

/// A piece is sent again when its lane breaks, also when the first one is here. It was counted twice: the upload had "more bytes than the
/// job has". And when the second one came damaged while the first was being saved, the console asked for it once more.
#[test]
fn a_piece_that_comes_twice_counts_once_and_asks_for_nothing() {
    let d = dir("piece-twice");
    std::fs::create_dir_all(d.join("dest")).unwrap();
    let big = content(3 * BLOCK, 6);
    let list = Manifest {
        entries: vec![entry("big.bin", big.len() as u64)],
    };
    let job = CApplyJob::begin(&d.join("jobs"), &d.join("dest"), 0, &list, 0);
    let mut cvs = c_b3_group_cv(&big[..BLOCK], 0).to_vec();
    cvs.extend(c_b3_group_cv(&big[BLOCK..2 * BLOCK], 1));
    let piece = |d: &[u8]| {
        let rc =
            unsafe { ava1_test_apply_chunk_cvs(0, 0, d.as_ptr(), 2 * BLOCK, cvs.as_ptr(), 64) };
        assert_eq!(rc, 0);
    };
    unsafe { ava1_test_hold_batch_synced(1) };
    piece(&big);
    wait_for(
        "it is being saved",
        &job,
        || unsafe { ava1_test_batch_synced_held() } > 0,
    );
    let mut damaged = big[..2 * BLOCK].to_vec();
    damaged[BLOCK + 5] ^= 1;
    let got = taken();
    piece(&damaged);
    wait_for("the second one is looked at", &job, || taken() > got);
    unsafe { ava1_test_hold_batch_synced(0) };
    events(&job, "durable", 1);
    piece(&big); // and whole, when the first is safe
    blocks(&job, 0, &big, 2..3);
    job.root(0, hash(&big));
    assert_eq!(job.wait(MS as u32), 0, "{}", job.events());
    assert!(!job.events().contains("retry"), "{}", job.events());
    assert_eq!(unsafe { ava1_test_apply_done_bytes() }, big.len() as u64);
}

extern "C" {
    fn mkfifo(path: *const std::ffi::c_char, mode: u32) -> i32;
    fn ava1_test_apply_hold(on: i32);
}

/// Somebody who reads the fifo, at last: whatever waited for that goes on.
struct Fifo(PathBuf);
impl Drop for Fifo {
    fn drop(&mut self) {
        use std::os::unix::fs::OpenOptionsExt;
        const NONBLOCK: i32 = if cfg!(target_os = "linux") { 0o4000 } else { 4 };
        let _ = std::fs::File::options()
            .read(true)
            .custom_flags(NONBLOCK)
            .open(&self.0);
    }
}

/// In the folder an upload goes into there is a fifo with the name of one of its files. Opening it waited for a reader for ever: the
/// upload stood still, could not be cancelled, and the node could not be stopped.
#[test]
fn a_fifo_where_a_file_must_go_ends_the_upload() {
    let list = Manifest {
        entries: vec![entry("pipe", 100), entry("plain", 100)],
    };
    let one = content(100, 1);
    for log in [LogOpts::ON, LogOpts::OFF] {
        let d = dir("fifo");
        std::fs::create_dir_all(d.join("dest")).unwrap();
        let r = CRecv::open_opts(
            &d.join("jobs"),
            &d.join("dest"),
            0,
            gen::POLICY_REPLACE,
            0,
            log,
        );
        let pipe = Fifo(d.join("dest/pipe"));
        assert_eq!(unsafe { mkfifo(cstr(&pipe.0).as_ptr(), 0o644) }, 0);
        r.manifest(&list);
        r.wait_event("map status=0", MS);
        r.record(0, &one, hash(&one));
        r.record(1, &one, hash(&one));
        assert_eq!(r.wait(MS as u32), i32::from(gen::ERR_IO), "{}", r.events());
    }
}

/// An unfinished file takes its whole size on the drive from the start. When the upload stopped before its first bytes were safe, the
/// next attempt was not told of that space, and a sender that looks at the free space first refused to go on for lack of it.
#[tokio::test(flavor = "multi_thread")]
async fn an_upload_is_told_of_the_space_its_unfinished_file_has() {
    let c = console("space-held");
    let size = 16 * MIB as u64;
    let list = Manifest {
        entries: vec![entry("big.bin", size)],
    };
    let s = c.session().await;
    let mut up = ByHand::new(&s, 1, &c.d.join("dest"));
    assert_eq!(up.opens().await.status, 0);
    up.lists(&list, None).await;
    assert_eq!(up.next::<JobMap>().await.held, None);
    unsafe { ava1_test_apply_hold(1) }; // nothing is made safe
    let lane = up.lane().await;
    up.chunk(&lane, 1, 0, 0, &content(MIB, 1)).await;
    let taken = || {
        use std::os::unix::fs::MetadataExt;
        let part = std::fs::metadata(c.d.join("dest.ava-part/big.bin"));
        part.map_or(0, |m| m.blocks() * 512)
    };
    until("the file has its space", || taken() >= size).await;
    up.cancels().await;
    let again = up.opens_when_free().await;
    unsafe { ava1_test_apply_hold(0) };
    assert_eq!(again.status, 0, "{:?}", again.message);
    up.lists(&list, None).await;
    assert_eq!(up.next::<JobMap>().await.held, Some(size));
}

/// The speed test of a drive was killed and left its folders with up to twenty thousand files: each later one in that place was refused,
/// "it exists", and the files stayed.
#[tokio::test(flavor = "multi_thread")]
async fn what_a_killed_speed_test_left_is_cleared_by_the_next_one() {
    let c = console("speed-test");
    let at = c.d.join("usb");
    for i in 0..30 {
        write(&at.join(format!(".ava-cal-4/{i}")), 100, i);
    }
    let s = c.session().await;
    let points = s.calibrate(at.to_str().unwrap(), 20, 100).await.unwrap();
    assert_eq!(points.len(), 5);
    assert_eq!(names(&at), [""; 0]);
}

/* ---- every short history ---------------------------------------------------------------- */

/// Every history of up to `HISTORY_LEN` (3) things that happen between an upload of A that stops, fails or ends and the moment when it
/// is taken up again: 1,200 of them, and in 870 each step has something to do. That takes forty minutes in a debug build;
/// `HISTORY_PART=2/8` plays the second of eight parts, and parts can run side by side. `HISTORY_LOG=0`: without the log of
/// small files.
/// `HISTORY_PART=2/8 cargo test -p ava1-ctest --test audit_1036_recv -- --ignored --nocapture every_short_history`
#[tokio::test(flavor = "multi_thread")]
#[ignore = "long: see its comment"]
async fn every_short_history_of_two_uploads_to_one_folder() {
    let var = |n: &str| std::env::var(n).ok();
    let most: usize = var("HISTORY_LEN").map_or(3, |v| v.parse().unwrap());
    let (part, parts) = var("HISTORY_PART").map_or((1, 1), |v| {
        let (a, b) = v.split_once('/').expect("HISTORY_PART=2/8");
        (a.parse::<usize>().unwrap(), b.parse::<usize>().unwrap())
    });
    let between = [BStops, BFails, B, PartGone, FolderGone, Grows, Restart];
    let mut all: Vec<Vec<Step>> = Vec::new();
    for first in [AStops, AFails, A] {
        let mut row = vec![vec![first]];
        for n in 0..=most {
            all.extend(row.iter().map(|h| [h.as_slice(), &[A]].concat()));
            if n < most {
                let longer = |h: &Vec<Step>| between.map(|x| [h.as_slice(), &[x]].concat());
                row = row.iter().flat_map(longer).collect();
            }
        }
    }
    let mine: Vec<_> = all.into_iter().skip(part - 1).step_by(parts).collect();
    let (mut played, mut bad) = (0, Vec::new());
    for (k, some) in mine.chunks(100).enumerate() {
        let log = LogOpts {
            recover_every_ms: 100,
            mode: if var("HISTORY_LOG").as_deref() == Some("0") {
                2
            } else {
                1
            },
            ..LogOpts::ON
        };
        let mut c = Console::with(&format!("histories-{part}-{k}"), log, 0);
        for (no, steps) in some.iter().enumerate() {
            if let Some(b) = play(&mut c, no as u8, steps).await {
                played += 1;
                bad.extend(b.iter().map(|b| format!("{steps:?}: {b}")));
            }
        }
        eprintln!(
            "{} of {}: {played} played, wrong: {bad:#?}",
            k * 100 + some.len(),
            mine.len()
        );
    }
    assert!(bad.is_empty(), "{bad:#?}");
}
