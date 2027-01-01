#![cfg(unix)]
//! Two unfinished uploads that write the same file names into a folder that is there (SPEC.md §11.6): each part file
//! belongs to the one that wrote it last, and the other one must not take its bytes for its own when it goes on.
mod common;

use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use ava1::manifest;
use ava1::send::{send_job, Progress, SendError, SendOptions};
use ava1::session::{connect, Session};
use ava1::source::LocalSource;
use ava1_ctest::CServer;
use common::*;

const MIB: usize = 1 << 20;

fn fill(p: &Path, len: usize, seed: u8) {
    std::fs::create_dir_all(p.parent().unwrap()).unwrap();
    let v: Vec<u8> = (0..len)
        .map(|k| (k.wrapping_mul(31) ^ (k >> 11)) as u8 ^ seed)
        .collect();
    std::fs::write(p, v).unwrap();
}

/// One attempt; stopped by the sender once `stop_at` bytes are durable. The bytes it sent.
async fn send(s: &Session, job: [u8; 16], src: &Path, root: &Path, stop_at: Option<u64>) -> u64 {
    let progress = Arc::new(Progress::default());
    let single = src.is_file();
    let base = if single { src.parent().unwrap() } else { src };
    let source = LocalSource::new(base.to_path_buf());
    let m = if single {
        manifest::single(&source, src.file_name().unwrap().to_str().unwrap()).unwrap()
    } else {
        manifest::walk(&source, &|_: &str| false).unwrap()
    };
    let mut o = SendOptions::upload(root.to_str().unwrap());
    if single {
        o.flags |= ava1::gen::JF_SINGLE_FILE;
    }
    o.progress = progress.clone();
    // Slow enough that what is to be stopped is not through before its first batch is durable.
    o.bandwidth_cap = stop_at.map(|n| (2 * n).clamp(8 << 20, 60 << 20));
    let cancel = o.cancel.clone();
    let counted = progress.clone();
    let watch = tokio::spawn(async move {
        while stop_at.is_none_or(|n| progress.bytes_durable.load(Ordering::Relaxed) < n) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        cancel.store(true, Ordering::Relaxed);
    });
    let mut link = s.job(job);
    let r = send_job(&mut link, Arc::new(m), Arc::new(source), o).await;
    watch.abort();
    match (stop_at, r) {
        (Some(_), Err(SendError::Cancelled)) => {}
        (None, Ok(r)) => assert_eq!(r.status, 0, "{:?}", r.message),
        (_, r) => panic!("{r:?}"),
    }
    counted.bytes_sent.load(Ordering::Relaxed)
}

/// Upload 1 of `one` into `root` stops at `stop.0` bytes, upload 2 of `two` into `root2` at `stop.1`, then upload 1 goes
/// on to its end; the console's program starts anew in between, as after a longer pause. What upload 1 sent at last.
async fn one_two_one(
    d: &Path,
    one: &Path,
    two: &Path,
    root: &Path,
    root2: &Path,
    stop: (u64, u64),
) -> u64 {
    let (me, mine) = paired_client(&d.join("peers"));
    let mut srv = CServer::start_data(
        SECRET,
        &d.join("peers"),
        &d.join("jobs"),
        200,
        2000,
        2000,
        0,
    );
    let mut sent = 0;
    for (job, src, root, stop) in [
        (1, one, root, Some(stop.0)),
        (2, two, root2, Some(stop.1)),
        (1, one, root, None),
    ] {
        let s = connect(&srv.addr(), me.clone(), mine.clone(), "rust", calm())
            .await
            .unwrap();
        sent = send(&s, [job; 16], src, root, stop).await;
        s.close().await;
        if stop.is_some() {
            srv.restart_data();
        }
    }
    sent
}

/// The MiB of `is` that are not `want`'s.
fn wrong(want: &Path, is: &Path) -> usize {
    let (want, is) = (std::fs::read(want).unwrap(), std::fs::read(is).unwrap());
    assert_eq!(want.len(), is.len());
    want.chunks(MIB)
        .zip(is.chunks(MIB))
        .filter(|(a, b)| a != b)
        .count()
}

#[tokio::test(flavor = "multi_thread")]
async fn an_upload_that_goes_on_does_not_keep_what_another_one_wrote() {
    let d = dir("two-uploads");
    let (one, two, root) = (d.join("v1"), d.join("v2"), d.join("games/x"));
    fill(&one.join("big.bin"), 48 * MIB, 1);
    fill(&two.join("big.bin"), 48 * MIB, 2);
    std::fs::create_dir_all(&root).unwrap();
    one_two_one(&d, &one, &two, &root, &root, (32 << 20, 8 << 20)).await;
    assert_eq!(
        wrong(&one.join("big.bin"), &root.join("big.bin")),
        0,
        "MiB are the other upload's"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_same_with_single_files_and_with_a_second_name_of_the_folder() {
    let d = dir("two-uploads-single");
    let (one, two) = (d.join("v1/big.bin"), d.join("v2/big.bin"));
    fill(&one, 32 * MIB, 1);
    fill(&two, 32 * MIB, 2);
    std::fs::create_dir_all(d.join("pkg")).unwrap();
    std::os::unix::fs::symlink(d.join("pkg"), d.join("also")).unwrap();
    let root = d.join("pkg/big.bin");
    one_two_one(
        &d,
        &one,
        &two,
        &root,
        &d.join("also/big.bin"),
        (20 << 20, 6 << 20),
    )
    .await;
    assert_eq!(wrong(&one, &root), 0, "MiB are the other upload's");
    // A file sent alone, and the folder around it with that file in it.
    let (f, all) = (d.join("v3/other.bin"), d.join("v4"));
    fill(&f, 32 * MIB, 3);
    fill(&all.join("other.bin"), 32 * MIB, 4);
    let d2 = d.join("second");
    std::fs::create_dir_all(&d2).unwrap();
    let root = d.join("pkg/other.bin");
    one_two_one(&d2, &f, &all, &root, &d.join("also"), (20 << 20, 6 << 20)).await;
    assert_eq!(wrong(&f, &root), 0, "MiB are the other upload's");
}

#[tokio::test(flavor = "multi_thread")]
async fn only_the_files_both_name_start_over() {
    let d = dir("two-uploads-few");
    let (one, two, root) = (d.join("v1"), d.join("v2"), d.join("games/x"));
    fill(&one.join("a/first.bin"), 8 * MIB, 1);
    fill(&one.join("b/large.bin"), 40 * MIB, 2);
    fill(&one.join("b/small.txt"), 900, 3);
    fill(&two.join("a/first.bin"), 8 * MIB, 4); // the same size, other bytes
    std::fs::create_dir_all(&root).unwrap();
    let sent = one_two_one(&d, &one, &two, &root, &root, (36 << 20, 4 << 20)).await;
    for f in ["a/first.bin", "b/large.bin", "b/small.txt"] {
        assert_eq!(wrong(&one.join(f), &root.join(f)), 0, "{f}");
    }
    // 8 MiB of the shared file and what was left of the other: not everything again.
    assert!(sent < 30 << 20, "{} MiB sent again", sent >> 20);
}
