//! A job run again after files it had finished were deleted (SPEC.md §13.4): they are sent again, and what
//! is there stays as it is.
mod common;

use std::path::Path;
use std::sync::Arc;

use ava1::host::FolderHost;
use ava1::manifest;
use ava1::send::{send_job, SendOptions};
use ava1::session::{connect, Session};
use ava1::source::LocalSource;

const BIG: usize = 700_000;

/// `src` holds a small file, a file of several groups, one of no bytes, and one in a folder.
fn source(src: &Path) {
    std::fs::create_dir_all(src.join("sub")).unwrap();
    std::fs::write(src.join("small"), b"small").unwrap();
    std::fs::write(src.join("big"), vec![7u8; BIG]).unwrap();
    std::fs::write(src.join("empty"), b"").unwrap();
    std::fs::write(src.join("sub/deep"), b"deep").unwrap();
}

async fn session(d: &Path) -> Session {
    let t = common::transfer();
    let host = Arc::new(FolderHost {
        root: d.join("share"),
        jobs_dir: d.join("hjobs"),
    });
    let (addr, _ctx, id, peers) = common::paired_ctx(|c| c.with_jobs(host).with_timing(t)).await;
    connect(&addr.to_string(), id, peers, "client", t)
        .await
        .unwrap()
}

async fn upload(s: &Session, d: &Path) {
    let src = LocalSource::new(d.join("src"));
    let m = Arc::new(manifest::walk(&src, &|_: &str| false).unwrap());
    let mut link = s.job([5; 16]);
    let run = send_job(&mut link, m, Arc::new(src), SendOptions::upload("in"));
    let r = tokio::time::timeout(std::time::Duration::from_secs(60), run)
        .await
        .expect("hung")
        .unwrap();
    assert_eq!(r.status, 0);
}

fn whole(at: &Path) {
    assert_eq!(std::fs::read(at.join("small")).unwrap(), b"small");
    assert_eq!(std::fs::read(at.join("big")).unwrap(), vec![7u8; BIG]);
    assert_eq!(std::fs::read(at.join("empty")).unwrap(), b"");
    assert_eq!(std::fs::read(at.join("sub/deep")).unwrap(), b"deep");
}

async fn delete_and_run_again(tag: &str, exists: bool) {
    let d = common::temp_dir(tag);
    let at = d.join("share/in");
    std::fs::create_dir_all(d.join("share")).unwrap();
    if exists {
        std::fs::create_dir_all(&at).unwrap();
    }
    source(&d.join("src"));
    let s = session(&d).await;
    upload(&s, &d).await;
    whole(&at);
    // One at a time, each in a run of its own: a run takes up what the one before it wrote down.
    for gone in ["small", "big", "empty", "sub/deep"] {
        std::fs::remove_file(at.join(gone)).unwrap();
        upload(&s, &d).await;
        whole(&at);
    }
    std::fs::remove_dir_all(at.join("sub")).unwrap();
    std::fs::write(at.join("small"), b"edited since").unwrap();
    upload(&s, &d).await;
    assert_eq!(std::fs::read(at.join("small")).unwrap(), b"edited since");
    std::fs::write(at.join("small"), b"small").unwrap();
    whole(&at);
    std::fs::remove_dir_all(&at).unwrap();
    upload(&s, &d).await;
    whole(&at);
    let left: Vec<_> = std::fs::read_dir(d.join("share")).unwrap().collect();
    assert_eq!(left.len(), 1, "{left:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn files_deleted_from_a_finished_new_folder_are_sent_again() {
    delete_and_run_again("missing-staged", false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn files_deleted_from_a_finished_merge_are_sent_again() {
    delete_and_run_again("missing-merge", true).await;
}
