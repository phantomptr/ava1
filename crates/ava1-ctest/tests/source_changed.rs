#![cfg(unix)]
//! A source file that is written to while it is read (SPEC.md §12.9): a small one is read again, a large one
//! is named in `Progress::changed_files`, and the transfer ends well either way.
mod common;

use std::io::{Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use ava1::gen::{self, FileRoot, JobMap, JobOpen, JobOpenAck, ManifestEnd, SourceChanged};
use ava1::manifest;
use ava1::recv::{download_job, LocalSink, RecvOptions};
use ava1::router::{Inbound, JobLink};
use ava1::send::{send_job, Progress, SendOptions};
use ava1::session::{connect, Session};
use ava1::source::{FileStamp, LocalSource, ReadAt, Source, SourceMeta};
use ava1::wire::FrameMessage;
use ava1_ctest::CServer;
use common::*;

const LIMIT: Duration = Duration::from_secs(60);

async fn node(d: &Path) -> (CServer, Session) {
    ava1_ctest::c_set_read_allowed(true);
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = CServer::start_data(
        SECRET,
        &d.join("peers"),
        &d.join("jobs"),
        200,
        2000,
        2000,
        0,
    );
    let s = connect(&srv.addr(), me, mine, "rust", calm())
        .await
        .unwrap();
    (srv, s)
}

/// Overwrites the whole file where it is: the same size, the same file.
fn overwrite(p: &Path, with: u8) {
    let mut f = std::fs::OpenOptions::new().write(true).open(p).unwrap();
    let n = f.metadata().unwrap().len();
    f.seek(SeekFrom::Start(0)).unwrap();
    f.write_all(&vec![with; n as usize]).unwrap();
}

/// Downloads `d/src` into `d/got` and returns the files the receiver was told had changed.
async fn download(s: &Session, d: &Path) -> Vec<String> {
    let progress = Arc::<Progress>::default();
    let o = RecvOptions {
        credit: 64 << 20,
        flags: 0,
        jobs_dir: d.join("ejobs"),
        ordered: false,
        progress: progress.clone(),
        cancel: Arc::default(),
        progress_deadline: None,
    };
    let sink = Arc::new(LocalSink::new(d.join("got"), false));
    let mut link = s.job([0x71; 16]);
    let src = d.join("src");
    let r = download_job(&mut link, src.to_str().unwrap(), 0, sink, o);
    tokio::time::timeout(LIMIT, r).await.unwrap().unwrap();
    let set = progress.changed_files.lock().unwrap();
    set.iter().cloned().collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_large_file_overwritten_during_a_download_is_named_and_the_download_ends_well() {
    let d = dir("chg-large");
    std::fs::create_dir_all(d.join("src/sub")).unwrap();
    std::fs::write(d.join("src/a.bin"), vec![1u8; 24 << 20]).unwrap();
    std::fs::write(d.join("src/sub/log.bin"), vec![1u8; 24 << 20]).unwrap();
    let (srv, s) = node(&d).await;
    // Nothing is written to: nothing is named.
    assert_eq!(download(&s, &d).await, Vec::<String>::new());
    assert!(same_tree(&d.join("src"), &d.join("got")));
    std::fs::remove_dir_all(d.join("got")).unwrap();
    std::fs::remove_dir_all(d.join("ejobs")).unwrap();

    srv.knob("read_gap_ms", 150);
    srv.knob("chunk_bytes", 0);
    let over = async {
        // Past the first file, inside the second one.
        while srv.sent_chunk_bytes() <= 24 << 20 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        while srv.sent_chunk_bytes() <= 25 << 20 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        overwrite(&d.join("src/sub/log.bin"), 2);
    };
    let (named, ()) = tokio::join!(download(&s, &d), over);
    assert_eq!(named, ["sub/log.bin"]);
    let got = std::fs::read(d.join("got/sub/log.bin")).unwrap();
    assert!(got.contains(&1) && got.contains(&2), "the copy is a mix");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_small_file_overwritten_during_a_download_arrives_as_its_new_version() {
    let d = dir("chg-small");
    std::fs::create_dir_all(d.join("src")).unwrap();
    std::fs::write(d.join("src/s.txt"), vec![1u8; 9000]).unwrap();
    let (srv, s) = node(&d).await;
    srv.knob("read_gap_ms", 400);
    let over = async {
        while srv.small_reads() == 0 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        overwrite(&d.join("src/s.txt"), 2);
    };
    let (named, ()) = tokio::join!(download(&s, &d), over);
    assert_eq!(named, Vec::<String>::new());
    assert_eq!(srv.small_reads(), 2);
    assert!(same_tree(&d.join("src"), &d.join("got")));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_small_file_that_never_holds_still_is_sent_and_named() {
    let d = dir("chg-restless");
    std::fs::create_dir_all(d.join("src")).unwrap();
    std::fs::write(d.join("src/s.log"), vec![1u8; 9000]).unwrap();
    let (srv, s) = node(&d).await;
    srv.knob("read_gap_ms", 200);
    let over = async {
        for n in 1..=4u8 {
            while srv.small_reads() < n as u32 {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            overwrite(&d.join("src/s.log"), 1 + n);
        }
    };
    let (named, ()) = tokio::join!(download(&s, &d), over);
    assert_eq!(named, ["s.log"]);
    assert_eq!(srv.small_reads(), 4);
}

async fn control_of(link: &mut JobLink, ty: u8) -> ava1::conn::Frame {
    loop {
        match tokio::time::timeout(LIMIT, link.rx.recv()).await {
            Ok(Some(Inbound::Control(f))) if f.ty == ty => return f,
            Ok(Some(_)) => {}
            _ => panic!("no frame of type {ty:#x}"),
        }
    }
}

/// The receiver has the start of the file from an earlier attempt. Written to after the folder was read, the
/// file holds still while the rest of it is read, and is a mix all the same.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_written_to_before_its_second_half_is_read_is_named() {
    for touched in [false, true] {
        let d = dir(if touched { "chg-res1" } else { "chg-res0" });
        std::fs::create_dir_all(d.join("src")).unwrap();
        let f = d.join("src/f.bin");
        std::fs::write(&f, vec![1u8; 4 << 20]).unwrap();
        let (_srv, s) = node(&d).await;
        let job = [0x72; 16];
        let mut link = s.job(job);
        let open = JobOpen {
            job_id: job,
            kind: gen::JOB_DOWNLOAD,
            root: d.join("src").to_str().unwrap().into(),
            credit: Some(64 << 20),
            ..Default::default()
        };
        link.control.send(&open).await.unwrap();
        let ack: JobOpenAck = control_of(&mut link, JobOpenAck::TYPE)
            .await
            .decode()
            .unwrap();
        assert_eq!(ack.status, gen::STATUS_OK);
        control_of(&mut link, ManifestEnd::TYPE).await;
        if touched {
            overwrite(&f, 2);
            let later = SystemTime::now() + Duration::from_secs(10);
            let f = std::fs::OpenOptions::new().write(true).open(&f).unwrap();
            f.set_modified(later).unwrap();
        }
        let map = JobMap {
            job_id: job,
            status: 0,
            last: 1,
            partial: vec![gen::FileRange {
                file_id: 0,
                offset: 0,
                len: 1 << 20,
            }],
            ..Default::default()
        };
        link.control.send(&map).await.unwrap();
        let mut named = false;
        loop {
            let Ok(Some(Inbound::Control(f))) = tokio::time::timeout(LIMIT, link.rx.recv()).await
            else {
                panic!("no root came");
            };
            if f.ty == SourceChanged::TYPE {
                assert_eq!(f.decode::<SourceChanged>().unwrap().file_id, 0);
                named = true;
            } else if f.ty == FileRoot::TYPE {
                break;
            }
        }
        assert_eq!(named, touched);
    }
}

/// This computer's disk, with one file overwritten at its third read.
struct Meddled {
    inner: LocalSource,
    file: std::path::PathBuf,
    reads: Arc<AtomicU32>,
    done: Arc<AtomicBool>,
}
struct MeddledRead(
    Box<dyn ReadAt>,
    std::path::PathBuf,
    Arc<AtomicU32>,
    Arc<AtomicBool>,
);
impl ReadAt for MeddledRead {
    fn read_at(&mut self, off: u64, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.2.fetch_add(1, Ordering::SeqCst) == 2 {
            overwrite(&self.1, 2);
            self.3.store(true, Ordering::SeqCst);
        }
        self.0.read_at(off, buf)
    }
    fn stamp(&mut self) -> Option<FileStamp> {
        self.0.stamp()
    }
}
impl Source for Meddled {
    fn open(&self, rel: &str) -> std::io::Result<Box<dyn ReadAt>> {
        let f = self.inner.open(rel)?;
        if !rel.ends_with("log.bin") {
            return Ok(f);
        }
        Ok(Box::new(MeddledRead(
            f,
            self.file.clone(),
            self.reads.clone(),
            self.done.clone(),
        )))
    }
    fn list(&self, rel: &str) -> std::io::Result<Vec<(String, SourceMeta)>> {
        self.inner.list(rel)
    }
    fn stat(&self, rel: &str) -> std::io::Result<SourceMeta> {
        self.inner.stat(rel)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_large_file_overwritten_during_an_upload_is_named_and_the_upload_ends_well() {
    let d = dir("chg-up");
    std::fs::create_dir_all(d.join("src")).unwrap();
    std::fs::write(d.join("src/a.bin"), vec![1u8; 24 << 20]).unwrap();
    std::fs::write(d.join("src/log.bin"), vec![1u8; 24 << 20]).unwrap();
    let (_srv, s) = node(&d).await;
    let src = Meddled {
        inner: LocalSource::new(d.join("src")),
        file: d.join("src/log.bin"),
        reads: Arc::default(),
        done: Arc::default(),
    };
    let done = src.done.clone();
    let m = Arc::new(manifest::walk(&src, &|_: &str| false).unwrap());
    let o = SendOptions::upload(d.join("up").to_str().unwrap());
    let progress = o.progress.clone();
    let mut link = s.job([0x73; 16]);
    let r = send_job(&mut link, m, Arc::new(src), o);
    let r = tokio::time::timeout(LIMIT, r).await.unwrap().unwrap();
    assert_eq!(r.status, gen::STATUS_OK, "{:?}", r.message);
    assert!(done.load(Ordering::SeqCst));
    let set = progress.changed_files.lock().unwrap();
    assert_eq!(set.iter().collect::<Vec<_>>(), ["log.bin"]);
    assert!(same_file(&d.join("src/a.bin"), &d.join("up/a.bin")));
}

fn same_file(a: &Path, b: &Path) -> bool {
    std::fs::read(a).unwrap() == std::fs::read(b).unwrap()
}
