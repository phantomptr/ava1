//! An ordered download (`JF_ORDERED`) with the smallest window in which a block arrives damaged: the receiver holds all that
//! comes behind it, and the sender's queue is full of just that. The block goes out all the same.
mod common;

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use ava1::gen;
use ava1::host::FolderHost;
use ava1::recv::{download_job, LocalSink, RecvOptions};
use ava1::session::{connect, Timing};
use common::*;

const G: usize = 1 << 20;

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_block_does_not_stop_an_ordered_download_with_a_small_window() {
    static LEFT: AtomicU32 = AtomicU32::new(0);
    let d = temp_dir("ordered-small-window");
    let src = d.join("share/src");
    std::fs::create_dir_all(&src).unwrap();
    let data: Vec<u8> = (0..160 * G + 1234)
        .map(|k| (k.wrapping_mul(31) ^ (k >> 11)) as u8)
        .collect();
    std::fs::write(src.join("big.bin"), &data).unwrap();
    let host = Arc::new(FolderHost {
        root: d.join("share"),
        jobs_dir: d.join("jobs"),
    });
    let (addr, _ctx, me, peers) =
        paired_ctx(|c| c.with_jobs(host).with_timing(Timing::default())).await;
    ava1::damage::test::set(Some(Box::new(|_, off, b| {
        let at = 5 * G + 3;
        if (off as usize..off as usize + b.len()).contains(&at) && LEFT.load(Ordering::SeqCst) > 0 {
            LEFT.fetch_sub(1, Ordering::SeqCst);
            b[at - off as usize] ^= 0x40;
        }
    })));
    for round in 1..=6u8 {
        LEFT.store(2, Ordering::SeqCst);
        let at = addr.to_string();
        let s = connect(&at, me.clone(), peers.clone(), "c", Timing::default());
        let s = s.await.unwrap();
        let o = RecvOptions {
            credit: 8 << 20,
            flags: gen::JF_ORDERED,
            jobs_dir: d.join("mine"),
            ordered: true,
            progress: Arc::default(),
            cancel: Arc::default(),
            progress_deadline: Some(Duration::from_secs(8)),
        };
        let to = d.join(format!("got{round}"));
        let sink = Arc::new(LocalSink::new(to.clone(), false));
        let mut link = s.job([round; 16]);
        let r = download_job(&mut link, "src", gen::JF_ORDERED, sink, o).await;
        assert!(
            r.is_ok(),
            "round {round}: {:?}",
            r.err().map(|e| e.to_string())
        );
        assert!(std::fs::read(to.join("big.bin")).unwrap() == data);
        std::fs::remove_dir_all(&to).unwrap();
    }
    ava1::damage::test::set(None);
}
