#![cfg(unix)]
//! An ordered download from a console with the smallest window (8 MiB, SPEC.md §12.4) in which one block arrives damaged:
//! everything behind it waits for it, and the console's queue is full of just that. The block goes out all the same.
mod common;

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use ava1::gen;
use ava1::recv::{download_job, LocalSink, RecvOptions};
use ava1::send::Progress;
use ava1::session::{connect, Timing};
use ava1_ctest::CServer;
use common::*;

const G: usize = 1 << 20;
static TIMES: AtomicU32 = AtomicU32::new(0);
extern "C" {
    static mut ava1_send_test_damage: Option<extern "C" fn(u32, u64, *mut u8, usize)>;
}
extern "C" fn fault(_id: u32, off: u64, data: *mut u8, len: usize) {
    let at = 5 * G + 3;
    if (off as usize..off as usize + len).contains(&at) && TIMES.load(Ordering::SeqCst) > 0 {
        TIMES.fetch_sub(1, Ordering::SeqCst);
        unsafe { *data.add(at - off as usize) ^= 0x40 };
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_block_does_not_stop_an_ordered_download_with_a_small_window() {
    ava1_ctest::c_set_read_allowed(true);
    let rounds = 10u32;
    let credit = 8u64;
    let mib = 90usize;
    let d = dir("ordered-small");
    let src = d.join("src");
    std::fs::create_dir_all(&src).unwrap();
    let data: Vec<u8> = (0..mib * G + 1234)
        .map(|k| (k.wrapping_mul(31) ^ (k >> 11)) as u8)
        .collect();
    std::fs::write(src.join("big.bin"), &data).unwrap();
    let (me, mine) = paired_client(&d.join("peers"));
    let srv = CServer::start_data(
        SECRET,
        &d.join("peers"),
        &d.join("jobs"),
        2000,
        12_000,
        10_000,
        0,
    );
    unsafe { ava1_send_test_damage = Some(fault) };
    let mut bad = Vec::new();
    for round in 0..rounds {
        let s = connect(
            &srv.addr(),
            me.clone(),
            mine.clone(),
            "rust",
            Timing::default(),
        )
        .await
        .unwrap();
        TIMES.store(2, Ordering::SeqCst);
        let pg = Arc::new(Progress::default());
        let o = RecvOptions {
            credit: credit << 20,
            flags: 0,
            jobs_dir: d.join(format!("ejobs{round}")),
            ordered: true,
            progress: pg.clone(),
            cancel: Arc::default(),
            progress_deadline: Some(Duration::from_secs(8)),
        };
        let mut link = s.job([round as u8 + 1; 16]);
        let dest = d.join(format!("got{round}"));
        let t = Instant::now();
        let r = download_job(
            &mut link,
            src.to_str().unwrap(),
            gen::JF_ORDERED,
            Arc::new(LocalSink::new(dest.clone(), false)),
            o,
        )
        .await;
        if let Err(e) = r {
            bad.push(format!(
                "round {round}: {e} after {:?}, {} MiB durable",
                t.elapsed(),
                pg.bytes_durable.load(Ordering::Relaxed) >> 20
            ));
        }
        let _ = std::fs::remove_dir_all(&dest);
    }
    drop(srv);
    eprintln!(
        "{} of {rounds} ordered downloads with a window of {credit} MiB stood still: {:?}",
        bad.len(),
        &bad[..bad.len().min(3)]
    );
    assert!(bad.is_empty());
}
