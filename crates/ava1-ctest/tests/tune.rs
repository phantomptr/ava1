#![cfg(unix)]
use ava1_ctest::*;

#[test]
fn workers_grow_until_files_per_second_stop_rising() {
    let mut t = CTune::new(4, 2, 16);
    let mut w = 4u8;
    for _ in 0..40 {
        let rate = (w as f64 * 200.0).min(900.0);
        w = t.step(rate, true);
    }
    assert_eq!(w, 5, "4→5 gains 12.5 %, 5→6 gains nothing");
}

#[test]
fn idle_workers_are_released_but_never_below_the_minimum() {
    let mut t = CTune::new(8, 2, 16);
    let mut w = 8u8;
    for _ in 0..60 {
        w = t.step(0.0, false);
    }
    assert_eq!(w, 2);
}

extern "C" {
    fn ava1_test_disk(words: *const std::ffi::c_char);
    fn ava1_test_disk_get(out: *mut u32);
}

/// The words that say how a job uses its drive: known names within their range count, the rest is skipped.
#[test]
fn disk_words_are_read_and_bad_ones_skipped() {
    let get = |w: &std::ffi::CStr| {
        let mut o = [0u32; 7];
        unsafe {
            ava1_test_disk(w.as_ptr());
            ava1_test_disk_get(o.as_mut_ptr());
        }
        o
    };
    let lib = [2, 32, 1, 8, 0, 3, 1];
    assert_eq!(get(c""), lib);
    assert_eq!(
        get(c"rb_readers=4, rb_window=64\n# writers=3\nwriters=2\tcopy_ahead=0 copy_direct=0 rb_defer=0 drop_tries=0"),
        [4, 64, 0, 0, 2, 0, 0]
    );
    // out of range, not a number, unknown, no value, a name that only starts like one
    assert_eq!(
        get(c"rb_readers=9 rb_window=1 rb_defer=x writers= nonsense=4 copy_ahead writers2=1 rb_defer=2x = =5"),
        lib
    );
    assert_eq!(get(c""), lib);
}
