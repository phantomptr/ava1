/* Receiver worker tuning (SPEC.md §16). Pure. */
#ifndef AVA1_TUNE_H
#define AVA1_TUNE_H

#include <stdint.h>

#define AVA1_WTUNE_GAIN 1.10   /* §16: an addition must raise files/s by >= 10 % */
#define AVA1_WTUNE_IDLE_STEPS 3 /* §16: release one worker after 3 idle steps */
#define AVA1_WTUNE_HOLD_STEPS 15 /* §16: hold 30 s at one 2 s step */

typedef struct {
    uint8_t workers, start, min, max;
    double before; /* files/s before the last addition */
    int trying;    /* 1 while judging the last addition */
    uint32_t hold; /* steps to wait before trying again */
    uint32_t idle; /* consecutive steps without backlog */
} ava1_wtune_t;

void ava1_wtune_init(ava1_wtune_t *t, uint8_t start, uint8_t min, uint8_t max);
/* Every 2 s: files applied per second, and whether work stayed queued. Returns the
 * worker count to run. */
uint8_t ava1_wtune_step(ava1_wtune_t *t, double files_per_s, int backlog);

/* How a job uses its drive. The library's defaults (ava1_disk_defaults), which the environment variable AVA1_DISK
 * and then the file AVA1_DISK_FILE, when the build names one (-DAVA1_DISK_FILE='"/path"'), change: words of
 * `name=number` separated by spaces, commas or new lines, read when a job is created; a line starting with # and
 * unknown names are skipped. Nothing here changes what is checked, the wire or the journal. */
typedef struct {
    /* JF_READBACK, what a commit still has to read back: this many readers take the next `rb_window` MiB in turn, so
     * their reads stay together on the drive. 0: up to 8 readers, each with a far-apart share of its own (as up to
     * 1.0.17: about 250 MB/s on a PS5's M.2 that reads several times faster). 1-8. */
    uint32_t rb_readers;
    uint32_t rb_window; /* MiB, 8-1024 */
    /* When the live read-back falls behind the writes: 0 holds the data back for it (1.0.14); 1 stops reading that
     * file, and the job's later ones, live, and the commit reads them with the drive to itself; 2 never reads live. */
    uint32_t rb_defer;
    uint32_t drop_tries; /* give up dropping pages from the cache after this many refusals and no success; 0: never */
    uint32_t copy_ahead; /* a large file is read by a thread of its own, this many pieces ahead; 0: in turn. 0-8.
                          * Measured on two PS5s (16 GB): 2 took a USB-to-internal copy from 120 to 94 s; 1 gained nothing (the
                          * one buffer is held while it is hashed), 3 no more than 2. */
} ava1_disk_t;

extern ava1_disk_t ava1_disk_defaults;
/* The defaults with the environment and the file applied. */
void ava1_disk_read(ava1_disk_t *d);
/* Applies `text`'s words to `d`. */
void ava1_disk_parse(ava1_disk_t *d, const char *text);

#endif
