/* The payload's side of a download (SPEC.md §12): the console is the sender, the engine
 * (ava1::recv) the receiver. ava1_send_open walks the source, sends the
 * manifest, waits for the engine's JobMap, then one reader thread reads and one writer
 * thread per live lane sends, so a slow lane never stalls the others. The engine
 * concludes the job (JOB_DONE / JOB_CANCEL). */
#ifndef AVA1_SEND_H
#define AVA1_SEND_H

#include <stddef.h>
#include <stdint.h>

#include "ava1_job.h"

/* The reader shared by downloads and the local copy: it walks files in
 * manifest order and produces *encoded* Chunk/Bundle messages through `put`, and the
 * large files' roots through `root`. `put` and `root` are called only from the reader
 * thread. `put` takes ownership of `msg` (frees it) on every return. */
/* What tells one version of an open file from the next. */
typedef struct {
    int64_t size, sec, nsec;
    /* Of the hashes kept between sessions only: a date can be set back, this one cannot, nor the file's number. (While
     * a file is read they do not count: a new name or mode is not new content.) */
    int64_t csec, cnsec;
    uint64_t dev, ino;
} ava1_stamp_t;

typedef struct ava1_reader {
    ava1_job_t *j;
    const char *src_root;          /* directory, or the file itself when single */
    int single;
    uint32_t cutoff, chunk, bundle;
    /* So many chunks of one group go out before the first of `chunk` bytes: a link that is cut every few seconds
     * must get something through each time (SPEC.md §12.10). */
    uint32_t small_first;
    const ava1_bits_t *skip;       /* files the receiver already has */
    ava1_rset_t *const *durable;   /* per file id: ranges the receiver has (may be NULL) */
    /* Takes ownership of msg (an encoded Chunk or Bundle); may block for backpressure.
     * Nonzero stops the reader (-ECANCELED = the job is ending: a quiet exit). */
    int (*put)(void *ctx, uint8_t type, uint8_t *msg, size_t len);
    void (*root)(void *ctx, uint32_t id, const uint8_t root[32]);
    void (*skipped)(void *ctx, uint64_t n); /* n bytes read past that the receiver has (may be NULL) */
    /* File `id` was written to while it was read: what was put may mix old and new content. Called before
     * its root (a small file's: before its bundle). May be NULL. */
    void (*changed)(void *ctx, uint32_t id);
    void (*reads)(void *ctx, uint32_t id, const char *path); /* file `id` is read next (may be NULL) */
    void *ctx;
    _Atomic int *stop;
    /* Chunks carry what each group hashed to when it was read (SPEC.md §13.6): only for a receiver over the wire,
     * which may then ask for a range again. The two calls are its sender's: `again`, between two pieces and two
     * files, reads what was asked for (nonzero stops the reader); `keep` may take the hashes of a file read to its
     * end (`n` of them, malloc'd; it returns nonzero when it did), before its root goes out; `was` is the version it
     * was then (NULL: not known). */
    int cvs;
    int (*again)(struct ava1_reader *r);
    int (*keep)(void *ctx, uint32_t id, uint8_t (*cvs)[32], uint64_t n, const ava1_stamp_t *was);
    /* The large file being read: its hashes so far (NULL: none is being read) and its descriptor. */
    uint32_t cur;
    int cur_fd;
    uint8_t (*cur_cvs)[32];
    uint32_t at; /* the file it read last, from 1: the one that could not be read */
} ava1_reader_t;

int ava1_pread_all(int fd, uint8_t *buf, size_t len, uint64_t off); /* 0, -errno, or -EIO when the file is shorter */

/* "reading the source failed at <file>": the end of its path when that is long. */
void ava1_read_failed(const ava1_reader_t *r, char *out, size_t cap);

/* Forgets the hashes kept of files that were not sent to their end (SPEC.md §12.10). */
void ava1_send_forget_hashes(void);
/* Lets go of the listings nobody came back for (SPEC.md §12.10); `all`: of every one that is not being made. */
void ava1_send_forget_walks(int all);
/* The download `id` is over: what comes under that id now is a new run, which lists its folder itself. */
void ava1_send_over(const uint8_t id[16]);
/* A JobCancel for the download `id` came from the session `sid`. Its user cancelled it: as ava1_send_over, and a listing it has
 * begun stops. With another reason nobody runs it there any more, as when the connection breaks: the listing goes on for
 * the next session, should this one have ended by then. */
void ava1_send_cancelled(const ava1_job_cancel_t *c, const uint8_t sid[16], const uint8_t peer[32]);
/* All of it has arrived, but the receiver has not said that it is durable: it may be over, or lose the last files with
 * the connection. Only a session that comes at once goes on with the listing then. */
void ava1_send_arrived(const uint8_t id[16]);
/* How long a listing must have taken to be kept, for how long it is, and how soon after the last session's end the
 * next one must come to go on with it: the tests shorten them. */
extern uint32_t ava1_send_walk_slow_ms, ava1_send_walk_keep_ms, ava1_send_walk_again_ms;
/* How long a receiver may say nothing at all about the job, and how long before its map: it may have to read all it has first,
 * and an older one says nothing then. */
extern uint32_t ava1_send_silent_ms, ava1_send_silent_first_ms;
/* Tests only: counts the listings that were begun. */
extern uint32_t ava1_send_test_walks;
/* Tests only: counts the bytes of large source files read by a sender. */
extern uint64_t ava1_send_test_read_bytes;

/* Logs that file `id` was written to while it was read; `nth` counts the job's from 0. */
void ava1_send_note_changed(const ava1_job_t *j, uint32_t id, uint32_t nth);

/* ids == NULL: every file (a first pass). Otherwise the named ids, re-read in full. */
int ava1_read_files(ava1_reader_t *r, const uint32_t *ids, uint32_t n);

/* Opens a download job: may_read, stat, the (follow-mode) walk, then a detached job with
 * its thread running (the data layer attaches it and calls ava1_send_start). NULL = the
 * ack carries the refusal (never a partial job). `sid` is the session that asks: once it has ended
 * the open takes nothing over and fails (NULL: not a session's). `msg`/`cap` take the human text. */
ava1_job_t *ava1_send_open(const ava1_job_open_t *o, const uint8_t peer[32], const uint8_t *sid,
                           ava1_job_open_ack_t *ack, char *msg, size_t cap);
/* How often a sender reading past data the receiver holds says so (SkipProgress, SPEC.md 12.8). */
extern uint32_t ava1_send_skip_every_ms;
/* Queue the manifest pages; start writers for the lanes already up (post-attach). */
void ava1_send_start(ava1_job_t *j);

/* Tests only (the ctest suite's FFI). Countdowns: the next N lane sends "fail" with
 * AVA1_E_IO before writing anything; the next N writer thread starts "fail". The counter
 * adds every Chunk byte the download sender queues. */
extern uint32_t ava1_send_test_fail_sends;
extern uint32_t ava1_send_test_fail_writer_starts;
/* The reader, done with its first pass, waits this long before it takes the job's lock to look for a FileRetry. */
extern uint32_t ava1_send_test_retry_gap_ms;
extern uint32_t ava1_send_test_walk_gap_ms; /* an open's walk waits this long each time it asks whether to go on */
extern uint64_t ava1_send_test_chunk_bytes;
extern uint32_t ava1_send_test_read_gap_ms; /* the reader waits this long after each read of a source file */
extern uint32_t ava1_send_test_small_reads; /* counts the reads of small source files */
/* Sees the bytes of every chunk of a download after they were hashed and before they are sent, and may change
 * them, as a fault in this device's memory would. */
extern void (*ava1_send_test_damage)(uint32_t id, uint64_t off, uint8_t *data, size_t len);
/* Whether the per-download stage-timer line is on (flag file or AVA1_TIMING). */
int ava1_send_timing_enabled(void);
/* Tests only: one sender job's window and queues, driven step by step (no threads). */
void ava1_send_test_begin(uint64_t credit);
void ava1_send_test_end(void);
int ava1_send_test_put(uint64_t len);
uint32_t ava1_send_test_take(uint16_t lane);
int ava1_send_test_settle(uint32_t seq, int rc);
void ava1_send_test_lane(uint16_t lane, int up);
void ava1_send_test_received(uint32_t seq);
void ava1_send_test_credit(uint64_t n);
uint64_t ava1_send_test_lost(uint64_t ms);
void ava1_send_test_stopping(void);
void ava1_send_test_state(uint64_t out[4]);

#endif
