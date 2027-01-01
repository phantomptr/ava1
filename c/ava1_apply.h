/* AVA1 apply engine (SPEC.md §12.5, §12.6, §13, §14): the receiver's work after the map.
 * Chunks and bundles go to a worker pool; the job thread batches fsyncs, journals them,
 * acknowledges Durable, commits large files whose root matches, and finishes the job. */
#ifndef AVA1_APPLY_H
#define AVA1_APPLY_H

#include <stddef.h>
#include <stdint.h>

#include "ava1_gen.h"
#include "ava1_job.h"

#define AVA1_W_CHUNK 1
#define AVA1_W_BUNDLE 2
#define AVA1_W_CALL 3
#define AVA1_W_SWEEP 5  /* durable-by-log: make logged small files durable in place (SPEC.md §15.7) */
#define AVA1_W_COMMIT 4 /* commit_large of one file, run by a worker */
#define AVA1_PEND_MAX 512u          /* small-file fds held open until their batch */
#define AVA1_CRASH_AFTER_SYNC 1     /* tests: die after fsync, before the journal */
#define AVA1_CRASH_AFTER_JOURNAL 2  /* tests: die after the journal, before Durable */
#define AVA1_CRASH_AFTER_TAKE 3     /* tests: die after taking <root>, before the journal */
#define AVA1_CRASH_COMMIT_RENAMED 4 /* tests: die after a commit's rename + dir sync, before its journal */
#define AVA1_CRASH_BEFORE_COMMIT 5  /* tests: die as a fully durable file's commit starts */
#define AVA1_CRASH_STAGED_RENAMED 6 /* tests: die after the staging rename + sync, before Done */
#define AVA1_CRASH_MID_REMAP 7      /* tests: die after a remap's outboard renames */
#define AVA1_CRASH_AFTER_DATA 8     /* tests: die after the batch's data fsync, before any directory sync */
#define AVA1_CRASH_MID_SWEEP 11     /* tests: die in a sweep, after its files and directories are synced, before JnlSweep */
#define AVA1_CRASH_AFTER_SWEEP 10   /* tests: die after a JnlSweep is journaled, before its pack segment is deleted */
#define AVA1_CRASH_MID_DIRS 9       /* tests: die once the first of a batch's directories is synced */

/* `owned` buffers are freed by the apply engine (always, including on error); their
 * length returns to the sender as credit. */
int ava1_apply_start(ava1_job_t *j);                    /* job thread + workers_start workers */
int ava1_apply_reserve(ava1_job_t *j, size_t n);       /* credit: 0, or -1 when it would exceed */
void ava1_apply_unreserve(ava1_job_t *j, size_t n);
/* AVA1_E_PROTO unless the chunk is inside a file and group-aligned: every chunk but a
 * file's final one is a whole number of verification groups. */
int ava1_apply_chunk(ava1_job_t *j, uint8_t *owned, size_t owned_len, uint32_t file_id, uint64_t off,
                     const uint8_t *data, size_t len);
int ava1_apply_bundle(ava1_job_t *j, uint8_t *owned, size_t owned_len, const ava1_bundle_t *b);
/* The same, for an `owned` buffer from ava1_frame_alloc: `owned_cap` is the capacity it
 * returned and the buffer goes back to the pool, not the allocator. */
int ava1_apply_chunk_pooled(ava1_job_t *j, uint8_t *owned, size_t owned_len, size_t owned_cap, uint32_t file_id,
                            uint64_t off, const uint8_t *data, size_t len);
int ava1_apply_bundle_pooled(ava1_job_t *j, uint8_t *owned, size_t owned_len, size_t owned_cap,
                             const ava1_bundle_t *b);
/* A chunk with what its sender hashed each group to (SPEC.md §13.6), `cvs` pointing into `owned`; NULL: it did
 * not say, and the file is checked at its commit. Groups that hash to something else here are not written: that
 * range is asked for again. AVA1_E_PROTO also when cvs_len is not 32 bytes per group. */
int ava1_apply_chunk_checked(ava1_job_t *j, uint8_t *owned, size_t owned_len, size_t owned_cap, uint32_t file_id,
                             uint64_t off, const uint8_t *data, size_t len, const uint8_t *cvs, size_t cvs_len);
int ava1_apply_root(ava1_job_t *j, uint32_t file_id, const uint8_t root[32]);
/* One line to stderr and to the event log: "<what> job=.. file=N size=S <detail>: <path>". */
void ava1_apply_log_file(ava1_job_t *j, uint32_t id, const char *what, const char *detail);
/* AVA1_ROOT_WAIT_MS; tests shorten it. */
extern uint32_t ava1_apply_root_wait_ms;
/* Tests: a large file's commit waits this long before it computes the root (0, the default: not at all). */
extern uint32_t ava1_apply_test_commit_ms;
/* Runs fn(j, arg, 0..n-1) on the workers and waits for all of them. */
int ava1_apply_parallel(ava1_job_t *j, void (*fn)(ava1_job_t *, void *, uint32_t), void *arg, uint32_t n);
void ava1_apply_path(const ava1_job_t *j, uint32_t id, int part, char *out, size_t cap);
/* Ends the job once (also the success path, status AVA1_STATUS_OK): journal Done when
 * asked, then JobDone. */
/* The only way to append to a job's journal once workers run (they append commits): the
 * appends are serialised on the job. Returns ava1_jnl_append's. */
int ava1_apply_jnl_append(ava1_job_t *j, uint8_t kind, const uint8_t *body, size_t len);
void ava1_apply_fail(ava1_job_t *j, uint16_t status, const char *what, int err, int journal_done);
void ava1_apply_status(ava1_job_t *j);                  /* emit one Status now */
size_t ava1_apply_status_try(ava1_job_t *j, uint8_t *out, size_t cap); /* its body; 0 when the job's lock is taken */
/* Forget a large file's progress (journal Reset, clear its ranges and root, blank its
 * outboard). Requires j->lf[id] != NULL. `reason == 0` resets silently (no FileRetry). */
void ava1_apply_reset(ava1_job_t *j, uint32_t id, uint16_t reason);
/* Rewrite the journal as Open + Snapshot of the job's state (mid-job: no Done). */
/* 0 when compacted, -1 when skipped (a commit is in flight, or out of memory: it is retried). */
int ava1_apply_compact(ava1_job_t *j); /* 0, or -1: the old journal may still be the one in use */
/* Job thread only: waits until no work is queued or running, then makes what was applied
 * durable (one sync batch) and drops what could not be, so the manifest can change. */
int ava1_apply_quiesce(ava1_job_t *j); /* 0, or an errno when the unswept files could not be made durable */
/* Queues the commit of every large file whose ranges and root are all durable onto the
 * workers and returns at once (a commit is four fsyncs; it must not stop the job thread). */
void ava1_apply_commit_ready(ava1_job_t *j);
/* JF_READBACK: hands the durable ranges nobody has read back (those a job found in its journal) to the
 * live read-back. Job thread, once the job is prepared; does nothing without the read-back. */
void ava1_apply_readback_resumed(ava1_job_t *j);
/* JF_READBACK: what a destroyed job's unfinished large files had read back is kept in this process, so a later
 * run of the job taken up from its journal does not read it again (ava1_apply.c, "what was read back, kept").
 * Save: job_destroy, its threads joined. Clear: when the data layer stops (nothing is kept across a restart). */
void ava1_apply_rb_keep_save(ava1_job_t *j);
void ava1_apply_rb_keep_clear(void);
/* One line: where the job's time went, as a share of its wall time (scan, data fsync, directory
 * fsyncs, journal on the job thread; commit and preallocate summed over workers, so they can pass
 * 100% together). Printed once when the job ends, always. Returns the length written. */
size_t ava1_apply_summary(const ava1_job_t *j, char *out, size_t cap);
/* Durable-by-log: re-materialises and sweeps the files `unswept` (bits over file ids) still names, from
 * the pack ranges `refs`; files whose record is gone are reset (JnlReset). Run on JobOpen and at start;
 * leaves no pack segment behind when it succeeds. 0, or -1 when the journal cannot be written, or the files' folder is
 * not there: then the log stays, unless a sender has come back with them (`for_sender`), who is asked for them. */
int ava1_pack_recover(ava1_job_t *j, const ava1_bits_t *unswept, const ava1_pack_ref_t *refs, uint32_t nrefs, int for_sender);
/* The folder the job writes into is there from now on: should it go away (with its drive), the job ends rather than make
 * it anew. */
void ava1_apply_settled_in(ava1_job_t *j);
/* Makes every logged file durable in place now (a changed manifest, a staged job's final rename).
 * 0, or an errno. */
int ava1_pack_drain(ava1_job_t *j);
/* Sends a finished job's JobDone again (a sender that lost the first one asks again). */
void ava1_apply_done_again(ava1_job_t *j);
/* The staged tree was renamed before a crash or sync failure: sync its parent and
 * journal a fresh Done before a resumed move can remove its source. */
void ava1_apply_finish_landed(ava1_job_t *j);
/* A cancel of this copy comes too late: what it made is in its place, or is just being put there, and nothing has
 * failed. Caller holds j->mu. */
int ava1_apply_too_late(const ava1_job_t *j);
/* Finished file `i` is in `tree`, whatever it holds. */
int ava1_apply_file_there(ava1_job_t *j, const char *tree, uint32_t i);
/* The folder the job writes into was there and is not now, or another drive is mounted there. */
int ava1_apply_drive_gone(const ava1_job_t *j);
/* Sets in `lost` (made by the caller, one bit per entry) every finished file that is not in `tree`, the job's
 * <root> or its .ava-part. On the job thread, with nothing of the job in flight. -1: the job is stopping. */
int ava1_apply_missing(ava1_job_t *j, const char *tree, ava1_bits_t *lost);

/* Tests only (NULL in the payload): called at these points of a commit, in this order.
 * `id` is the file, or UINT32_MAX for the staged tree's rename. */
#define AVA1_HOOK_COMMIT_VERIFIED 1 /* root matched; the commit is about to proceed */
#define AVA1_HOOK_RENAMED 2         /* the rename into place */
#define AVA1_HOOK_DIR_SYNCED 3      /* its directory fsynced */
#define AVA1_HOOK_JOURNALED 4       /* the file's done Batch appended */
#define AVA1_HOOK_OB_UNLINKED 5     /* its outboard removed */
/* And at these points of every sync batch (id UINT32_MAX, or a file in the directory). */
#define AVA1_HOOK_BATCH_SYNCED 6    /* the batch's file data fsynced */
#define AVA1_HOOK_BATCH_DIR_SYNCED 7 /* one directory that gained an entry, fsynced */
#define AVA1_HOOK_BATCH_JOURNALED 8 /* the batch appended to the journal */
#define AVA1_HOOK_PREP_DIR_SYNCED 10 /* one directory prepare synced (job thread's wait, workers' sync) */
#define AVA1_HOOK_SWEEP_FILE 12     /* a sweep is about to sync file `id`: ava1_apply_fault may fail it (tests) */
#define AVA1_HOOK_SWEPT 11          /* a JnlSweep was appended (the files are durable in place) */
#define AVA1_HOOK_RECOVER_READ 17   /* recovery is about to read a log record: ava1_apply_fault may fail the read (tests) */
#define AVA1_HOOK_BATCH_ALLOC 13    /* a sync batch is about to allocate its work lists: a nonzero ava1_apply_fault is "out of memory" (tests) */
#define AVA1_HOOK_LOG_ALLOC 18      /* the bookkeeping of files only the log holds needs memory: a nonzero ava1_apply_fault is
                                     * "out of memory" (tests; the job mutex may be held). `id` says which: */
#define AVA1_LOG_ALLOC_QUEUE 0u     /* the sweep queue grows */
#define AVA1_LOG_ALLOC_COMPACT 1u   /* a compaction lists them */
#define AVA1_LOG_ALLOC_SWEEP 2u     /* a sweep notes a folder to sync */
#define AVA1_HOOK_PREALLOC 9        /* a part file is about to be preallocated (job mutex NOT held) */
#define AVA1_HOOK_PREALLOC_REOPEN 15 /* a preallocated part file was synced and closed, and is about to be
                                       * opened again (job mutex NOT held); ava1_apply_fault may fail it (tests) */
#define AVA1_HOOK_PREALLOC_REMAKE 16 /* that reopen failed, and the part file is about to be removed and made
                                       * again (job mutex NOT held); ava1_apply_fault may fail it (tests) */
#define AVA1_HOOK_READBACK 14       /* JF_READBACK: a large file is about to be read back before its commit
                                     * (what was not already read back while it arrived) */
/* Read-backs that find a file wrong before the job fails (each one first resends the file). */
#define AVA1_READBACK_TRIES 3u
/* Tests: every pwrite of file data writes at most this many bytes (0, the default: no cap). */
extern size_t ava1_test_pwrite_max;
/* Tests: every chunk's write first waits this many ms (0, the default: none). */
extern uint32_t ava1_test_chunk_delay_ms;
/* Tests: nonzero makes every drive take the reopen after preallocation (see prealloc_reopen in
 * ava1_apply.c) for part files of at least this many bytes, as an exFAT drive does on the PS5. */
extern uint64_t ava1_test_prealloc_reopen_min;
/* How long a part file stays closed before that reopen (AVA1_PREALLOC_REOPEN_WAIT_MS; tests set 0). */
extern uint32_t ava1_prealloc_reopen_wait_ms;
/* The off switch of that reopen, for the whole process: 1 (the default) lets the platform decide
 * (ava1_platform_reopen_after_prealloc), 0 turns it off, whatever the platform or the tests say. The
 * environment variable AVA1_PREALLOC_REOPEN=0 (or "off", "no") turns it off too, and so does the build's
 * AVA1_PREALLOC_REOPEN_OFF_FLAG file on the PS5. Read at each new part file of 1 GiB or more. */
extern int ava1_prealloc_reopen_on;
extern void (*ava1_apply_hook)(ava1_job_t *j, int point, uint32_t id);
/* Tests only (NULL in the payload): an errno to inject at a point instead of doing the work.
 * Consulted at AVA1_HOOK_DIR_SYNCED of the staged tree's rename and at AVA1_HOOK_RENAMED of a large
 * file's rename into place (before it). */
extern int (*ava1_apply_fault)(ava1_job_t *j, int point, uint32_t id);
/* Tests only (NULL in the payload): JF_READBACK is about to read bytes [off, off + len) of file `id` back
 * through `fd` (its own descriptor, opened for writing too), `live` while the file still arrives, else in
 * the commit's pass. Called with no lock held, from any worker or read-back thread. */
extern void (*ava1_apply_rb_hook)(ava1_job_t *j, uint32_t id, uint64_t off, uint64_t len, int fd, int live);
/* Tests only (0 in the payload): while nonzero, the job thread starts no sync batch. */
extern int ava1_apply_hold_batches;
/* JF_READBACK pacing (ava1_apply.c, "pacing"): a receiver whose read-back falls more than this many bytes
 * behind what it has made durable holds back the sender's credit until the read-back is half that close
 * again. 0 (the default) = AVA1_READBACK_PACE_BYTES. Tests set it low. */
#define AVA1_READBACK_PACE_BYTES (1ull << 30)
extern uint64_t ava1_apply_rb_pace_bytes;
/* How long a hold lasts with no read-back read finishing before it is let go (and not taken again for twice
 * as long). 0 (the default) = AVA1_READBACK_PACE_STUCK_MS. */
#define AVA1_READBACK_PACE_STUCK_MS 5000u
extern uint32_t ava1_apply_rb_pace_stuck_ms;
/* Holds taken by every job of this process (tests; atomic). */
extern uint64_t ava1_apply_rb_pace_holds_all;
/* The longest one hold lasts: then the credit held is returned at once, so a sender never waits long on
 * a read-back that is slow but moving (a hold may be taken again on the next tick). */
#define AVA1_READBACK_PACE_MAX_MS 8000u
/* The live read-back's reads (ava1_apply.c, "the live read-back"): a read takes durable bytes of a file only
 * once at least ava1_readback_min_bytes of them in a row (up to twice that, or AVA1_READBACK_PIECE_MAX when
 * larger) lie at least ava1_readback_lag_bytes behind the file's write front; what is left once the write
 * front has reached the file's end is read at once, the rest by its commit. A few large reads cost the drive
 * far less beside the writes than many small ones (ps5upload issue #986). The environment variables
 * AVA1_READBACK_MIN_MIB and AVA1_READBACK_LAG_MIB (decimal MiB, 0 allowed) override the variables; both are
 * read when a job's read-back threads start. 0 and 0 read every durable range at once, as before 1.0.17. */
#define AVA1_READBACK_MIN_BYTES (32ull << 20)
#define AVA1_READBACK_LAG_BYTES (256ull << 20)
#define AVA1_READBACK_PIECE_MAX (64ull << 20)
extern uint64_t ava1_readback_min_bytes;
extern uint64_t ava1_readback_lag_bytes;
/* Nonzero while the job holds back data for its read-back (a local copy's reader waits on it). */
int ava1_apply_paced(ava1_job_t *j);

#endif
