/* AVA1 job journal (SPEC.md §14): one on-disk format, written by the console (C) and
 * the engine (Rust), so either side can resume a job the other started. Filesystem
 * work only — no sockets, no Sony APIs. */
#ifndef AVA1_JOURNAL_H
#define AVA1_JOURNAL_H

#include <dirent.h>
#include <stddef.h>
#include <stdint.h>

#include "ava1_gen.h"

#define AVA1_JNL_OPEN 1
#define AVA1_JNL_BATCH 2
#define AVA1_JNL_RESET 3
#define AVA1_JNL_SNAPSHOT 4
#define AVA1_JNL_DONE 5
#define AVA1_JNL_SWEEP 6 /* durable-by-log: files now durable in place (SPEC.md §15.7) */
#define AVA1_JNL_COMPACT_AT (1u << 20)

/* The next entry of `d`, or NULL: at the end (*err is 0), or because the folder cannot be read on (*err is its
 * errno): what was read so far is then not the whole folder. */
struct dirent *ava1_next_entry(DIR *d, int *err);

/* 1 when `dir` holds a pack log (a file named pack.<n>), durable-by-log's only copy of unswept files, 0 when it does
 * not, or AVA1_JNL_LATER when that cannot be told now: the folder is not to be removed then either. */
int ava1_dir_has_pack(const char *dir);

/* fsync(fd), retried with backoff (20, 60, 200, 600 ms; 5 tries in all) while the error is
 * one a drive can recover from (ava1_fsync_transient). 0, or the errno of the last try.
 * `stopping` (may be NULL) is polled between tries and ends the wait early. *retried is set
 * when a retry is what finally succeeded: the caller may then want to re-read what it
 * synced (SPEC.md §12.6). Every retry is logged to stderr. */
int ava1_fsync_retry(int fd, int (*stopping)(void *), void *arg, int *retried);
/* EINTR, EAGAIN, EBUSY, ETIMEDOUT, ENOENT, ENXIO, ENODEV, also in Sony's 0x8002xxxx form;
 * never EIO, ENOSPC or a read-only drive. */
int ava1_fsync_transient(int e);
/* Tests only: fail the next N ava1_fsync_retry calls (each try counts one) with errno E. */
extern int ava1_fsync_test_fail_n, ava1_fsync_test_errno;
extern unsigned ava1_fsync_retries_total;
extern unsigned ava1_fsync_calls_total;

/* One writer per directory; ava1_jnl_open truncates a torn tail, so it must be the
 * only opener. */
typedef struct {
    int fd;
    _Atomic uint64_t len;   /* read without jnl_mu to see whether a compaction is due */
    _Atomic uint64_t least; /* what it was right after the last one (0: none yet) */
    char dir[512];
} ava1_jnl_t;

/* Replay visitor: 0 accepts the record; 1 treats it (and everything after) as torn; -errno ends the opening with that
 * error, and the journal stays as it is (there was no memory to take the record up). */
typedef int (*ava1_jnl_visit_fn)(void *ctx, uint8_t kind, const uint8_t *body, size_t len);

int ava1_jnl_create(ava1_jnl_t *j, const char *dir, const ava1_jnl_open_t *o);
/* 0; -errno when it could not be opened or read; or one of these two. */
#define AVA1_JNL_DAMAGED (-1000) /* no journal (or manifest): empty, cut short, something else. No errno is that large */
#define AVA1_JNL_STUCK (-1001)   /* it was read, and cannot be written to now */
int ava1_jnl_open(ava1_jnl_t *j, const char *dir, ava1_jnl_visit_fn visit, void *ctx);
/* Reads the journal's first record (its JnlOpen) without touching the file: 0, -1 when there is no intact Open, or
 * AVA1_JNL_LATER when it cannot be read now: it may well name a job. `o->root` points into `buf`. */
#define AVA1_JNL_LATER (-2)
int ava1_jnl_peek_open(const char *dir, uint8_t *buf, size_t cap, ava1_jnl_open_t *o);
/* 1 when the journal in `dir` ends with a Done(OK), read without touching the file; 0 when not, or when it cannot be read. */
int ava1_jnl_ended_ok(const char *dir); /* 1, 0, or -1 when it cannot be read now: for that reason alone nothing may be deleted */
int ava1_jnl_ended_with(const char *dir, uint16_t status); /* the same for a Done of another status */
int ava1_jnl_append(ava1_jnl_t *j, uint8_t kind, const uint8_t *body, size_t len); /* + fsync */
/* Rewrites the journal as Open ‖ Snapshot ‖ Done. The snapshot carries no terminal
 * status, so pass the Done body (or NULL, 0 when the job is unfinished) — a compaction
 * must never lose state. */
int ava1_jnl_compact(ava1_jnl_t *j, const uint8_t *open_body, size_t open_len,
                     const uint8_t *snap_body, size_t snap_len,
                     const uint8_t *done_body, size_t done_len);
void ava1_jnl_close(ava1_jnl_t *j);
int ava1_manifest_file_write(const char *dir, const uint8_t *blob, size_t len);
int ava1_manifest_file_read(const char *dir, uint8_t **blob, size_t *len); /* malloc'd; 0, -errno or AVA1_JNL_DAMAGED */
int ava1_jobs_gc(const char *jobs_dir, int64_t now_unix, int64_t max_age_s);
/* Removes a file, or a folder and everything in it (symlinks are removed, never followed; what is mounted
 * inside is not entered, so it and the folders above it stay). 0 or -errno. */
int ava1_rm_tree(const char *p);
int ava1_rm_tree_counted(const char *p, uint64_t *steps); /* the same; `*steps` (atomic) goes up with each entry */
int ava1_rm_tree_until(const char *p, const _Atomic int *stop); /* the same, until `*stop` is set (may be NULL): -EINTR then */
/* An errno that says "not now", not "there is none": the file is open elsewhere (a Switch refuses to open a file
 * that is open for writing, even for the same program), or no descriptor or memory is left. */
int ava1_try_later(int e);
/* Removes what the unfinished upload or copy of the job directory `name` (in jobs_dir) has in its destination: a new
 * folder's .ava-part and the empty folder that held its place, a single file's part, or the part files in a folder that
 * was there. Finished files in such a folder stay. 0 when nothing of it is left, AVA1_JNL_LATER when
 * that cannot be told now, -1 when something could not be removed: the journal must stay then, as nothing else
 * knows of it. No job that writes there may be running. An .ava-part that another unfinished job's journal names as well stays
 * with it; but when somebody `wants` it gone it goes: whose files are in it nobody can tell, and the other job sends its own again. */
int ava1_drop_unfinished(const char *jobs_dir, const char *name, int wanted, const _Atomic int *stop); /* stop: as ava1_rm_tree_until's */
/* The job directory is a local copy's (job.copy): its log is not the only copy of anything, as the source stays. */
int ava1_job_dir_is_copy(const char *job_dir);
/* 1 when a job directory of jobs_dir other than `self` (a name in it) writes into the staged `part`, 0 when none
 * does, or AVA1_JNL_LATER when that cannot be told now: `part` is not to be touched then either. Uploads, or with `copies` also
 * local copies. */
int ava1_part_shared(const char *jobs_dir, const char *self, const char *part, int copies);
/* Tests only (0 in the payload): a nonzero value replaces the boot identity the GC strikes use. */
extern uint64_t ava1_gc_test_boot_id;
/* Tests only: 1, a journal that is open for writing cannot be opened to look at it, as on a Switch (Linux only);
 * 2, no journal can. */
extern int ava1_jnl_test_open_mode;
void ava1_job_dir(const char *jobs_dir, const uint8_t job_id[16], char *out, size_t cap);
int ava1_job_dir_id(const char *name, uint8_t id[16]); /* a job directory's name is its id in hex: 1, else 0 */

static inline uint64_t ava1_jnl_len(const ava1_jnl_t *j) { return j->len; }
/* The length from which it is rewritten: AVA1_JNL_COMPACT_AT, and twice what it was after the last time. (A job of very
 * many files keeps a longer journal than that, and would rewrite all of it at every batch.) */
static inline uint64_t ava1_jnl_limit(const ava1_jnl_t *j) {
    const uint64_t twice = 2u * j->least;
    return twice > AVA1_JNL_COMPACT_AT ? twice : AVA1_JNL_COMPACT_AT;
}

#endif
