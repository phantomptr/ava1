/* AVA1 jobs: the in-memory table every data-plane task drives (SPEC.md §13). */
#ifndef AVA1_JOB_H
#define AVA1_JOB_H

#include <pthread.h>
#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

#include "ava1_damage.h"
#include "ava1_gen.h"
#include "ava1_journal.h"
#include "ava1_manifest.h"
#include "ava1_ranges.h"
#include "ava1_tune.h"

#define AVA1_MAX_JOBS 32
#define AVA1_PARK_MS (10u * 60u * 1000u)
#define AVA1_ENDED_MS 10000u
/* JnlOpen.staged: bit 0 = staged under <root>.ava-part; bit 1 = the receiver created the
 * empty <root> as its lock (SPEC.md §11.6), so an empty <root> on resume is its own. */
#define AVA1_STAGED_HELD 2
/* JF_READBACK: threads per job that read large files back while they arrive (SPEC.md §13.5). The first
 * reads whenever a large enough piece is ready; the second only while the read-back is more than half the
 * pacing lag behind. Six threads of small reads beside the writes cost a PS5's SSD more than they read
 * (ps5upload issue #986: ~3 MiB a read, ~36 MB/s a thread, and the writes slowed); one thread of large
 * reads costs less, and what is left after a file's last byte its commit reads in parallel stripes, fast. */
#define AVA1_READBACK_THREADS 2

typedef struct ava1_job ava1_job_t;
/* Where a job's outgoing messages go: a session (network jobs) or a recorder (local, tests).
 * Called on job threads, workers and the data layer's own threads, never on a connection's
 * reader thread: it may wait for the socket (ava1_server_send, which serialises writers on
 * the connection's lock, so concurrent emitters are safe). Reader-thread hooks never emit;
 * what they send (Received, a refusal, Error) they post (ava1_server_post). */
typedef void (*ava1_emit_fn)(ava1_job_t *j, uint8_t type, uint8_t flags, const uint8_t *body, size_t len);

/* A frame waiting for a job: a lane frame held until the job's map is out, or a
 * control frame for the job's feeder thread. `body` is owned: malloc'd, or a pool buffer when `cap` != 0. */
typedef struct ava1_inframe {
    struct ava1_inframe *next;
    uint8_t type;
    uint16_t lane;
    uint32_t seq;
    size_t len;
    uint8_t *body;
    uint64_t gen; /* the attach (att_gen) it came under */
    size_t cap; /* 0: malloc'd; else the pool capacity ava1_frame_free takes */
} ava1_inframe_t;

typedef struct {        /* one large file being assembled */
    int fd, ob_fd;
    ava1_rset_t written;   /* pwritten, not yet synced */
    ava1_rset_t durable;   /* synced and journaled */
    ava1_rset_t batching;  /* taken from `written` by the sync batch now running: here, but in neither set */
    int has_root, root_journaled;
    uint8_t root[32];
    int committed;
    int dir_synced;        /* its part file's directory entry is durable */
    int in_list;           /* its id is in the job's lfl list (the batch scans' index) */
    int opening;           /* a worker is opening/preallocating it with j->mu released */
    int committing;        /* its commit is queued or running on a worker */
    int writers;           /* write_chunk calls that took their own dups and have not yet recorded the range */
    uint8_t held;          /* descriptors counted against the large-file budget (0, 1 or 2) */
    uint8_t rb_bad;        /* read-backs (JF_READBACK) that found the drive's bytes wrong; the file fails at AVA1_READBACK_TRIES */
    /* JF_READBACK while the file arrives (SPEC.md §13.5; ava1_apply.c, "read-back"), under j->mu.
     * rb_todo: durable bytes nobody has read back yet (a sync batch adds what it made durable, a resumed
     * job's map adds what the journal holds durable, a write takes its range out again). rb_done: read back and right since they were last made durable.
     * rb_gen: bumped by a reset and by a write over durable bytes, so a read-back in flight across
     * either counts for nothing. rb_busy: read-backs of this file in flight. rb_found: one found the
     * drive's bytes wrong at group rb_found_g; the commit acts on it (unless that group is written again). */
    ava1_rset_t rb_todo, rb_done;
    uint32_t rb_gen;
    uint8_t rb_busy, rb_found;
    uint8_t rb_defer; /* not read live (any more): its commit reads what is left */
    uint64_t rb_found_g;
    /* JF_READBACK: bytes the commit's read-back of this file has read and found right so far (atomic; 0
     * outside a commit), for the job's Status `readback_left`. */
    uint64_t rb_cread;
    /* Damaged blocks (SPEC.md §13.6), under j->mu. asked: a range of it was asked for again, so its sender
     * sends the root once more and `root` may be the one from before. root_wait_ms: such a root did not match;
     * until then (ava1_mono_ms) the file waits for the next one, after it the file starts over. 0: no wait.
     * root_gen, root_wait_gen: the attach (att_gen) the root came and the wait began under. A root of an earlier
     * session that does not match is dropped, and a wait of one is void: the sender sends its root anew. */
    int asked;
    uint64_t root_wait_ms, root_gen, root_wait_gen;
} ava1_lfile_t;

/* Durable-by-log (SPEC.md §15.7). A small file's bytes go to `pack.<n>` in the job directory and
 * the file is made durable in place later by the sweep. */
typedef struct { /* where a pending small file's record sits */
    uint32_t seg, len; /* len == 0: not logged (the per-file fsync path) */
    uint64_t off;
    uint64_t ino;      /* the file as this process left it (its inode and change time): a later change is not ours */
    int64_t ct_s, ct_ns; /* ct_s == 0: not known (a recovery) */
    int64_t mt_s;      /* the time it shows: not the list's where a drive keeps steps of two seconds */
} ava1_ploc_t;
typedef struct { /* a done file waiting for the sweep */
    uint32_t id, seg, len;
    uint64_t off, t_ms;
    uint64_t ino;
    int64_t ct_s, ct_ns, mt_s; /* see ava1_ploc_t */
} ava1_usw_t;
typedef struct { /* one pack segment, indexed by its number */
    int fd;
    uint64_t tail;
    uint32_t nusw;          /* unswept files whose record is in it */
    int dirty, closed, removed;
} ava1_pseg_t;

typedef struct ava1_work { /* a unit for the worker pool */
    struct ava1_work *next;
    uint8_t kind;          /* AVA1_W_CHUNK, AVA1_W_BUNDLE, AVA1_W_CALL */
    uint8_t *owned;        /* freed after apply; its size is returned as credit */
    size_t owned_len;
    size_t owned_cap;      /* nonzero: a frame-pool buffer (ava1_frame_free) */
    uint32_t file_id;
    uint64_t offset;
    const uint8_t *data;
    size_t len;
    const uint8_t *cvs;    /* CHUNK: what its sender hashed each group to, 32 bytes each; NULL: it did not say */
    void (*fn)(ava1_job_t *j, void *arg, uint32_t i); /* CALL */
    void *arg;
    uint32_t i;
} ava1_work_t;

/* Where a path leads (ava1_copy.h). */
#define AVA1_PLACE_MAX 24
typedef struct {
    uint32_t n; /* of `up`: the folders on the path that are there, the lowest first */
    int blind;  /* part of the path could not be looked at */
    struct {
        dev_t dev;
        ino_t ino;
        uint32_t len; /* so many bytes of the path name it */
    } up[AVA1_PLACE_MAX];
    dev_t file_dev; /* the path names a file that is there: its numbers, else 0 */
    ino_t file_ino;
} ava1_place_t;

struct ava1_job {
    uint8_t id[16], owner[32], sid[16];
    int attached, refs, prepared;
    /* _Atomic fields, here and below: written under `mu` (or by one thread), and read without it by the reaper,
     * the listings and the workers' stop checks, which must not wait for a lock held across disk I/O. */
    _Atomic int stopping, finished;
    _Atomic int leaving;            /* job_destroy waits for the job's threads: what they repeat until it works ends */
    /* Under mu. feeding: the feeder is between its `prepared` check and the engine's queue (it reads
     * m and enqueues work against it); feed_hold: the job thread is about to replace m (a new manifest
     * in the same session), so the feeder hands nothing more to the engine until it is done.
     * adopting: the job thread took a ManifestEnd and has not answered it yet (ava1_apply_root waits). */
    int feeding, feed_hold, adopting;
    _Atomic int discard_parts;            /* a local copy that failed (1) or was cancelled (2): its unfinished files go (ava1_copy_clear) */
    _Atomic uint64_t parked_at_ms;
    _Atomic uint64_t concluded_ms;          /* an upload or download: when its end went out (our JobDone) or came in (the peer's),
                                     * nothing of it in flight after; 0 before. The table lets it go from then (#475) */
    _Atomic int op_delivered;               /* an operation job, or a console-page copy (ava1_jobs_release_seen): its terminal status was
                                     * first delivered at parked_at_ms (the grace starts) */
    _Atomic int end_told;           /* a local copy: job.status has said how it ended */
    _Atomic int cancelled;          /* by job.cancel: an open that has not attached it yet says so to its sender */
    int c2c;                        /* a send to another console (SPEC.md §18): kept the full park age once ended */
    uint8_t c2c_by[32];             /* ... and the device that asked for it, which may read its status or cancel it */
    _Atomic uint8_t kind;
    _Atomic uint8_t policy;
    uint32_t flags;
    _Atomic int staged;
    _Atomic int dest_held;                  /* staged and <root> is our empty lock folder */
    char root[AVA1_MAX_PATH + 1];   /* the job root as requested */
    char base[AVA1_MAX_PATH + 16];  /* where entries land: root, or root.ava-part */
    char dir[512];                  /* job directory (journal, manifest, outboards) */
    char src[AVA1_MAX_PATH + 1];    /* JOB_COPY source, JOB_DOWNLOAD root */
    ava1_place_t root_place, src_place; /* where `root` leads, and a copy's `src`: as of the open */
    _Atomic int copy_move;                    /* a running move also locks its source tree */
    uint32_t copy_flags;              /* original job.copy flags; same-id opens must agree */
    _Atomic int copy_delete_done;             /* status stays running until source deletion finishes */
    _Atomic int copy_cleared;                 /* nothing unfinished of an ended copy is left (or it reached its place) */
    int copy_tree_gone;                       /* ... of what it made; its job directory may still be there */
    _Atomic int copy_told;                    /* its threads do not end: the failure is reported before the clean-up */
    /* Under mu. Files that have (or are just getting) their final name and are not in files_done yet, and whether every
     * file of a copy has: then a cancel comes too late and the copy ends as done (SPEC.md §15.5). */
    uint32_t names_n;
    int copy_late;
    dev_t base_dev;                 /* the drive `base` was made on (0: not yet) */
    _Atomic int into_there;                 /* the folder this job writes into (a single file's: the one around it) was seen */
    _Atomic dev_t into_dev;                 /* there, on this drive; missing folders are made again only in it */
    _Atomic int time_steps;         /* ava1_has_time: 1 the job's drive keeps every second, 2 it does not; 0 not asked yet */
    int names_mine;                 /* other unfinished jobs have given up what this one writes (job thread) */
    int tree_deleted;               /* load_from_disk: the folder it wrote to was deleted, and its drive is there */
    _Atomic int landed;             /* what the job made is in its place: never to be cleared (job thread) */
    ava1_mstore_t m;                /* the manifest; file ids index everything below */
    ava1_mstore_t m_in;             /* pages of a JobOpen still arriving */
    _Atomic int have_manifest;
    int replay_done;                /* the journal ended with JnlDone */
    uint16_t replay_status;         /* ... and this status */
    uint8_t manifest_hash[32];
    ava1_jnl_t jnl;
    ava1_bits_t done;               /* committed (small: synced; large: renamed) */
    ava1_lfile_t **lf;              /* per file_id; NULL for small files and directories */
    /* Large files with open descriptors, under j->mu. At most
     * ava1_lf_job_share() descriptors; an idle one is closed (and reopened on demand) to make room. */
    uint32_t *lfo, lfo_n, lfo_cap;
    uint32_t lf_fds;                /* descriptors held by this job's large files */
    int lf_wait;                    /* workers waiting for a descriptor slot: the job thread syncs early */
    int syncing;                    /* a batch is fsyncing the descriptors it took from lf (no eviction) */
    /* The ids that may hold large-file work (a non-NULL lf that is not idle): the batch,
     * commit and compaction scans walk this list, never the whole manifest, so their cost
     * follows the large files in flight, not the file count. May hold stale or duplicate
     * ids (a freed lf); lfl_snapshot sorts and filters them. Under j->mu. `lfl_all`: the
     * list could not grow, so the scans fall back to every manifest entry. */
    /* ---- durable-by-log (all under j->mu unless noted) ---- */
    pthread_mutex_t pack_mu;        /* one pack writer at a time: allocate the offset and pwrite */
    ava1_pseg_t *psegs;
    _Atomic uint32_t npsegs;
    uint32_t psegs_cap;     /* segment n is psegs[n]; the last one open is the tail */
    ava1_ploc_t *pend_loc;          /* parallel to pend_small */
    ava1_usw_t *usw;                /* queue of done files not yet swept, oldest first */
    uint32_t usw_head, usw_n, usw_cap;
    uint32_t usw_held;              /* entries running sweeps took: usw_head never goes below this */
    _Atomic uint32_t unswept_n;             /* usw + the ones a sweep holds */
    uint64_t unswept_bytes;         /* pack bytes of files not yet swept (pending ones included) */
    int ub_excluded;                /* those bytes do not count against the cross-job cap (a sticky sweep error, a recovery pass) */
    uint32_t sweeps_inflight;       /* sweeps queued or running (a compaction waits for none) */
    uint32_t sweep_queued;          /* sweep items queued or running */
    _Atomic int housekeeping;       /* the recovery pass holds this directory for a moment: a JobOpen takes it over */
    _Atomic int settled;
    uint32_t sweep_fail_n;          /* consecutive failed sweeps */
    uint64_t sweep_retry_ms;        /* no sweep is queued before this (backoff) */
    _Atomic int sweep_err;          /* sticky: the errno once failures pass SWEEP_FAIL_MAX; Status reports it */
    char sweep_msg[96];
    uint32_t *lfl;
    uint32_t lfl_n, lfl_cap;
    int lfl_all;
    /* Where the job thread's time goes, logged every few seconds (stderr.log): batches,
     * files, and microseconds spent in each step of the durability chain. */
    uint64_t st_batches, st_files, st_data_us, st_dirs_us, st_jnl_us, st_scan_us, st_commit_us,
        st_compact_us, st_compacts, st_log_ms;
    /* Preallocation, all workers (atomics): microseconds, bytes and files; one "slow" line per job. */
    uint64_t pre_us, pre_bytes;
    /* Commits run on the workers: `commits_inflight` (under mu) counts the
     * queued and running ones; a journal compaction waits until there are none. `jnl_mu`
     * serialises every journal append (the file offset and fsync order are one critical
     * section) and compaction; lock order: jnl_mu then mu. A commit's failure is recorded like
     * any worker's, `fail_journal` saying whether its Done must be journaled. */
    pthread_mutex_t jnl_mu;
    uint32_t commits_inflight;
    uint32_t commits_reading;       /* of those, the ones reading their file back (under mu): their workers do not count against want_workers */
    uint64_t jnl_compacted_len;     /* the journal's length right after the last compaction (job thread) */
    /* A drive whose batch fsync outlasts the credit window: once set (atomic,
     * never cleared) workers fsync each chunk right after writing it. The rate is measured
     * between batches: bytes_received at the end of the last one and when it ended. */
    int perchunk;
    uint64_t rate_bytes0, last_batch_end_ms;
    int fail_journal;
    uint32_t pre_files;
    int pre_slow_logged;
    uint32_t pre_reopens;  /* part files closed and opened again after their preallocation (atomic) */
    uint32_t pre_logged;   /* large files whose drive and preallocation were logged (atomic) */
    /* A copy's progress line (log_copy_progress): when it was last written, bytes then, lines so far. */
    uint64_t prog_ms, prog_bytes;
    uint32_t prog_lines;
    /* Whole-job totals for the end-of-job summary (never reset by the periodic line): the job
     * thread's scan/data/dirs/journal microseconds; commit is the sum over workers (atomic). */
    uint64_t start_us, tot_scan_us, tot_data_us, tot_dirs_us, tot_jnl_us, tot_commit_us, tot_batches, tot_files;
    int timing;                     /* the periodic stats line is on (opt-in, read once per job) */
    ava1_file_range_t *last_ranges; /* the last journal batch's ranges (resume check) */
    uint32_t last_ranges_n;
    uint64_t credit, outstanding;   /* granted; lane-frame bytes held */
    uint64_t credit_back;           /* freed, not yet returned to the sender */
    uint64_t bytes_received;
    _Atomic uint64_t bytes_durable;
    _Atomic uint32_t files_done;
    pthread_mutex_t mu;
    pthread_cond_t cv;              /* workers wait here for work */
    ava1_work_t *q_head, *q_tail;   /* worker queue */
    uint32_t q_len, q_busy_ticks, ticks;
    uint32_t *pend_small;           /* small files written, waiting for a sync batch */
    int *pend_fd;
    uint8_t (*pend_root)[32];       /* their BLAKE3 roots (re-read after a retried fsync) */
    uint32_t pend_n, pend_cap;
    uint32_t *batch_ids;            /* the small files of the sync batch now running: not pending, not yet done */
    uint32_t batch_n;
    struct ava1_claim *claims;      /* the small files workers are writing right now (ava1_apply.c) */
    uint32_t pend_n_fd;             /* of those, the ones holding an open descriptor (and a budget slot) */
    uint32_t batch_max;             /* small files per sync batch (tuned) */
    uint64_t last_batch_ms, unsynced_bytes;
    uint32_t roots_new;             /* FileRoots not yet journaled */
    _Atomic uint8_t lanes;                  /* live lanes of the attached session */
    /* The progress watchdog, all on the job thread but `frames_in` (under cmu): a
     * signature of everything that counts as the job moving, and when it last changed. */
    uint64_t frames_in;             /* lane frames admitted and control frames queued (cmu) */
    uint64_t prog_sig, prog_at_ms, prog_rx, prog_look_ms, prog_frames;
    uint32_t prog_limit_ms;
    int prog_list;                  /* what is waited for is the sender's file list */
    int prog_armed;
    int log_small;                  /* durable-by-log or per-file, decided once when the job is created */
    /* JF_READBACK (SPEC.md §13.5): each large file is read back from the drive before its commit. Taken
     * from the latest JobOpen (not part of the job's identity, never journaled); a job.copy sets it from
     * its own flags. Totals for the end-of-job line (atomics): files, bytes, microseconds, mismatches. */
    int readback;
    /* JF_REVERIFY (SPEC.md §11.5): taken from the latest JobOpen like readback. A resume under it keeps a
     * stored file by path and size whatever its mtime; the finished ones it kept are in `recheck` until
     * prepare hashes them against the new manifest's roots (only a match stays done). */
    int reverify;
    ava1_bits_t recheck;
    /* Finished files whose bytes were seen to match their root in `m` since the job is in memory (they arrived, or were
     * read): a session that comes back in the middle of a JF_REVERIFY attempt does not have them read once more. */
    ava1_bits_t proven;
    int tree_kept;                  /* a staged tree of an earlier run: it may hold files the journal does not call done */
    /* The key JnlOpen names as the job's opener (ext `owner`), kept so a compaction writes it again even
     * for a job recovery reopened under its all-zero key. */
    _Atomic int has_jnl_owner;
    uint8_t jnl_owner[32];
    uint64_t rb_files, rb_bytes, rb_us, rb_mismatches;
    uint64_t rb_read_us, rb_hash_us; /* summed over read-back threads: where the time went */
    uint64_t rb_live_bytes, rb_after_bytes; /* read back while files arrived / after their last byte (rb_us is the latter's wall time) */
    /* The live read-back's own threads (ava1_apply.c, "read-back"): started by the job thread at the first
     * durable range of a large file, joined by job_destroy. They wait on rb_cv, which each batch signals. */
    pthread_t rb_th[AVA1_READBACK_THREADS];
    uint32_t rb_th_n;
    uint64_t rb_min, rb_lagb;        /* the live reads' smallest piece and lag behind the write front (set at their start) */
    pthread_cond_t rb_cv;
    uint32_t rb_live_run;            /* live reads in flight (under mu): ava1_apply_quiesce waits for none */
    uint64_t rb_live_inflight;       /* ... and their bytes (under mu): part of the read-back's lag (pacing) */
    uint64_t rb_todo_ranges, rb_live_reads, rb_live_crowded; /* atomics, for the end-of-job line: ranges batches (and a
                                                              * resume) handed over, live reads done, of those with chunks waiting */
    /* Reading from the drive, not the page cache (atomics): reads whose pages were dropped from the cache
     * first (asked / done), reads made with O_DIRECT; the one line per job that says how. */
    uint64_t rb_drops, rb_drops_ok, rb_direct_reads;
    int rb_how_logged, rb_direct_err; /* ... and why O_DIRECT was refused, the last time it was */
    ava1_disk_t disk;                /* how this job uses its drive (ava1_tune.h); set when it is created */
    int rb_deferred;                 /* the live read-back fell behind once: later files wait for their commit (under mu) */
    uint64_t rb_deferred_files;      /* files left to their commit for that (under mu) */
    uint64_t rb_drop_us, rb_open_us; /* of rb_read_us: dropping pages; and, beside it, opening for direct I/O (atomics) */
    uint32_t rb_bufs;                /* read-back buffers in use, live and at commit (under mu; at most READBACK_STRIPES) */
    /* Pacing (ava1_apply.c, "pacing"): the job thread holds the sender's credit back while the live read-back
     * lags too far behind the batches. rb_pacing under mu (give_back reads it); the rest is the job thread's,
     * the totals atomics for the end-of-job line. */
    int rb_pacing;
    uint64_t rb_pace_since_ms, rb_pace_check_ms, rb_pace_check_read, rb_pace_off_until_ms;
    uint64_t rb_pace_holds, rb_pace_ms, rb_pace_letgo, rb_lag_max;
    int rb_keep_looked;              /* the read-back this process kept of the job's files was looked up (job thread) */
    int resumed;                    /* decided at open (journal replay) or at an attach that finds durable work; never per re-arm */
    uint64_t prog_gen;              /* the attach generation `resumed` was last decided under */
    uint32_t tune_ticks, tune_busy; /* queue occupancy since the last tuning step */
    uint32_t calls_left;            /* outstanding AVA1_W_CALL items (ava1_apply_parallel) */
    int ev_end, ev_resume;          /* control events for the job thread */
    uint64_t ev_gen;                /* the attach the last of them came under (0: a local caller) */
    uint32_t end_files;
    uint64_t end_bytes;
    uint8_t end_hash[32];
    void (*on_events)(ava1_job_t *j);  /* set by the receiver */
    void (*on_tick)(ava1_job_t *j);    /* set by the sender roles (Tasks 18-19) */
    _Atomic(void *) role;                     /* the sender state of JOB_DOWNLOAD / JOB_COPY */
    void (*role_free)(ava1_job_t *j);
    pthread_t thread;               /* the job thread: events, sync batches, commits, status */
    int thread_started;
    pthread_t workers[16];
    uint8_t nworkers, want_workers;
    uint32_t busy;                  /* workers applying right now */
    ava1_wtune_t tune;
    uint64_t tune_ms;
    uint64_t status_ms;             /* when the last Status went out (atomic: beat_jobs sends them while the job thread is busy) */
    uint64_t work, work_told;       /* counts up while long work goes on (atomic); what it was at beat_jobs' last Status */
    uint32_t applied_since_tune;
    _Atomic(ava1_emit_fn) emit;
    void *emit_ctx;
    _Atomic uint16_t final_status;
    int durable_ok;                  /* the final rename, parent sync and Done append succeeded */
    /* What did not arrive as it was read (SPEC.md §13.6), for the application to show (atomics; receivers and
     * senders count them): 1 MiB blocks asked for again, each time counted, and files asked for again from their
     * first byte. The tallies, under mu, end a job whose blocks or files never arrive right. They live as long
     * as the job, so a session that drops now and then does not start them over. root_wait_ms: the first
     * lf->root_wait_ms to come, 0 for none. commit_again: a file's newer root came while the older one was being
     * compared, so the job thread looks for files to commit without waiting for a batch. */
    uint64_t damaged_blocks, files_restarted;
    ava1_tally_t bad_blocks, bad_files;
    uint64_t root_wait_ms;
    int commit_again;
    char message[128];
    /* ---- the wire (ava1_data.c) ----
     * `cmu` is a leaf lock: held for a few field updates only, never across I/O and never
     * while taking another lock. The two orders are T.mu -> cmu (attach, park, reap reads)
     * and j->mu -> cmu (a job thread checking the wire state); never the reverse. Reader
     * threads take cmu and never mu, so a job busy with its disk (mu is held across opens,
     * fallocate and journal compaction) cannot stall a session's reader. Under cmu:
     * `attached` and `sid` (also written under the table lock, so either lock reads them),
     * the sender's credit as this side counts it, the held lane frames and the control
     * inbox. */
    pthread_mutex_t cmu;
    pthread_cond_t ccv;               /* the feeder waits here */
    int ready;                        /* the attached session has its map: lane frames go on */
    uint64_t w_avail;                 /* lane-frame bytes the sender may still send */
    int has_first_seq;                /* the last ManifestEnd said the number of its run's first lane frame: */
    uint32_t first_seq;               /* an earlier one is of an earlier run and names files by that run's list */
    uint64_t w_grant;                 /* the largest credit granted (admission's pre-read bound) */
    uint64_t att_gen;                 /* bumped per attach; a feeder batch records the one it was taken under */
    uint64_t att_ms;                  /* when that attach was (ava1_mono_ms) */
    int att_granted;                  /* the attached session has been told its grant: credit freed since comes on top of it */
    uint64_t answer_gen;              /* the attach whose file list the job thread took last: only that session gets the
                                       * map and a JobDone(OK), which are about the list it sent */
    ava1_inframe_t *held_head, *held_tail; /* lane frames, in arrival order */
    ava1_inframe_t *in_head, *in_tail;     /* control frames, in arrival order */
    size_t in_bytes;
    int in_overflow;                  /* the inbox was full: the job ends with in_over_status */
    uint16_t in_over_status;          /* the overflow's status; 0 = AVA1_ERR_PROTOCOL */
    int in_oom;                       /* a lane frame could not be allocated: the job ends INTERNAL */
    int feed_stop;
    pthread_t feeder;                 /* applies held frames and control frames (receiver jobs) */
    int feeder_started;
    /* Sender roles: control frames from the receiving peer, and lane changes.
     * Both run on a reader thread (or under the table lock): they must not block. */
    int (*on_frame)(ava1_job_t *j, uint8_t type, const uint8_t *body, size_t len);
    void (*on_lane_change)(ava1_job_t *j, uint16_t lane, int up);
};

/* Long work of the job's threads went on by a step (a file looked at, a MiB read): see beat_jobs in ava1_data.c. */
static inline void ava1_job_worked(ava1_job_t *j) { __atomic_add_fetch(&j->work, 1, __ATOMIC_RELAXED); }

ava1_job_t *ava1_job_find(const uint8_t id[16]); /* referenced, or NULL */
/* Referenced; NULL when full. Created detached and stamped parked now, so a job nobody
 * attaches is collected like any parked one. */
ava1_job_t *ava1_job_create(const uint8_t id[16], const uint8_t owner[32]);
/* Like ava1_job_create, but attached to session `sid` before it is listed (NULL: detached). */
/* What the job table tells others of a job: where it writes, and what it is. Set when it has been created, before anything else. */
void ava1_job_name(ava1_job_t *j, uint8_t kind, const char *root, const ava1_place_t *place);
ava1_job_t *ava1_job_create_attached(const uint8_t id[16], const uint8_t owner[32], const uint8_t *sid);
/* Under the table lock: the listed job `id`, referenced and attached to `sid` (not parked);
 * NULL when it is not listed. Find and attach are one step, so the reaper cannot unlist a
 * job between them. */
ava1_job_t *ava1_job_find_attach(const uint8_t id[16], const uint8_t sid[16]);
/* The same for a job already in hand: 0, or -1 when it is no longer listed. The in-hand
 * equivalent of ava1_job_find_attach (the same listed check under the same lock), for a
 * caller that already holds a reference (Resume in ava1_data.c). */
int ava1_job_attach_sid(ava1_job_t *j, const uint8_t sid[16]);
void ava1_job_put(ava1_job_t *j);
/* For reader threads: drops a reference, never freeing the job on this thread (freeing
 * joins its threads); the last reference is dropped on a short-lived thread. */
void ava1_job_put_nowait(ava1_job_t *j);
/* fn(j, ctx) for every listed job, under the table lock: fn must not block or take it. */
void ava1_job_foreach(void (*fn)(ava1_job_t *j, void *ctx), void *ctx);
void ava1_job_park_session(const uint8_t sid[16]); /* every job attached to sid detaches */
/* One job: detaches it and stamps it parked (a job refused at attach must not stay
 * attached to the session that got the refusal). */
void ava1_job_park(ava1_job_t *j);
/* Frees parked jobs older than the park age (data cfg park_ms; finished ones after ended_ms). */
void ava1_job_reap(uint64_t now_ms);
void ava1_job_free_all(void);
int ava1_job_none(void); /* no job is listed, and none that was is still being closed */
unsigned ava1_job_count(void); /* jobs in the table now (diagnostics, the soak test) */
/* The destination of a job that is listed, or was and is still being closed: 1 (*copy: it is a local copy's), or 0 when
 * there is none. */
int ava1_job_root_of(const uint8_t id[16], int *copy, char *out, size_t cap);
/* A job that has left the table still has files open in a destination that overlaps `root`, or clears it. */
int ava1_job_root_retiring(const uint8_t id[16], const char *root, const ava1_place_t *at);
int ava1_job_retiring(const uint8_t id[16]); /* the job `id` has left the table, and its end is not through yet */
void ava1_job_free_one(const uint8_t id[16]);      /* unlists it and drops the table's reference */
/* Takes the caller's reference. When only the table and the caller hold the job, unlists
 * it and frees it now (its threads joined, its files closed) and returns 0; otherwise drops
 * the caller's reference and returns -1 (someone else may still be running it). */
int ava1_job_retire(ava1_job_t *j);
/* The same for a transfer that has ended and settled, whether or not its session is still there: 0 = freed,
 * the caller's reference with it; -1 = not such a job (or somebody else holds it), the reference is kept. */
int ava1_job_retire_ended(ava1_job_t *j);
/* ava1_job_retire for a job no session drives (#444: another device takes it over). Takes the
 * caller's reference. 0 = retired; -1 = a session is attached to it; -2 = someone else holds
 * it for the moment or its files are still settling (try again). */
int ava1_job_retire_parked(ava1_job_t *j);
/* The receive budget is short: the upload parked longest leaves the table, as it does after the park age (its journal
 * stays, a later JobOpen resumes it). 1, or 0 when there is none. */
int ava1_job_evict_parked(void);
/* Unlists `j` itself (never another job that holds its id by then) and drops the table's
 * reference; the caller's stays, and its ava1_job_put may free the job. parked_only: not while a
 * session drives it. 0 = unlisted; -1 = a session is attached to it; -2 = it was no longer listed. */
int ava1_job_unlist(ava1_job_t *j, int parked_only);
void ava1_job_emit(ava1_job_t *j, uint8_t type, uint8_t flags, const uint8_t *body, size_t len);

/* Control-frame bytes queued across all jobs (their inboxes and the frames behind a
 * JobOpen still opening), one global counter: a flood past it is
 * refused with ERR_BUSY instead of exhausting memory. ava1_ctl_take charges `len` and
 * returns 0, or returns -1 when it would pass ava1_data_cfg_t.ctl_cap (0 = AVA1_CTL_CAP)
 * and charges nothing. ava1_ctl_give returns the bytes when a frame leaves a queue. */
#define AVA1_CTL_CAP (64u << 20)
int ava1_ctl_take(size_t len);
void ava1_ctl_give(size_t len);

#endif
