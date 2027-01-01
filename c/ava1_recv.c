#include "ava1_recv.h"
#include "ava1_send.h"
#include "ava1_server.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#ifdef __linux__
#include <sys/vfs.h> /* statfs */
#endif
#include <time.h>
#include <unistd.h>

#include "ava1_apply.h"
#include "ava1_b3.h"
#include "ava1_copy.h"
#include "ava1_data.h"
#include "ava1_internal.h"
#include "ava1_platform.h"
#include "ava1_thread.h"
#include "blake3.h"

#define MAP_ITEMS 2000u /* items per JobMap page: 2,000 ranges of 24 bytes fit a control frame */
#define CREDIT_WANT (64ull << 20)
#define CREDIT_MIN (8ull << 20)

/* ---- replay ------------------------------------------------------------------------ */

typedef struct {
    ava1_job_t *j;
    int opened;
    int nomem; /* what a record says could not be kept: the job is not taken up now, rather than with that part missing */
    /* durable-by-log: done files not yet swept, and the pack ranges that hold them (SPEC.md §15.7) */
    ava1_bits_t unswept;
    ava1_pack_ref_t *refs;
    uint32_t nrefs, cap_refs;
} replay_t;

static void replay_free(replay_t *r) {
    ava1_bits_free(&r->unswept);
    free(r->refs);
    r->refs = NULL;
    r->nrefs = r->cap_refs = 0;
}

static void ref_push(replay_t *r, const ava1_pack_ref_t *p) {
    if (r->nrefs == r->cap_refs) {
        uint32_t c = r->cap_refs ? r->cap_refs * 2 : 16;
        ava1_pack_ref_t *q = realloc(r->refs, (size_t)c * sizeof *q);
        if (!q) {
            r->nomem = 1;
            return;
        }
        r->refs = q;
        r->cap_refs = c;
    }
    r->refs[r->nrefs++] = *p;
}

/* Refs with no unswept file left in their span are dropped. */
static void refs_prune(replay_t *r) {
    uint32_t i, k = 0;
    for (i = 0; i < r->nrefs; i++) {
        uint64_t f;
        int live = 0;
        for (f = r->refs[i].first_file; f < (uint64_t)r->refs[i].first_file + r->refs[i].count && !live; f++)
            live = f < r->j->m.n && ava1_bits_get(&r->unswept, (uint32_t)f);
        if (live) r->refs[k++] = r->refs[i];
    }
    r->nrefs = k;
}

/* Marks the files of FileRun runs unswept (set != 0) or swept. */
static void unswept_runs(replay_t *r, const uint8_t *p, uint32_t len, int set) {
    ava1_r_t it;
    ava1_file_run_t run;
    ava1_r_init(&it, p, len);
    while (ava1_file_run_next(&it, &run) == 1) {
        uint64_t f;
        for (f = run.first; f < (uint64_t)run.first + run.count && f < r->j->m.n; f++) {
            if (set) ava1_bits_set(&r->unswept, (uint32_t)f);
            else ava1_bits_clear(&r->unswept, (uint32_t)f);
        }
    }
}

/* To be read back when the job is taken up (resume_check). 0, or -1 out of memory. */
static int check_range(ava1_job_t *j, const ava1_file_range_t *g) {
    ava1_file_range_t *a = realloc(j->last_ranges, (j->last_ranges_n + 1) * sizeof *a);
    if (!a) return -1;
    j->last_ranges = a;
    j->last_ranges[j->last_ranges_n++] = *g;
    return 0;
}

static void forget_ranges(ava1_job_t *j) {
    free(j->last_ranges);
    j->last_ranges = NULL;
    j->last_ranges_n = 0;
}

/* how: 0 adds only; 1 also remembers each range (a batch's); 2 remembers each range's last
 * group (a snapshot's: the batch that wrote them is gone, its tail is what a crash tears). */
static void add_ranges(replay_t *r, const uint8_t *p, uint32_t len, int how) {
    ava1_job_t *j = r->j;
    ava1_r_t it;
    ava1_file_range_t g;
    ava1_r_init(&it, p, len);
    while (ava1_file_range_next(&it, &g) == 1) {
        ava1_lfile_t *lf;
        if (g.file_id >= j->m.n || j->m.e[g.file_id].kind != AVA1_ENTRY_FILE || g.len == 0) continue;
        if (!(lf = ava1_lfile_get(j, g.file_id)) || ava1_rset_add(&lf->durable, g.offset, g.offset + g.len) != 0) {
            r->nomem = 1;
            return;
        }
        if (how == 2) {
            uint64_t end = g.offset + g.len, tail = (end - 1) / AVA1_GROUP_LEN * AVA1_GROUP_LEN;
            if (tail > g.offset) {
                g.len = end - tail;
                g.offset = tail;
            }
        }
        if (how && check_range(j, &g) != 0) r->nomem = 1;
    }
}

static void add_done(ava1_job_t *j, const uint8_t *p, uint32_t len) {
    ava1_r_t it;
    ava1_file_run_t r;
    ava1_r_init(&it, p, len);
    while (ava1_file_run_next(&it, &r) == 1) {
        uint64_t f;
        for (f = r.first; f < (uint64_t)r.first + r.count && f < j->m.n; f++) {
            if (j->m.e[f].kind != AVA1_ENTRY_FILE) continue;
            ava1_bits_set(&j->done, (uint32_t)f);
            if (j->lf[f]) ava1_rset_clear(&j->lf[f]->durable); /* a done file drops its ranges */
        }
    }
}

static void add_roots(replay_t *r, const uint8_t *p, uint32_t len) {
    ava1_job_t *j = r->j;
    ava1_r_t it;
    ava1_root_item_t x;
    ava1_r_init(&it, p, len);
    while (ava1_root_item_next(&it, &x) == 1) {
        ava1_lfile_t *lf;
        if (x.file_id >= j->m.n || j->m.e[x.file_id].kind != AVA1_ENTRY_FILE) continue;
        if (!(lf = ava1_lfile_get(j, x.file_id))) {
            r->nomem = 1;
            return;
        }
        memcpy(lf->root, x.root, 32);
        lf->has_root = lf->root_journaled = 1;
        lf->root_gen = UINT64_MAX; /* no session's: it may finish the file, never start it over */
    }
}

static void forget_file(ava1_job_t *j, uint32_t i) {
    ava1_bits_clear(&j->done, i);
    if (j->lf[i]) {
        ava1_rset_clear(&j->lf[i]->durable);
        ava1_rset_clear(&j->lf[i]->rb_todo);
        ava1_rset_clear(&j->lf[i]->rb_done);
        j->lf[i]->has_root = j->lf[i]->root_journaled = 0;
    }
}

/* The journal of another job, another root or another kind of job is not ours: refusing
 * its Open leaves nothing replayed, and the job starts afresh. */
static int replay_one(replay_t *r, uint8_t kind, const uint8_t *body, size_t len) {
    ava1_job_t *j = r->j;
    if (!r->opened && kind != AVA1_JNL_OPEN) return 1;
    switch (kind) {
    case AVA1_JNL_OPEN: {
        ava1_jnl_open_t o;
        if (r->opened || ava1_jnl_open_decode(body, len, &o) != 0 || memcmp(o.job_id, j->id, 16) != 0 ||
            o.kind != j->kind || o.flags != j->flags || o.root_len != strlen(j->root) ||
            memcmp(o.root, j->root, o.root_len) != 0)
            return 1;
        memcpy(j->manifest_hash, o.manifest_hash, 32);
        if (o.has_owner && (!j->has_jnl_owner || memcmp(j->jnl_owner, o.owner, 32) != 0)) { /* (read a second time it is the same) */
            memcpy(j->jnl_owner, o.owner, 32);
            j->has_jnl_owner = 1;
        }
        j->staged = o.staged & 1;
        j->dest_held = (o.staged & AVA1_STAGED_HELD) != 0;
        r->opened = 1;
        return 0;
    }
    case AVA1_JNL_BATCH: {
        ava1_jnl_batch_t b;
        if (ava1_jnl_batch_decode(body, len, &b) != 0) return 1;
        if (b.ranges_count) forget_ranges(j); /* only the last batch that wrote ranges is checked */
        add_ranges(r, b.ranges, b.ranges_len, 1);
        add_roots(r, b.roots, b.roots_len);
        add_done(j, b.files, b.files_len);
        if (b.has_pack_segment && b.has_pack_offset && b.has_pack_len) {
            /* a logged batch: its files are durable through the log until a JnlSweep says otherwise */
            ava1_pack_ref_t ref;
            ava1_r_t it;
            ava1_file_run_t run;
            uint32_t lo = UINT32_MAX, hi = 0;
            unswept_runs(r, b.files, b.files_len, 1);
            ava1_r_init(&it, b.files, b.files_len);
            while (ava1_file_run_next(&it, &run) == 1) {
                if (run.first < lo) lo = run.first;
                if (run.count && run.first + run.count - 1 > hi) hi = run.first + run.count - 1;
            }
            if (lo != UINT32_MAX) {
                ref.segment = b.pack_segment;
                ref.offset = b.pack_offset;
                ref.len = b.pack_len;
                ref.first_file = lo;
                ref.count = hi - lo + 1;
                ref_push(r, &ref);
            }
        }
        return 0;
    }
    case AVA1_JNL_RESET: {
        ava1_jnl_reset_t x;
        if (ava1_jnl_reset_decode(body, len, &x) != 0) return 1;
        if (x.file_id < j->m.n) {
            forget_file(j, x.file_id);
            ava1_bits_clear(&r->unswept, x.file_id);
            j->replay_done = 0; /* after a Done: a recovery lost this file, so the job is not done */
        }
        return 0;
    }
    case AVA1_JNL_SWEEP: {
        ava1_jnl_sweep_t x;
        if (ava1_jnl_sweep_decode(body, len, &x) != 0) return 1;
        unswept_runs(r, x.files, x.files_len, 0);
        return 0;
    }
    case AVA1_JNL_SNAPSHOT: {
        ava1_jnl_snapshot_t s;
        uint32_t i;
        if (ava1_jnl_snapshot_decode(body, len, &s) != 0) return 1;
        /* Fail closed: unswept/segments streams that do not parse in full end the replay (a torn record),
         * never read as "everything is swept". */
        {
            uint32_t cnt;
            if ((s.has_unswept && ava1_file_run_count(s.unswept, s.unswept_len, &cnt) != 0) ||
                (s.has_segments && ava1_pack_ref_count(s.segments, s.segments_len, &cnt) != 0))
                return 1;
        }
        for (i = 0; i < j->m.n; i++) forget_file(j, i);
        forget_ranges(j);
        add_ranges(r, s.ranges, s.ranges_len, 2);
        add_roots(r, s.roots, s.roots_len);
        add_done(j, s.done, s.done_len);
        for (i = 0; i < j->m.n; i++) ava1_bits_clear(&r->unswept, i);
        r->nrefs = 0;
        if (s.has_unswept) unswept_runs(r, s.unswept, s.unswept_len, 1);
        if (s.has_segments) {
            ava1_r_t it;
            ava1_pack_ref_t ref;
            ava1_r_init(&it, s.segments, s.segments_len);
            while (ava1_pack_ref_next(&it, &ref) == 1) ref_push(r, &ref);
        }
        return 0;
    }
    case AVA1_JNL_DONE: {
        ava1_jnl_done_t d;
        if (ava1_jnl_done_decode(body, len, &d) != 0) return 1;
        j->replay_done = 1;
        j->replay_status = d.status;
        return 0;
    }
    default:
        return 1;
    }
}

static int replay(void *ctx, uint8_t kind, const uint8_t *body, size_t len) {
    replay_t *r = ctx;
    int rc = replay_one(r, kind, body, len);
    return r->nomem ? -ENOMEM : rc;
}

/* files_done and bytes_durable from the state. Caller holds j->mu or owns the job alone. */
static void recount(ava1_job_t *j) {
    uint32_t i;
    j->files_done = 0;
    j->bytes_durable = 0;
    for (i = 0; i < j->m.n; i++) {
        if (j->m.e[i].kind != AVA1_ENTRY_FILE) continue;
        if (ava1_bits_get(&j->done, i)) {
            j->files_done++;
            j->bytes_durable += j->m.e[i].size;
        } else if (j->lf[i]) {
            j->bytes_durable += ava1_rset_covered(&j->lf[i]->durable);
        }
    }
}

static int alloc_state(ava1_job_t *j) {
    j->lf = calloc((size_t)j->m.n + 1, sizeof *j->lf);
    ava1_lflist_reset(j, 0);
    return (j->lf && ava1_bits_init(&j->done, j->m.n) == 0 && ava1_bits_init(&j->proven, j->m.n) == 0) ? 0 : -1;
}

static void free_lf(ava1_job_t *j, uint32_t id, ava1_lfile_t *lf) {
    if (!lf) return;
    ava1_lf_close_fds(j, id, lf); /* the descriptors and their slots in the large-file budget */
    ava1_rset_clear(&lf->written);
    ava1_rset_clear(&lf->durable);
    ava1_rset_clear(&lf->rb_todo);
    ava1_rset_clear(&lf->rb_done);
    free(lf);
}

/* Back to "nothing known": the job starts afresh. */
static void drop_state(ava1_job_t *j) {
    uint32_t i;
    ava1_jnl_close(&j->jnl);
    if (j->lf)
        for (i = 0; i < j->m.n; i++) free_lf(j, i, j->lf[i]);
    free(j->lf);
    j->lf = NULL;
    ava1_lflist_reset(j, 0);
    ava1_bits_free(&j->done);
    memset(&j->done, 0, sizeof j->done);
    ava1_bits_free(&j->proven);
    ava1_mstore_free(&j->m);
    forget_ranges(j);
    j->have_manifest = j->replay_done = j->staged = j->dest_held = 0;
}

static int not_there(int e) { return e == ENOENT || e == ENOTDIR; }
/* ... nor can it ever be: making it meets the same error, and says so. */
static int never_there(int e) { return not_there(e) || e == ENAMETOOLONG || e == ELOOP || e == EACCES || e == EPERM; }
static int dir_has_entries(const char *p);

/* Nothing is where a new folder is to go: no such name, or the empty folder that holds its place. */
static int place_free(const ava1_job_t *j) {
    struct stat st;
    if (lstat(j->root, &st) != 0) return not_there(errno);
    return S_ISDIR(st.st_mode) && !dir_has_entries(j->root);
}

/* The statuses that end a job for good, as for one still in memory (ava1_recv_open): done, or a
 * destination the job must not touch. Any other (an I/O failure at a commit or at the end) is
 * where its last run stopped, and a JobOpen takes it up again from its journal. */
static int done_is_final(uint16_t status) {
    return status == AVA1_STATUS_OK || status == AVA1_ERR_EXISTS || status == AVA1_ERR_CROSS_DEVICE;
}

/* A job whose progress cannot be used, and whose journal says it staged and held <root>: 1 when <root> is
 * its finished folder, 0 when it is not, -1 when that cannot be seen now. Then <root> has entries (while the job stages, it is our empty lock folder) and the
 * .ava-part is gone, or the journal has the Done (`ended_ok`), whatever has taken that name since. */
static int landed_before(const ava1_job_t *j, int ended_ok) {
    char part[AVA1_PATH_CAP];
    struct stat st;
    struct dirent *de;
    DIR *d;
    int any = 0, err = 0;
    snprintf(part, sizeof part, "%s.ava-part", j->root);
    if (!ended_ok) {
        if (lstat(part, &st) == 0) return 0;
        if (errno != ENOENT) return -1;
    }
    if (lstat(j->root, &st) != 0) return errno == ENOENT ? 0 : -1;
    if (!S_ISDIR(st.st_mode)) return 0;
    if (!(d = opendir(j->root))) return -1;
    while (!any && (de = ava1_next_entry(d, &err)) != NULL) any = strcmp(de->d_name, ".") != 0 && strcmp(de->d_name, "..") != 0;
    closedir(d);
    return any ? 1 : err ? -1 : 0;
}

#define LOAD_UNRECOVERED (-2) /* load_from_disk: it could not be read or recovered now; the directory must stay */
#define LOAD_UNREAD (-3)      /* load_once: a read error */
#define LOAD_AWAY (-4)        /* the drive its files are on is not connected; the directory must stay */
#define LOAD_SHARED (-5)      /* the .ava-part it names is another upload's too: whose files are in it, nobody can tell */

/* What it means that a file of the job's own could not be used (`rc` as from ava1_jnl_open). */
static int load_error(int rc) {
    if (rc == -ENOENT || rc == -ENOTDIR || rc == AVA1_JNL_DAMAGED) return -1;
    return rc == AVA1_JNL_STUCK || ava1_try_later(-rc) ? LOAD_UNRECOVERED : LOAD_UNREAD;
}

static void drop_state(ava1_job_t *j);
static int owner_is_recovery(const uint8_t owner[32]);
static int folder_deleted(const ava1_job_t *j);

/* A new folder that is not finished: its .ava-part is this job's alone, unless another unfinished job's journal names it too.
 * (An older version let that happen when somebody had deleted the folder in between.) 0, LOAD_SHARED or LOAD_UNRECOVERED;
 * -1 when the other one is a local copy, which nobody can discard: then this job starts over, and clears it away. */
static int tree_ours(const ava1_job_t *j) {
    const char *jobs = ava1_data_cfg()->jobs_dir, *self = strrchr(j->dir, '/');
    char part[AVA1_PATH_CAP];
    int rc;
    struct stat st;
    const int ended = j->replay_done && j->replay_status == AVA1_STATUS_OK;
    if (!j->staged || (j->flags & AVA1_JF_SINGLE_FILE) || !jobs[0] || !self) return 0;
    snprintf(part, sizeof part, "%s.ava-part", j->root);
    /* Once it has ended, its own .ava-part is <root>. With that deleted, what has the name now is not its tree: looked into, files of
     * somebody else would count as its own. */
    if (ended && (lstat(j->root, &st) == 0 || lstat(part, &st) != 0)) return 0;
    if ((rc = ava1_part_shared(jobs, self + 1, part, 0)) != 0) return rc == 1 ? LOAD_SHARED : LOAD_UNRECOVERED;
    if (ended) return -1;
    return (rc = ava1_part_shared(jobs, self + 1, part, 1)) != 0 ? rc == 1 ? -1 : LOAD_UNRECOVERED : 0;
}

static int load_once(ava1_job_t *j) {
    uint8_t *blob, hash[32];
    size_t len;
    int rc;
    replay_t r;
    memset(&r, 0, sizeof r);
    r.j = j;
    if ((rc = ava1_manifest_file_read(j->dir, &blob, &len)) != 0) return load_error(rc);
    rc = ava1_mstore_from_blob(&j->m, blob, len);
    free(blob);
    if (rc != 0 && rc != AVA1_E_IO) return -1; /* it does not parse */
    if (rc != 0 || alloc_state(j) != 0 || ava1_bits_init(&r.unswept, j->m.n) != 0) {
        replay_free(&r);
        return LOAD_UNRECOVERED; /* no memory */
    }
    if ((rc = ava1_jnl_open(&j->jnl, j->dir, replay, &r)) != 0 || !r.opened) {
        replay_free(&r);
        return rc ? load_error(rc) : -1;
    }
    ava1_mstore_hash(&j->m, hash);
    if (memcmp(hash, j->manifest_hash, 32) != 0) { /* a crash between the two writes */
        replay_free(&r);
        return -1;
    }
    /* (With another drive in its place it begins anew there, as its sender asks.) */
    if (ava1_drive_away(j->dir, j->root, j->flags) == 1 || (rc = tree_ours(j)) != 0) {
        replay_free(&r);
        return rc ? rc : LOAD_AWAY;
    }
    j->have_manifest = 1;
    /* A journaled Done(ERR_IO) is not an answer: the map is the replayed state, and the commit or
     * rename that failed runs again (reconcile finds a file whose rename went through). Before, a
     * resume was told every file was done and got the same failure, every time. */
    if (j->replay_done && !done_is_final(j->replay_status)) j->replay_done = 0;
    /* A new folder that found its place taken has its files. The place is free now: it goes there. */
    if (j->replay_done && j->replay_status == AVA1_ERR_EXISTS && j->staged && !(j->flags & AVA1_JF_SINGLE_FILE) && place_free(j))
        j->replay_done = 0;
    /* Durable-by-log recovery (§4): the files the journal calls done but not yet swept are made again from
     * the pack log where a crash lost them, and swept, before anything is counted or answered. */
    refs_prune(&r);
    snprintf(j->base, sizeof j->base, "%s%s", j->root, j->staged ? ".ava-part" : "");
    j->tree_deleted = folder_deleted(j);
    if (ava1_pack_recover(j, &r.unswept, r.refs, r.nrefs, !owner_is_recovery(j->owner)) != 0) {
        replay_free(&r);
        return LOAD_UNRECOVERED;
    }
    replay_free(&r);
    j->tree_kept = 1;
    recount(j);
    /* Decided once, here, from the replayed journal: a job that already holds done or partial files is a
     * resume, and its sender may hash or skip them for a long time without a frame. */
    j->resumed = j->files_done > 0 || j->bytes_durable > 0;
    return 0;
}

/* ---- the drive a job writes to ----
 * One that is not plugged in leaves its empty mount point: a folder like any other, on the console's own drive. So where the
 * job's drive was mounted is noted in the job's own folder (a device's number changes with every mount). Without that drive
 * the job is not taken up: its finished files would count as deleted, and everything be sent again, to the wrong place. */

#define DRIVE_NOTE "drive"
char ava1_recv_test_mount[AVA1_MAX_PATH + 1];

static int dir_has_entries(const char *p) {
    DIR *d = opendir(p);
    struct dirent *de;
    int err = 0, any = 0;
    if (!d) return errno != ENOENT && errno != ENOTDIR; /* it is there, and cannot be read */
    while (!any && (de = ava1_next_entry(d, &err)) != NULL) any = strcmp(de->d_name, ".") != 0 && strcmp(de->d_name, "..") != 0;
    closedir(d);
    return any || err;
}

/* Something is mounted at `p`. */
int ava1_is_mount(const char *p) {
    char up[AVA1_PATH_CAP];
    struct stat a, b;
    if (ava1_recv_test_mount[0] && strcmp(p, ava1_recv_test_mount) == 0) return dir_has_entries(p);
    ava1_parent_of(p, up, sizeof up);
    return stat(p, &a) == 0 && stat(up, &b) == 0 && a.st_dev != b.st_dev;
}

/* The mount point `dir` lies under: "/" when it is on no drive of its own. */
void ava1_mount_of(const char *dir, char *out, size_t cap) {
    char up[AVA1_PATH_CAP];
    snprintf(out, cap, "%s", dir);
    while (strcmp(out, "/") != 0 && !ava1_is_mount(out)) {
        ava1_parent_of(out, up, sizeof up);
        snprintf(out, cap, "%s", up);
    }
}

static void into_of(const char *root, uint32_t flags, char *out, size_t cap) {
    if (flags & AVA1_JF_SINGLE_FILE) ava1_parent_of(root, out, cap);
    else snprintf(out, cap, "%s", root);
}

static size_t drive_noted(const char *job_dir, char *out, size_t cap, uint64_t *size) {
    char p[760], b[AVA1_PATH_CAP + 24];
    ssize_t n = 0;
    size_t l, k;
    int fd;
    if (size) *size = 0;
    out[0] = 0;
    snprintf(p, sizeof p, "%s/" DRIVE_NOTE, job_dir);
    if ((fd = open(p, O_RDONLY | O_NOFOLLOW)) >= 0) {
        n = pread(fd, b, sizeof b - 1, 0);
        close(fd);
    }
    if (n <= 0) return 0;
    b[n] = 0;
    l = strlen(b);
    if (b[0] != '/' || l >= cap) return 0; /* a power cut has left it so: it says nothing */
    if (l < (size_t)n) { /* behind the path: the drive's size */
        uint64_t v = 0;
        for (k = l + 1; k < (size_t)n && b[k] >= '0' && b[k] <= '9'; k++) v = v * 10 + (uint64_t)(b[k] - '0');
        if (k != (size_t)n || k == l + 1) return 0;
        if (size) *size = v;
    }
    memcpy(out, b, l + 1);
    return l;
}

/* How large the drive is that is mounted at `mount`, 0 when that is not known: two sticks in one port are told apart by it. */
static uint64_t drive_size(const char *mount) {
    struct statvfs s;
    if (strcmp(mount, "/") == 0 || statvfs(mount, &s) != 0) return 0;
#ifdef __linux__
    {
        struct statfs f;
        if (statfs(mount, &f) != 0 || f.f_type == 0x2fc12fc1) return 0; /* ZFS: its size is what is free and used just now */
    }
#endif
    return (uint64_t)s.f_blocks * (uint64_t)s.f_frsize;
}

/* Best effort: without a note the job is taken up as it always was. */
static void note_drive(const ava1_job_t *j) {
    char dir[AVA1_PATH_CAP], now[AVA1_PATH_CAP], was[AVA1_PATH_CAP], p[600], tmp[620], b[AVA1_PATH_CAP + 24];
    uint64_t size, had;
    size_t n;
    int fd, ok;
    into_of(j->root, j->flags, dir, sizeof dir);
    ava1_mount_of(dir, now, sizeof now);
    size = drive_size(now);
    (void)drive_noted(j->dir, was, sizeof was, &had);
    if (strcmp(now, was) == 0 && size == had) return;
    n = strlen(now);
    memcpy(b, now, n + 1);
    if (size) n += 1 + (size_t)snprintf(b + n + 1, 22, "%llu", (unsigned long long)size);
    snprintf(p, sizeof p, "%s/" DRIVE_NOTE, j->dir);
    snprintf(tmp, sizeof tmp, "%s.tmp", p);
    if ((fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC | O_NOFOLLOW, 0644)) < 0) return;
    ok = pwrite(fd, b, n, 0) == (ssize_t)n && fsync(fd) == 0;
    if (close(fd) != 0 || !ok || rename(tmp, p) != 0) (void)unlink(tmp);
}

int ava1_drive_away(const char *job_dir, const char *root, uint32_t flags) {
    char was[AVA1_PATH_CAP], dir[AVA1_PATH_CAP], part[AVA1_PATH_CAP];
    uint64_t size = 0, now;
    const int noted = drive_noted(job_dir, was, sizeof was, &size) != 0;
    /* Something is mounted there. It is that drive, as far as one can tell, unless it has another size. */
    if (noted && (strcmp(was, "/") == 0 || (ava1_is_mount(was) && (!size || !(now = drive_size(was)) || now == size)))) return 0;
    into_of(root, flags, dir, sizeof dir);
    snprintf(part, sizeof part, "%s.ava-part", root);
    if (dir_has_entries(dir) || dir_has_entries(part)) return 0; /* whatever was mounted there: its files are at hand */
    if (noted) return ava1_is_mount(was) ? 2 : 1;
    ava1_parent_of(root, dir, sizeof dir);
    return dir_has_entries(dir) ? 0 : -1;
}

/* The folder the job wrote to is not there: 1 when that can only mean that somebody deleted it. What is left of its path is on
 * the drive that has the job's own folder, and that is no drive one pulls out. */
static int folder_deleted(const ava1_job_t *j) {
    char at[AVA1_PATH_CAP], up[AVA1_PATH_CAP];
    struct stat a, b;
    if (!drive_noted(j->dir, at, sizeof at, NULL)) return 0;
    if (j->flags & AVA1_JF_SINGLE_FILE) ava1_parent_of(j->root, at, sizeof at);
    else snprintf(at, sizeof at, "%s", j->base);
    if (stat(at, &a) == 0) return 0;
    while (stat(at, &a) != 0) {
        if (!not_there(errno) || strcmp(at, "/") == 0) return 0;
        ava1_parent_of(at, up, sizeof up);
        snprintf(at, sizeof at, "%s", up);
    }
    return stat(j->dir, &b) == 0 && a.st_dev == b.st_dev;
}

/* Loads <dir>/manifest and replays <dir>/journal. 0 when a usable earlier job was found:
 * the journal opens for this job and root, and was written for exactly this manifest. -1 when there is none (what the
 * job had is gone: it starts over), so an error is not taken for that at once: a drive that wakes up may fail one read. */
static int load_from_disk(ava1_job_t *j) {
    int rc, tries;
    for (tries = 0; (rc = load_once(j)) == LOAD_UNREAD && tries < 3; tries++) {
        drop_state(j);
        ava1_platform_sleep_ms(100);
    }
    return rc == LOAD_UNREAD ? -1 : rc;
}

/* The owner key recovery's throwaway jobs carry: all zero, which no peer's public key is. */
static int owner_is_recovery(const uint8_t owner[32]) {
    static const uint8_t zero[32];
    return memcmp(owner, zero, 32) == 0;
}

static int name_cmp(const void *a, const void *b) { return strcmp((const char *)a, (const char *)b); }

/* Works off the log of one job that nobody has open: it is loaded into a throwaway job exactly as a JobOpen would load it
 * (load_from_disk runs the recovery) and freed again. 1 when the log is gone, 0 when it is still there, -1 when the job is listed
 * or its journal cannot be read now. While the throwaway is listed a JobOpen for its id takes it over. */
static int recover_one(const uint8_t id[16], const char *dir) {
    static const uint8_t zero_owner[32];
    uint8_t buf[AVA1_MAX_PATH + 256];
    ava1_jnl_open_t o;
    char root[AVA1_MAX_PATH + 1];
    ava1_place_t at;
    ava1_job_t *j = ava1_job_find(id);
    if (j) { /* listed: a real session owns it, and may be writing that journal */
        ava1_job_put_nowait(j);
        return -1;
    }
    if (ava1_jnl_peek_open(dir, buf, sizeof buf, &o) != 0 || o.kind != AVA1_JOB_UPLOAD || o.root_len >= AVA1_MAX_PATH) {
        fprintf(stderr, "[ava1] recovery: %s holds a log but no journal that can be read now; skipped\n", dir);
        return -1;
    }
    if (!(j = ava1_job_create(id, zero_owner))) return -1; /* listed: a real session owns it */
    j->housekeeping = 1;
    j->flags = o.flags;
    memcpy(root, o.root, o.root_len);
    root[o.root_len] = 0;
    ava1_place_of(root, &at);
    ava1_job_name(j, o.kind, root, &at);
    snprintf(j->dir, sizeof j->dir, "%s", dir);
    j->ub_excluded = 1; /* a throwaway's log bytes are no other job's business (the cross-job cap) */
    (void)load_from_disk(j); /* recovers; a job that is not ours or has nothing unswept changes nothing */
    ava1_job_free_one(j->id);
    ava1_job_put(j);
    return ava1_dir_has_pack(dir) == 0;
}

/* One recovery pass (SPEC.md §15.7): job directories under `jobs_dir` that hold a pack log and nobody has
 * open (recover_one). Bounded so
 * a start never replays a whole disk of journals: it stops after `max` directories that settled (their log is
 * gone) or 2*max that were tried, and the next pass starts after the last one tried, so a directory that
 * cannot be recovered never starves the ones behind it. Returns how many settled. */
uint32_t ava1_recv_recover_pass(const char *jobs_dir, uint32_t max) {
    static pthread_mutex_t pass_mu = PTHREAD_MUTEX_INITIALIZER;
    static uint32_t cursor;
    enum { MAX_CAND = 512 };
    char (*names)[33] = NULL;
    uint32_t n = 0, settled = 0, tried = 0, start, k;
    DIR *dp;
    struct dirent *de;
    if (pthread_mutex_trylock(&pass_mu) != 0) return 0; /* another pass is running */
    if (!(names = malloc(MAX_CAND * sizeof *names))) {
        pthread_mutex_unlock(&pass_mu);
        return 0;
    }
    dp = opendir(jobs_dir);
    while (dp && n < MAX_CAND && (de = readdir(dp)) != NULL) {
        char dir[sizeof ((ava1_job_t *)0)->dir];
        uint8_t id[16];
        if (!ava1_job_dir_id(de->d_name, id)) continue;
        ava1_job_dir(jobs_dir, id, dir, sizeof dir);
        if (ava1_dir_has_pack(dir)) memcpy(names[n++], de->d_name, 33);
    }
    if (dp) closedir(dp);
    qsort(names, n, sizeof *names, name_cmp);
    start = n ? cursor % n : 0;
    for (k = 0; k < n && settled < max && tried < 2u * max && ava1_data_running(); k++) {
        uint32_t at = (start + k) % n;
        uint8_t id[16];
        char dir[sizeof ((ava1_job_t *)0)->dir];
        int rc;
        (void)ava1_job_dir_id(names[at], id);
        ava1_job_dir(jobs_dir, id, dir, sizeof dir);
        if (ava1_job_dir_is_copy(dir)) continue; /* its source is still there; only a re-issued job.copy goes on with it */
        cursor = at + 1; /* the next pass starts behind this one, whatever came of it */
        tried++;
        rc = recover_one(id, dir);
        if (rc > 0) settled++;
        else if (rc == 0) fprintf(stderr, "[ava1] recovery: %s still holds its log; tried again later\n", names[at]);
    }
    free(names);
    pthread_mutex_unlock(&pass_mu);
    return settled;
}

/* The ids of the job directories in `jobs`, without the one named `self` (may be NULL): malloc'd. 0, or an errno. Listed before
 * anything is done with them, as that changes the directory. */
static int job_ids(const char *jobs, const char *self, uint8_t (**out)[16], uint32_t *n) {
    uint8_t (*ids)[16] = NULL;
    uint32_t room = 0;
    struct dirent *e;
    int err = 0;
    DIR *d;
    *out = NULL;
    *n = 0;
    if (!(d = opendir(jobs))) return not_there(errno) ? 0 : errno;
    while ((e = ava1_next_entry(d, &err)) != NULL) {
        uint8_t id[16];
        if ((self && strcmp(e->d_name, self) == 0) || !ava1_job_dir_id(e->d_name, id)) continue;
        if (*n == room) {
            uint8_t (*q)[16] = realloc(ids, (size_t)(room = room ? 2 * room : 64) * sizeof *ids);
            if (!q) {
                err = ENOMEM;
                break;
            }
            ids = q;
        }
        memcpy(ids[(*n)++], id, 16);
    }
    closedir(d);
    if (err) {
        free(ids);
        *n = 0;
        return err;
    }
    *out = ids;
    return 0;
}

#define SETTLE_MS 20000u /* so long for a job that housekeeping has just taken up */

int ava1_recv_settle(const char *path, int all) {
    const char *jobs = ava1_data_cfg()->jobs_dir;
    const uint64_t until = ava1_mono_ms() + SETTLE_MS;
    uint8_t (*ids)[16], *buf = malloc(AVA1_MAX_PATH + 256);
    char root[AVA1_MAX_PATH + 1], dir[sizeof ((ava1_job_t *)0)->dir];
    ava1_place_t at, its;
    uint32_t n, k;
    int left = 0;
    ava1_place_of(path, &at);
    if (!jobs[0]) n = 0, ids = NULL;
    else if (!buf || job_ids(jobs, NULL, &ids, &n) != 0) {
        free(buf);
        return -1;
    }
    for (k = 0; k < n && ava1_data_running(); k++) {
        ava1_jnl_open_t o;
        ava1_job_dir(jobs, ids[k], dir, sizeof dir);
        while (ava1_dir_has_pack(dir) != 0) {
            ava1_job_t *t = ava1_job_find(ids[k]);
            int rc = -1;
            if (t) {
                const int housework = owner_is_recovery(t->owner);
                const int ours = (t->kind == AVA1_JOB_UPLOAD || t->kind == AVA1_JOB_COPY) && t->unswept_n && t->finished && !housework;
                if (!(housework || (ours && all)) || !ava1_places_touch(t->root, &t->root_place, path, &at)) rc = 1;
                else if (ours) {
                    rc = ava1_pack_drain(t) == 0;
                    left |= !rc;
                }
                ava1_job_put_nowait(t);
                if (rc >= 0) break;
            } else if ((rc = ava1_jnl_peek_open(dir, buf, AVA1_MAX_PATH + 256, &o)) != 0) {
                if (rc != AVA1_JNL_LATER) break; /* no journal: nobody can tell whose log that is, nor finish it */
                rc = -1;
            } else {
                rc = -1;
                if (o.kind != AVA1_JOB_UPLOAD || !o.root_len || o.root_len > AVA1_MAX_PATH) break;
                memcpy(root, o.root, o.root_len);
                root[o.root_len] = 0;
                ava1_place_of(root, &its);
                if (!ava1_places_touch(root, &its, path, &at)) break;
                if ((rc = recover_one(ids[k], dir)) >= 0) {
                    left |= !rc;
                    break;
                }
            }
            if (ava1_mono_ms() > until) { /* it is taken up or let go of just now, or its journal cannot be read */
                left = 1;
                break;
            }
            ava1_platform_sleep_ms(20);
        }
    }
    free(ids);
    free(buf);
    return left ? -1 : 0;
}

/* ---- messages ---------------------------------------------------------------------- */

/* Bytes the drive already holds for this job's unfinished large files (the JobMap `held`
 * extension, design 015/02): the allocated blocks of their part files, each at most its file's size. A sender checking
 * free space credits them: a part file is preallocated whole, so its undurable tail is on the drive already. One the
 * journal says nothing of (the job stopped before its first bytes were durable) is written into as well. Only what the
 * file system reports is counted. The stats run outside j->mu. */
static uint64_t held_bytes(ava1_job_t *j) {
    uint64_t sum = 0;
    uint32_t i;
    for (i = 0; i < j->m.n; i++) {
        char p[AVA1_PATH_CAP];
        struct stat st;
        uint64_t held, size = j->m.e[i].size;
        int done;
        if (j->m.e[i].kind != AVA1_ENTRY_FILE || size < ava1_data_cfg()->cutoff) continue;
        pthread_mutex_lock(&j->mu);
        done = ava1_bits_get(&j->done, i);
        pthread_mutex_unlock(&j->mu);
        if (done) continue;
        ava1_apply_path(j, i, 1, p, sizeof p);
        if (!p[0] || lstat(p, &st) != 0 || !S_ISREG(st.st_mode)) continue;
        held = (uint64_t)st.st_blocks * 512u;
        sum += held < size ? held : size;
        ava1_job_worked(j);
    }
    return sum;
}

/* JobMap pages: done runs, then the durable ranges of the other files, MAP_ITEMS a page;
 * `last` on the final one. A failed map is one page. */
static void emit_map(ava1_job_t *j, uint16_t status, const char *msg) {
    uint8_t *fb = malloc(16u * MAP_ITEMS), *rb = malloc(32u * MAP_ITEMS), *out = malloc(64u * 1024u);
    uint32_t i = 0, gi = 0;
    size_t gk = 0;
    uint64_t held = 0;
    char text[161] = "";
    if (!fb || !rb || !out) {
        ava1_data_untold(j);
        goto done;
    }
    if (msg) { /* a name cut to fit may end inside a character, and a reader refuses a string like that */
        snprintf(text, sizeof text, "%s", msg);
        ava1_text_clean(text);
        msg = text;
    }
    if (status == AVA1_STATUS_OK) held = held_bytes(j);
    for (;;) {
        ava1_w_t fw, rw, w;
        ava1_job_map_t m;
        uint32_t items = 0;
        ava1_w_init(&fw, fb, 16u * MAP_ITEMS);
        ava1_w_init(&rw, rb, 32u * MAP_ITEMS);
        pthread_mutex_lock(&j->mu);
        while (status == AVA1_STATUS_OK && i < j->m.n && items < MAP_ITEMS) {
            ava1_file_run_t r;
            if (!ava1_bits_get(&j->done, i)) {
                i++;
                continue;
            }
            r.first = i;
            while (i < j->m.n && ava1_bits_get(&j->done, i)) i++;
            r.count = i - r.first;
            (void)ava1_file_run_append(&fw, &r);
            items++;
        }
        while (status == AVA1_STATUS_OK && i >= j->m.n && gi < j->m.n && items < MAP_ITEMS) {
            ava1_lfile_t *lf = j->lf[gi];
            ava1_file_range_t g;
            uint64_t size = j->m.e[gi].size, s, e;
            if (!lf || ava1_bits_get(&j->done, gi) || gk >= lf->durable.n) {
                gi++;
                gk = 0;
                continue;
            }
            /* Whole groups only (SPEC.md §12.2): the sender resends what is not listed. */
            s = (lf->durable.v[2 * gk] + AVA1_GROUP_LEN - 1) / AVA1_GROUP_LEN * AVA1_GROUP_LEN;
            e = lf->durable.v[2 * gk + 1];
            if (e < size) e = e / AVA1_GROUP_LEN * AVA1_GROUP_LEN;
            gk++;
            if (e <= s) continue;
            g.file_id = gi;
            g.offset = s;
            g.len = e - s;
            (void)ava1_file_range_append(&rw, &g);
            items++;
        }
        pthread_mutex_unlock(&j->mu);
        memset(&m, 0, sizeof m);
        memcpy(m.job_id, j->id, 16);
        m.status = status;
        m.last = (uint8_t)(status != AVA1_STATUS_OK || (i >= j->m.n && gi >= j->m.n));
        m.done = fb;
        m.done_len = (uint32_t)fw.len;
        m.partial = rb;
        m.partial_len = (uint32_t)rw.len;
        if (m.last && held > 0) {
            m.has_held = 1;
            m.held = held;
        }
        if (msg && *msg) {
            m.has_message = 1;
            m.message = (const uint8_t *)msg;
            m.message_len = (uint16_t)strlen(msg);
        }
        ava1_w_init(&w, out, 64u * 1024u);
        if (ava1_job_map_encode(&m, &w) == 0) ava1_job_emit(j, AVA1_TYPE_JOB_MAP, 0, out, w.len);
        if (m.last) break;
    }
done:
    free(fb);
    free(rb);
    free(out);
}

/* ---- open -------------------------------------------------------------------------- */

static void recv_events(ava1_job_t *j);

static ava1_job_t *refuse(ava1_job_open_ack_t *ack, uint16_t status, char *msg, size_t cap, const char *why) {
    ack->status = status;
    if (cap) snprintf(msg, cap, "%s", why);
    return NULL;
}

/* What this receiver understands: anything else in a JobOpen is a protocol error. */
static int known_open(const ava1_recv_spec_t *s) {
    const uint32_t flags =
        AVA1_JF_SINGLE_FILE | AVA1_JF_ORDERED | AVA1_JF_UNSAFE_READ | AVA1_JF_MOVE | AVA1_JF_READBACK | AVA1_JF_REVERIFY;
    /* JF_REVERIFY only means something to an upload whose manifest carries roots (SPEC.md §11.5). */
    if ((s->flags & AVA1_JF_REVERIFY) && (s->kind != AVA1_JOB_UPLOAD || s->policy != AVA1_POLICY_VERIFY)) return 0;
    return s->kind >= AVA1_JOB_UPLOAD && s->kind <= AVA1_JOB_COPY && s->policy <= AVA1_POLICY_VERIFY &&
           !(s->flags & ~flags);
}

/* The flags that make a job what it is: JF_READBACK and JF_REVERIFY are requests for this attempt only,
 * so a resume that turned them on or off is the same job (SPEC.md §11.8). */
static uint32_t ident_flags(uint32_t f) { return f & ~(uint32_t)(AVA1_JF_READBACK | AVA1_JF_REVERIFY); }

/* The job a journal's Open describes is this JobOpen's job. */
static int same_job(const ava1_jnl_open_t *o, const ava1_recv_spec_t *s) {
    return memcmp(o->job_id, s->id, 16) == 0 && o->kind == s->kind && o->flags == ident_flags(s->flags) &&
           o->root_len == strlen(s->root) && memcmp(o->root, s->root, o->root_len) == 0;
}

/* A new job's <root> is not there, but its .ava-part is, and an upload that can go on names it (somebody deleted
 * the empty <root> that held its place): sharing it would deliver the files of both as one folder. 1, 0, or
 * AVA1_JNL_LATER when another job's journal cannot be read now to know. */
static int taken_by_upload(const ava1_job_t *j) {
    const char *self = strrchr(j->dir, '/');
    char part[AVA1_PATH_CAP];
    struct stat st;
    snprintf(part, sizeof part, "%s.ava-part", j->root);
    if (lstat(part, &st) != 0) return never_there(errno) ? 0 : AVA1_JNL_LATER;
    return self ? ava1_part_shared(ava1_data_cfg()->jobs_dir, self + 1, part, 0) : 0;
}

ava1_job_t *ava1_recv_open(const ava1_recv_spec_t *s, ava1_job_open_ack_t *ack, char *msg, size_t cap) {
    const ava1_data_cfg_t *cfg = ava1_data_cfg();
    ava1_job_t *j;
    struct stat st;
    int peeked, loaded, tries;
    uint8_t peek_staged;
    memset(ack, 0, sizeof *ack);
    memcpy(ack->job_id, s->id, 16);
    if (cap) msg[0] = 0;
    if (!known_open(s)) return refuse(ack, AVA1_ERR_PROTOCOL, msg, cap, "unknown job kind, policy or flags");
    /* An absolute path whose rest follows the manifest path rules (SPEC.md §11.2): no
     * trailing '/', no empty, "." or ".." component. */
    if (!s->root || s->root[0] != '/' || strlen(s->root) > AVA1_MAX_PATH || /* j->root holds no more */
        !ava1_path_ok((const uint8_t *)s->root + 1, strlen(s->root) - 1))
        return refuse(ack, AVA1_ERR_PATH, msg, cap, "the destination is not a valid path");
    if (!cfg->may_write || !cfg->may_write(s->root))
        return refuse(ack, AVA1_ERR_PATH, msg, cap, "writing there is not allowed");
    if (s->entries > AVA1_MAX_ENTRIES) return refuse(ack, AVA1_ERR_PROTOCOL, msg, cap, "the manifest has too many entries");
    /* Housekeeping may have it, to finish the files in its log. That can take minutes on a slow drive, and the sender
     * waits: housekeeping lets go of it (nothing is lost, the log stays), and the job goes on with that itself. */
    for (tries = 0; (j = ava1_job_find(s->id)) != NULL && owner_is_recovery(j->owner); tries++) {
        const int lets_go = j->housekeeping; /* another upload, or job.discard, that holds it does not */
        if (lets_go) j->stopping = 1;
        ava1_job_put(j);
        if ((!lets_go && tries >= 5) || tries >= 250) return refuse(ack, AVA1_ERR_BUSY, msg, cap, "the console is finishing this job's files; try again");
        ava1_platform_sleep_ms(20);
    }
    if (j && memcmp(j->owner, s->owner, 32) != 0) {
        /* Another device's upload that no session drives (its device paused, lost the link or
         * handed it over, #444): the journal is keyed by the job alone, so it moves to this
         * device, reopened below from disk. One a session still drives stays its owner's. */
        int rc = -1;
        if (j->kind == AVA1_JOB_UPLOAD && (!s->sid || ava1_server_has_cap(AVA1_CAP_SHARED_JOBS))) rc = ava1_job_retire_parked(j);
        else ava1_job_put(j);
        if (rc == -1) return refuse(ack, AVA1_ERR_UNKNOWN_JOB, msg, cap, "this job belongs to another device");
        if (rc != 0) return refuse(ack, AVA1_ERR_BUSY, msg, cap, "the job's previous session is still closing; try again");
        j = NULL;
    }
    if (j) {
        int dead, other;
        /* Its drive was taken out, or mounted again: what it knows of its files in memory may not be true any more. */
        const int gone = j->kind == AVA1_JOB_UPLOAD && ava1_apply_drive_gone(j);
        pthread_mutex_lock(&j->mu);
        /* A job that failed in memory (disk full, I/O) or was stopped restarts from its
         * journal. One that ended for good stays and answers again. */
        dead = j->stopping || (gone && !j->finished) || (j->finished && !done_is_final(j->final_status)) ||
               (j->finished && j->final_status == AVA1_ERR_EXISTS && place_free(j)); /* it can go there now */
        other = j->kind != s->kind || j->flags != ident_flags(s->flags) || strcmp(j->root, s->root) != 0;
        pthread_mutex_unlock(&j->mu);
        if (other) {
            ava1_job_put(j);
            return refuse(ack, AVA1_ERR_PROTOCOL, msg, cap, "this job was opened for another destination");
        }
        /* Its directory is reused only once its threads are gone: never while an old session
         * still holds it. One that was just cancelled goes in a moment: the sender need not ask again for that. */
        for (tries = 0; dead && j; tries++) {
            if (ava1_job_retire(j) == 0) j = NULL;
            else if (tries >= 150) return refuse(ack, AVA1_ERR_BUSY, msg, cap, "the job's previous session is still closing");
            else {
                ava1_platform_sleep_ms(20);
                j = ava1_job_find(s->id); /* NULL: it has gone by itself */
            }
        }
        if (dead) tries = 1; /* its id is free once it is destroyed: see below */
        /* A finished upload is taken up from its journal, not from memory: its files may have been deleted
         * or its source changed since, and only that way does this very open ask for what is missing. */
        else if (j && s->kind == AVA1_JOB_UPLOAD && j->finished && j->final_status == AVA1_STATUS_OK) {
            int waits = 0;
            /* Just ended, it may still be settling: a moment for that, then its own answer has to do. */
            while (j && waits++ < 200) {
                if (ava1_job_retire_ended(j) == 0) j = NULL; /* freed */
                else ava1_platform_sleep_ms(10);
            }
        }
    }
    if (j) { /* re-attach: a new session for a job still in memory */
        pthread_mutex_lock(&j->mu);
        j->emit = s->emit;
        j->emit_ctx = s->emit_ctx;
        j->policy = s->policy;
        __atomic_store_n(&j->readback, (s->flags & AVA1_JF_READBACK) != 0, __ATOMIC_RELAXED);
        j->reverify = (s->flags & AVA1_JF_REVERIFY) != 0;
        ava1_data_inbox_void(j); /* control frames of the session before name its manifest */
        ava1_mstore_free(&j->m_in);
        if (s->entries) (void)ava1_mstore_reserve(&j->m_in, s->entries);
        j->ev_end = j->ev_resume = 0;
        pthread_cond_broadcast(&j->cv); /* a FileRoot waiting for that ManifestEnd (ava1_apply_root) */
        /* The new sender starts from what is free now. Credit freed while detached is
         * already counted here, so it must not also be flushed as a Credit message. */
        ack->credit = j->credit > j->outstanding ? j->credit - j->outstanding : 0;
        j->credit_back = 0;
        ack->staged = (uint8_t)j->staged;
        ack->workers = j->want_workers;
        pthread_mutex_unlock(&j->mu);
        return j;
    }
    {
        /* The journal on disk, read without touching it: a JobOpen for another root (or
         * kind) is refused and the real job's journal kept as it is. */
        char dir[sizeof j->dir];
        uint8_t buf[AVA1_MAX_PATH + 256];
        ava1_jnl_open_t o;
        ava1_job_dir(cfg->jobs_dir, s->id, dir, sizeof dir);
        peeked = ava1_jnl_peek_open(dir, buf, sizeof buf, &o);
        if (peeked == AVA1_JNL_LATER)
            return refuse(ack, AVA1_ERR_BUSY, msg, cap, "this job's journal cannot be read right now; try again");
        peeked = peeked == 0;
        if (peeked && !same_job(&o, s))
            return refuse(ack, AVA1_ERR_PROTOCOL, msg, cap, "this job was opened for another destination");
        peek_staged = peeked ? o.staged : 0;
    }
    while (!(j = ava1_job_create_attached(s->id, s->owner, s->sid)) && (tries || ava1_job_retiring(s->id)) && tries++ < 300)
        ava1_platform_sleep_ms(10); /* the one housekeeping had, or one that was cancelled a moment ago, is being freed */
    if (!j) return refuse(ack, AVA1_ERR_BUSY, msg, cap, "too many jobs, or this job is still closing; try again");
    if (!j->log_small && s->kind == AVA1_JOB_UPLOAD)
        fprintf(stderr, "[ava1] job %02x%02x%02x%02x: durable-by-log OFF (%s)\n", s->id[0], s->id[1], s->id[2], s->id[3],
                ava1_data_log_small_flagged() ? "debug flag" : "config");
    {
        ava1_place_t at;
        if (s->place) at = *s->place;
        else ava1_place_of(s->root, &at);
        ava1_job_name(j, s->kind, s->root, &at);
    }
    j->policy = s->policy;
    j->flags = ident_flags(s->flags); /* what the journal records and a resume compares */
    j->readback = (s->flags & AVA1_JF_READBACK) != 0;
    j->reverify = (s->flags & AVA1_JF_REVERIFY) != 0;
    j->emit = s->emit;
    j->emit_ctx = s->emit_ctx;
    (void)ava1_mkdirs(cfg->jobs_dir, 0);
    ava1_job_dir(cfg->jobs_dir, s->id, j->dir, sizeof j->dir);
    loaded = load_from_disk(j);
    if (loaded == LOAD_AWAY) {
        ava1_job_free_one(j->id);
        ava1_job_put(j);
        return refuse(ack, AVA1_ERR_IO, msg, cap, "the drive with this job's files is not connected");
    }
    if (loaded == LOAD_SHARED) {
        ava1_job_free_one(j->id);
        ava1_job_put(j);
        return refuse(ack, AVA1_ERR_BUSY, msg, cap, "an unfinished upload still has files there: go on with it, or discard it");
    }
    if (loaded == LOAD_UNRECOVERED) {
        /* Its log holds the only copy of files it called done: never a new job over it. */
        ava1_job_free_one(j->id);
        ava1_job_put(j);
        return refuse(ack, AVA1_ERR_BUSY, msg, cap, "files of this job could not be recovered on the console; try again");
    }
    if (loaded != 0) {
        int ended_ok = j->replay_done && j->replay_status == AVA1_STATUS_OK;
        drop_state(j); /* no usable progress on disk: a new job */
        if (peeked) {
            /* Its journal is this job's, only its progress is not usable (a crash between
             * the manifest write and the journal): the staging choice and the hold on
             * <root> still stand, or our own lock folder would turn into a merge target. */
            j->staged = peek_staged & 1;
            j->dest_held = (peek_staged & AVA1_STAGED_HELD) != 0;
            /* But a folder that has reached its place is updated there. Staged again, it would end as a second
             * one that cannot replace the first: ERR_EXISTS, on this run and every later one. */
            if (j->staged && j->dest_held && !(j->flags & AVA1_JF_SINGLE_FILE)) {
                int landed = landed_before(j, ended_ok);
                if (landed < 0) {
                    ava1_job_free_one(j->id);
                    ava1_job_put(j);
                    return refuse(ack, AVA1_ERR_BUSY, msg, cap, "the destination cannot be read right now; try again");
                }
                if (landed) j->staged = j->dest_held = 0;
            }
        } else {
            int taken = 0;
            j->staged = !(s->flags & AVA1_JF_SINGLE_FILE) && stat(s->root, &st) != 0;
            /* A folder that cannot be seen now may well be there: staged beside it, the job would end ERR_EXISTS. */
            if (j->staged) taken = never_there(errno) ? taken_by_upload(j) : AVA1_JNL_LATER;
            if (taken) {
                ava1_job_free_one(j->id);
                ava1_job_put(j);
                if (taken == AVA1_JNL_LATER)
                    return refuse(ack, AVA1_ERR_BUSY, msg, cap,
                                  "the console cannot tell yet whether another transfer uses this folder; try again");
                /* Applications know this case by its first words ("an unfinished upload still has files there"). */
                return refuse(ack, AVA1_ERR_BUSY, msg, cap,
                              "an unfinished upload still has files there: go on with it, or discard it");
            }
        }
        /* synced into jobs_dir: the journal and pack logs in it are what acknowledged bytes rest on */
        (void)ava1_mkdirs(j->dir, 1);
    }
    snprintf(j->base, sizeof j->base, "%s%s", j->root, j->staged ? ".ava-part" : "");
    if (s->entries && ava1_mstore_reserve(&j->m_in, s->entries) != 0) {
        ava1_job_free_one(j->id);
        ava1_job_put(j);
        return refuse(ack, AVA1_ERR_BUSY, msg, cap, "not enough memory for the manifest");
    }
    /* Returned when the job ends or is freed. One that is let go for it ends in a moment, or never, when its drive does not answer:
     * every other open waits here too. */
    for (tries = 0, loaded = 0; !(j->credit = ava1_budget_take(CREDIT_WANT, CREDIT_MIN)) && tries < 100; tries++) {
        if (ava1_job_evict_parked()) loaded = 1;
        else if (!loaded) break; /* there is none */
        ava1_platform_sleep_ms(20);
    }
    if (!j->credit) {
        ava1_job_free_one(j->id);
        ava1_job_put(j);
        return refuse(ack, AVA1_ERR_BUSY, msg, cap, "the console is busy with other transfers");
    }
    j->on_events = recv_events;
    if (ava1_apply_start(j) != 0) {
        ava1_job_free_one(j->id);
        ava1_job_put(j);
        return refuse(ack, AVA1_ERR_INTERNAL, msg, cap, "cannot start the job's threads");
    }
    /* Taken over from another device (#444): the journal names this one from now on, or the former
     * owner would still see the job in job.parked and could discard this device's progress. */
    if (j->has_jnl_owner && !owner_is_recovery(s->owner) && memcmp(j->jnl_owner, s->owner, 32) != 0)
        (void)ava1_apply_compact(j);
    ack->credit = j->credit;
    ack->staged = (uint8_t)j->staged;
    ack->workers = j->want_workers;
    return j;
}

/* `gen`: the attach the frame came under (0: a local caller, always current). Checked under j->mu, which
 * ava1_recv_open holds while it starts a new session's manifest, so an old page never lands in it. */
int ava1_recv_page(ava1_job_t *j, const ava1_manifest_page_t *p, uint64_t gen) {
    int rc;
    pthread_mutex_lock(&j->mu);
    rc = ava1_data_ctl_current(j, gen) ? ava1_mstore_add_page(&j->m_in, p) : 0;
    pthread_mutex_unlock(&j->mu);
    return rc;
}

int ava1_recv_end(ava1_job_t *j, const ava1_manifest_end_t *e, uint64_t gen) {
    pthread_mutex_lock(&j->mu);
    if (!ava1_data_ctl_current(j, gen)) {
        pthread_mutex_unlock(&j->mu);
        return 0;
    }
    j->end_files = e->files;
    j->end_bytes = e->bytes;
    memcpy(j->end_hash, e->manifest_hash, 32);
    j->ev_end = 1;
    j->ev_gen = gen;
    pthread_mutex_lock(&j->cmu);
    j->has_first_seq = e->has_first_seq;
    j->first_seq = e->first_seq;
    pthread_mutex_unlock(&j->cmu);
    pthread_mutex_unlock(&j->mu);
    return 0;
}

int ava1_recv_resume(ava1_job_t *j, const uint8_t hash[32], uint64_t gen) {
    pthread_mutex_lock(&j->mu);
    if (!ava1_data_ctl_current(j, gen)) {
        pthread_mutex_unlock(&j->mu);
        return 0;
    }
    memcpy(j->end_hash, hash, 32);
    j->has_first_seq = 0; /* a Resume does not say: a sender that was started again numbers its frames from 1 */
    j->ev_resume = 1;
    j->ev_gen = gen;
    pthread_mutex_unlock(&j->mu);
    return 0;
}

void ava1_recv_cancel(ava1_job_t *j) {
    pthread_mutex_lock(&j->mu);
    if (ava1_apply_too_late(j)) { /* it stays listed: its status says done, once it is */
        pthread_mutex_unlock(&j->mu);
        return;
    }
    if (j->kind == AVA1_JOB_DOWNLOAD) ava1_send_over(j->id);
    j->stopping = 1;
    if (j->kind == AVA1_JOB_COPY) j->discard_parts = 2; /* it is not taken up again: what is unfinished goes */
    pthread_cond_broadcast(&j->cv);
    pthread_mutex_unlock(&j->mu);
    ava1_job_free_one(j->id); /* the journal stays: a later JobOpen resumes */
}

/* ---- a changed manifest ------------------------------------------------------------ */

static uint64_t fnv(const char *s) {
    uint64_t h = 1469598103934665603ull;
    while (*s) h = (h ^ (uint8_t)*s++) * 1099511628211ull;
    return h;
}

/* Carries progress from the old manifest (j->m) to `in` by path (SPEC.md §11.5): a file
 * keeps it only when kind, size and mtime are unchanged. Its outboard follows it to the new
 * id (two renames in the job directory, so no name is overwritten). A changed file that had
 * progress loses its old bytes and is marked in `changed` for a journaled reset. */
/* Removes one of our own leftovers and remembers its folder for a sync (`nomem`: it could not). */
static void drop_path(const char *p, int dir, ava1_dirent_t *d, uint32_t *nd, int *nomem) {
    char parent[AVA1_PATH_CAP];
    if (!p[0] || (dir ? rmdir(p) : unlink(p)) != 0) return;
    ava1_parent_of(p, parent, sizeof parent);
    if ((d[*nd].dir = strdup(parent)) != NULL) d[(*nd)++].id = 0;
    else *nomem = 1;
}

/* What was counted of the old manifest's files, under their new ids; a file that is gone takes its counts along. */
static void tally_move(ava1_tally_t *t, const uint32_t *o2n, uint32_t n) {
    uint32_t i = 0;
    while (i < t->n) {
        uint32_t f = t->e[i].file;
        if (f < n && o2n[f] != UINT32_MAX) t->e[i++].file = o2n[f];
        else t->e[i] = t->e[--t->n];
    }
}

/* The lists say the same root for the file, or for one that is on its way the sender already said it. */
static int same_root(const ava1_job_t *j, uint32_t o, const ava1_mstore_t *in, uint32_t i) {
    const uint8_t *was = ava1_mstore_root(&j->m, o), *is = ava1_mstore_root(in, i);
    const ava1_lfile_t *lf = j->lf[o];
    return was && is && memcmp(was, is, 32) == 0 && (!lf || !lf->has_root || memcmp(lf->root, is, 32) == 0);
}

/* Both lists say it, and not the same one: it is another file now, whatever its size and its time say. */
static int other_root(const ava1_job_t *j, uint32_t o, const ava1_mstore_t *in, uint32_t i) {
    const uint8_t *was = ava1_mstore_root(&j->m, o), *is = ava1_mstore_root(in, i);
    return was && is && memcmp(was, is, 32) != 0;
}

static int remap(ava1_job_t *j, ava1_mstore_t *in, ava1_bits_t *changed) {
    const uint32_t NONE = UINT32_MAX;
    uint32_t cap = 1, i, *slot, *o2n, nd = 0, k, kept = 0;
    ava1_lfile_t **nlf;
    ava1_bits_t ndone, nproven, seen;
    ava1_dirent_t *d;
    char a[600], b[600], p[AVA1_PATH_CAP];
    int rc, nomem = 0, ours = j->staged && !(j->flags & AVA1_JF_SINGLE_FILE); /* the whole tree is ours */
    while (cap < 2u * j->m.n + 2u) cap *= 2;
    slot = calloc(cap, sizeof *slot);
    o2n = malloc(((size_t)j->m.n + 1) * sizeof *o2n);
    d = calloc(2 * (size_t)j->m.n + 2, sizeof *d); /* up to two removals an entry, + the job dir */
    nlf = calloc((size_t)in->n + 1, sizeof *nlf);
    memset(&ndone, 0, sizeof ndone);
    memset(&nproven, 0, sizeof nproven);
    memset(&seen, 0, sizeof seen);
    ava1_bits_free(&j->recheck);
    if (!slot || !o2n || !d || !nlf || ava1_bits_init(&ndone, in->n) != 0 || ava1_bits_init(&nproven, in->n) != 0 ||
        ava1_bits_init(&seen, j->m.n) != 0 ||
        ava1_bits_init(changed, in->n) != 0 || ava1_bits_init(&j->recheck, in->n) != 0) {
        free(slot);
        free(o2n);
        free(d);
        free(nlf);
        ava1_bits_free(&ndone);
        ava1_bits_free(&nproven);
        ava1_bits_free(&seen);
        return -1;
    }
    for (i = 0; i < j->m.n; i++) {
        uint32_t h = (uint32_t)fnv(ava1_mstore_path(&j->m, i)) & (cap - 1);
        while (slot[h]) h = (h + 1) & (cap - 1);
        slot[h] = i + 1;
        o2n[i] = NONE;
    }
    for (i = 0; i < in->n; i++) {
        const ava1_ment_t *ne = &in->e[i];
        const char *path = ava1_mstore_path(in, i);
        uint32_t h = (uint32_t)fnv(path) & (cap - 1), o;
        for (; (o = slot[h]) != 0; h = (h + 1) & (cap - 1)) {
            const ava1_ment_t *oe = &j->m.e[o - 1];
            if (strcmp(ava1_mstore_path(&j->m, o - 1), path) != 0) continue;
            /* In our own tree a folder that is a file now goes like an entry that is gone (below). */
            if (!(ours && oe->kind == AVA1_ENTRY_DIR && ne->kind == AVA1_ENTRY_FILE)) ava1_bits_set(&seen, o - 1);
            /* JF_REVERIFY: the mtime says nothing (the source moved); the size must still agree. A finished
             * file stays on the drive but is not done until prepare hashes it to its new root; a partial
             * one keeps its durable ranges, which the commit checks against the sender's root. A list that names another
             * root than before is as good as that flag for a finished file, and an unfinished one starts over. */
            int other = other_root(j, o - 1, in, i);
            if (oe->kind == ne->kind && oe->size == ne->size && (oe->mtime == ne->mtime || j->reverify) &&
                (!other || ava1_bits_get(&j->done, o - 1))) {
                o2n[o - 1] = i;
                int same = same_root(j, o - 1, in, i), proven = same && ava1_bits_get(&j->proven, o - 1);
                int recheck = (j->reverify || other) && !proven && ava1_bits_get(&j->done, o - 1);
                if (proven) ava1_bits_set(&nproven, i);
                if (recheck) {
                    /* Only the file in place goes on: its state starts afresh should it be sent again. */
                    ava1_bits_set(&j->recheck, i);
                    free_lf(j, o - 1, j->lf[o - 1]);
                    j->lf[o - 1] = NULL;
                } else if (ava1_bits_get(&j->done, o - 1)) {
                    ava1_bits_set(&ndone, i);
                }
                if (j->lf[o - 1]) {
                    nlf[i] = j->lf[o - 1];
                    j->lf[o - 1] = NULL;
                    ava1_rset_clear(&nlf[i]->written); /* never synced: not in the map, sent again */
                    /* The old source's root is not this one's: the commit waits for the new FileRoot,
                     * else a part file whose every byte was durable would commit against the old root. */
                    if (j->reverify && !same) nlf[i]->has_root = nlf[i]->root_journaled = 0;
                    snprintf(a, sizeof a, "%s/%u.ob", j->dir, o - 1);
                    snprintf(b, sizeof b, "%s/%u.ob.m", j->dir, i);
                    (void)rename(a, b); /* same directory */
                }
            } else if (oe->kind == AVA1_ENTRY_FILE &&
                       (j->lf[o - 1] || ava1_bits_get(&j->done, o - 1) || ne->kind != AVA1_ENTRY_FILE)) {
                /* Never splice old and new bytes: the old part file goes now. */
                free_lf(j, o - 1, j->lf[o - 1]);
                j->lf[o - 1] = NULL;
                ava1_apply_path(j, o - 1, 1, p, sizeof p);
                drop_path(p, 0, d, &nd, &nomem);
                if (ne->kind == AVA1_ENTRY_FILE) ava1_bits_set(changed, i);
            }
            break;
        }
    }
    /* Entries the new manifest no longer has: their part files go, and inside a staged tree
     * (ours alone) their finished files and emptied folders too, or the final rename would
     * deliver them. In place, a finished file is the user's now and stays. Children first. */
    for (i = j->m.n; i-- > 0;) {
        if (ava1_bits_get(&seen, i)) continue;
        if (j->m.e[i].kind == AVA1_ENTRY_FILE) {
            /* Also without a state: a file written or preallocated just before a restart is in no journal. */
            ava1_apply_path(j, i, 1, p, sizeof p);
            drop_path(p, 0, d, &nd, &nomem);
            /* (A game's metadata waits under a name of its own, which is no user's file.) */
            if (ava1_bits_get(&j->done, i) && (ours || (!(j->flags & AVA1_JF_SINGLE_FILE) && ava1_mstore_held(&j->m, ava1_mstore_path(&j->m, i))))) {
                ava1_apply_path(j, i, 0, p, sizeof p);
                drop_path(p, 0, d, &nd, &nomem);
            }
        } else if (ours) {
            ava1_apply_path(j, i, 0, p, sizeof p);
            drop_path(p, 1, d, &nd, &nomem);
        }
    }
    /* Second step of the outboard renames; drop the outboards nobody carried. The states freed
     * here are only safe to free because nothing else touches j->lf while the job thread
     * re-prepares: the feeder hands no lane frame over (feed_hold) and a FileRoot waits for the
     * new manifest (ava1_apply_root). */
    for (i = 0; i < j->m.n; i++) {
        snprintf(a, sizeof a, "%s/%u.ob", j->dir, i);
        (void)unlink(a);
        free_lf(j, i, j->lf[i]);
        j->lf[i] = NULL;
    }
    if (ava1_data_test_remap_delay_ms) ava1_platform_sleep_ms(ava1_data_test_remap_delay_ms);
    for (i = 0; i < in->n; i++)
        if (nlf[i]) {
            snprintf(a, sizeof a, "%s/%u.ob.m", j->dir, i);
            snprintf(b, sizeof b, "%s/%u.ob", j->dir, i);
            (void)rename(a, b);
        }
    if ((d[nd].dir = strdup(j->dir)) != NULL) d[nd++].id = 0;
    else nomem = 1;
    for (k = 0; k < nd;) { /* a folder removed itself needs no sync (its parent gets one) */
        struct stat st;
        if (lstat(d[k].dir, &st) == 0) {
            k++;
            continue;
        }
        free(d[k].dir);
        d[k] = d[--nd];
    }
    /* the renames and removals are durable before the journal names the new ids */
    rc = ava1_sync_dirset(j, d, nd, 0);
    /* The resume check follows each file to its new id (M1): a torn tail is still caught. */
    for (k = 0; k < j->last_ranges_n; k++) {
        uint32_t f = j->last_ranges[k].file_id;
        if (f < j->m.n && o2n[f] != NONE) {
            j->last_ranges[kept] = j->last_ranges[k];
            j->last_ranges[kept++].file_id = o2n[f];
        }
    }
    j->last_ranges_n = kept;
    pthread_mutex_lock(&j->mu);
    tally_move(&j->bad_blocks, o2n, j->m.n);
    tally_move(&j->bad_files, o2n, j->m.n);
    pthread_mutex_unlock(&j->mu);
    free(slot);
    free(o2n);
    free(d);
    ava1_bits_free(&seen);
    pthread_mutex_lock(&j->mu);
    free(j->lf);
    ava1_bits_free(&j->done);
    ava1_bits_free(&j->proven);
    ava1_mstore_free(&j->m);
    j->m = *in;
    memset(in, 0, sizeof *in);
    j->lf = nlf;
    j->done = ndone;
    j->proven = nproven;
    ava1_lflist_rebuild(j); /* the files moved to new ids */
    pthread_mutex_unlock(&j->mu);
    return rc || nomem ? -1 : 0;
}

/* ---- prepare ----------------------------------------------------------------------- */

/* The drive did not say whether something is there, or did not let it be opened (`e`): nothing is decided on that, as
 * "it is gone" would throw away finished work. The job ends for now, and a resume asks again. */
static uint16_t cannot_look(int e, char *msg, size_t cap) {
    snprintf(msg, cap, "the destination cannot be read right now: %s", strerror(e));
    return ava1_try_later(e) ? AVA1_ERR_BUSY : AVA1_ERR_IO;
}

/* Takes <root> for a staged job: mkdir(<root>) is the lock that keeps anyone else's folder
 * from being replaced by the final rename (SPEC.md §11.6). A journaled hold recognises the
 * empty folder as ours on resume. */
static uint16_t take_dest(ava1_job_t *j, int fresh, char *msg, size_t cap) {
    char parent[AVA1_PATH_CAP];
    struct stat st;
    int rc;
    if (!j->staged || (j->flags & AVA1_JF_SINGLE_FILE)) return AVA1_STATUS_OK;
    ava1_parent_of(j->root, parent, sizeof parent);
    if (ava1_mkdirs(parent, 1) != 0) {
        snprintf(msg, cap, "cannot create the folder that holds the destination");
        return AVA1_ERR_IO;
    }
    if (mkdir(j->root, AVA1_CONSOLE_DIR_MODE) == 0) {
        if ((rc = ava1_sync_dir(parent)) != 0) {
            /* Not recorded as ours: it would look like someone else's. Should it not go now, a copy still knows it
             * and clears it away (ava1_copy_clear). */
            if (rmdir(j->root) != 0 && errno != ENOENT) j->dest_held = 1;
            snprintf(msg, cap, "syncing the destination's folder failed: %s", strerror(rc));
            return AVA1_ERR_IO;
        }
    } else if (errno != EEXIST) {
        snprintf(msg, cap, "cannot create the destination: %s", strerror(errno));
        return AVA1_ERR_IO;
    } else if (lstat(j->root, &st) != 0) { /* only a definite answer ends the job for good */
        return cannot_look(errno, msg, cap);
    } else if (!j->dest_held || !S_ISDIR(st.st_mode)) {
        snprintf(msg, cap, "the destination already exists");
        return AVA1_ERR_EXISTS;
    } else if (dir_has_entries(j->root)) { /* somebody put something into it: said now, not after the last byte */
        snprintf(msg, cap, "the destination is not empty%s", j->kind == AVA1_JOB_COPY ? "" : "; the files are in .ava-part");
        return AVA1_ERR_EXISTS;
    }
    if (!j->dest_held) {
        j->dest_held = 1;
        if (!fresh && ava1_apply_compact(j) != 0) { /* records the hold: unrecorded, it would look like someone else's */
            if (rmdir(j->root) == 0 || errno == ENOENT) j->dest_held = 0;
            snprintf(msg, cap, "writing the job's journal failed");
            return AVA1_ERR_IO;
        }
    }
    return AVA1_STATUS_OK;
}

typedef struct {
    uint32_t stripes;
    ava1_bits_t hit;
    pthread_mutex_t mu;
} policy_t;

/* The file at `p` is a regular file whose BLAKE3 (its root, SPEC.md §13.1) is `want`. A job that is to stop does not
 * read on (0, and j->stopping says that this means nothing). `settle`: it may just have been written, so it is synced. */
static int hashes_to(ava1_job_t *j, const char *p, const uint8_t want[32], int settle) {
    blake3_hasher h;
    uint8_t *buf = malloc(1u << 20), out[32];
    int fd = open(p, O_RDONLY | O_NOFOLLOW), ok = 0;
    ssize_t k = -1;
    if (buf && fd >= 0) {
        blake3_hasher_init(&h);
        while (!j->stopping && ((k = read(fd, buf, 1u << 20)) > 0 || (k < 0 && errno == EINTR))) {
            if (k > 0) blake3_hasher_update(&h, buf, (size_t)k);
            ava1_job_worked(j);
        }
        blake3_hasher_finalize(&h, out, 32);
        ok = k == 0 && memcmp(out, want, 32) == 0 && (!settle || fsync(fd) == 0);
    }
    if (fd >= 0) close(fd);
    free(buf);
    return ok;
}

/* Forgets a file's part in progress: part file, outboard and state (it is done another way). */
static void drop_part(ava1_job_t *j, uint32_t id) {
    char p[AVA1_PATH_CAP], f[AVA1_PATH_CAP], ob[600];
    ava1_lfile_t *lf;
    ava1_apply_path(j, id, 1, p, sizeof p);
    ava1_apply_path(j, id, 0, f, sizeof f);
    if (p[0] && strcmp(p, f) != 0) (void)unlink(p);
    snprintf(ob, sizeof ob, "%s/%u.ob", j->dir, id);
    (void)unlink(ob);
    pthread_mutex_lock(&j->mu);
    lf = j->lf[id];
    j->lf[id] = NULL;
    if (lf) ava1_lf_close_fds(j, id, lf);
    pthread_mutex_unlock(&j->mu);
    free_lf(j, id, lf);
}

static int file_matches(ava1_job_t *j, uint32_t id) {
    const ava1_ment_t *e = &j->m.e[id];
    const uint8_t *want;
    char p[AVA1_PATH_CAP];
    struct stat st;
    ava1_apply_path(j, id, 0, p, sizeof p);
    if (!p[0] || lstat(p, &st) != 0 || !S_ISREG(st.st_mode) || (uint64_t)st.st_size != e->size) return 0;
    if (j->policy == AVA1_POLICY_SKIP_EXISTING) return ava1_has_time(j, &st, e->mtime);
    if (j->policy == AVA1_POLICY_VERIFY && (want = ava1_mstore_root(&j->m, id)) != NULL)
        return hashes_to(j, p, want, ava1_own_tree(j));
    return 0;
}

static void policy_stripe(ava1_job_t *j, void *arg, uint32_t s) {
    policy_t *p = arg;
    uint32_t i;
    for (i = s; i < j->m.n && !j->stopping; i += p->stripes) {
        if (j->m.e[i].kind != AVA1_ENTRY_FILE || ava1_bits_get(&j->done, i)) continue;
        if (ava1_own_tree(j) && j->lf[i]) continue; /* on its way: it has its whole size from the start */
        ava1_job_worked(j);
        if (file_matches(j, i)) {
            pthread_mutex_lock(&p->mu);
            ava1_bits_set(&p->hit, i);
            pthread_mutex_unlock(&p->mu);
        }
    }
}

static int journal_files(ava1_job_t *j, const ava1_bits_t *b) {
    size_t cap = 12u * (size_t)j->m.n + 16;
    uint8_t *fb = malloc(cap), *body = malloc(cap + 64);
    ava1_w_t fw, w;
    ava1_jnl_batch_t jb;
    int rc = -1;
    if (fb && body) {
        ava1_w_init(&fw, fb, cap);
        if (ava1_bits_append_runs(b, &fw) == 0) {
            memset(&jb, 0, sizeof jb);
            jb.files = fb;
            jb.files_len = (uint32_t)fw.len;
            ava1_w_init(&w, body, cap + 64);
            if (ava1_jnl_batch_encode(&jb, &w) == 0) rc = ava1_apply_jnl_append(j, AVA1_JNL_BATCH, body, w.len);
        }
    }
    free(fb);
    free(body);
    return rc;
}

/* `len` bytes at `off`: 0, the errno, or -1 when the file ends before. */
static int read_at(int fd, uint8_t *buf, size_t len, uint64_t off) {
    size_t got = 0;
    while (got < len) {
        ssize_t k = pread(fd, buf + got, len - got, (off_t)(off + got));
        if (k < 0 && errno == EINTR) continue;
        if (k < 0) return errno;
        if (k == 0) return -1;
        got += (size_t)k;
    }
    return 0;
}

/* §13.4: re-hash the durable groups of the last journaled batch from the part file and
 * compare them with the outboard; a file whose bytes differ starts over (silently). An errno when a file could not be
 * looked at now: it has not started over, and the resume is to be tried again. */
static int resume_check(ava1_job_t *j) {
    uint8_t *buf = malloc(AVA1_GROUP_LEN);
    uint32_t k;
    char p[AVA1_PATH_CAP], obp[600];
    int err = 0;
    if (!buf) return ENOMEM;
    /* Every chunk of this job is followed by its hashes in the job's own folder. A part file that is newer than those was
     * written to by somebody else: a job that was stopped too, and that this one does not know (the drive was at another
     * console, or the version then did not look out for it). All of it is read, not the end alone. */
    for (k = 0; k < j->m.n && !err; k++) {
        const ava1_lfile_t *lf = j->lf[k];
        struct stat st, os;
        size_t r;
        if (!lf || !lf->durable.n || ava1_bits_get(&j->done, k)) continue;
        ava1_apply_path(j, k, 1, p, sizeof p);
        snprintf(obp, sizeof obp, "%s/%u.ob", j->dir, k);
        if (!p[0] || lstat(p, &st) != 0 || lstat(obp, &os) != 0 || st.st_mtime <= os.st_mtime + 2) continue; /* exFAT: 2 s */
        fprintf(stderr, "[ava1] job %02x%02x%02x%02x: file %u was written to after this job stopped: all of it is checked\n", j->id[0],
                j->id[1], j->id[2], j->id[3], (unsigned)k);
        for (r = 0; r < lf->durable.n && !err; r++) {
            ava1_file_range_t g;
            g.file_id = k;
            g.offset = lf->durable.v[2 * r];
            g.len = lf->durable.v[2 * r + 1] - g.offset;
            if (check_range(j, &g) != 0) err = ENOMEM;
        }
    }
    for (k = 0; k < j->last_ranges_n && !err; k++) {
        ava1_file_range_t g = j->last_ranges[k];
        ava1_lfile_t *lf;
        uint64_t size, gi;
        int fd, ob = -1, bad = 0;
        if (g.file_id >= j->m.n || ava1_bits_get(&j->done, g.file_id) || !(lf = j->lf[g.file_id])) continue;
        size = j->m.e[g.file_id].size;
        if (ava1_groups_of(size) < 2) continue; /* one-group files are hashed whole at commit */
        ava1_apply_path(j, g.file_id, 1, p, sizeof p);
        snprintf(obp, sizeof obp, "%s/%u.ob", j->dir, g.file_id);
        fd = p[0] ? open(p, O_RDONLY | O_NOFOLLOW) : -1;
        if (fd < 0 && p[0] && not_there(errno)) continue; /* reconcile() decides what a missing part means */
        if (fd < 0 && p[0] && errno != ELOOP && errno != EMLINK) err = errno;
        else if (fd < 0) bad = 1; /* a link has taken its place, or its name does not fit any more */
        if (!err && !bad && (ob = open(obp, O_RDONLY)) < 0) {
            if (not_there(errno)) bad = 1;
            else err = errno;
        }
        for (gi = g.offset / AVA1_GROUP_LEN; !bad && !err && gi * AVA1_GROUP_LEN < g.offset + g.len && gi * AVA1_GROUP_LEN < size; gi++) {
            uint64_t gs = gi * AVA1_GROUP_LEN, glen = size - gs < AVA1_GROUP_LEN ? size - gs : AVA1_GROUP_LEN;
            uint8_t cv[32], want[32];
            if (j->stopping) {
                err = EINTR;
                break;
            }
            if (!ava1_rset_covers(&lf->durable, gs, gs + glen)) continue; /* reset since, or not whole */
            ava1_job_worked(j);
            int e = read_at(fd, buf, (size_t)glen, gs);
            if (!e) e = read_at(ob, want, 32, gi * 32u);
            if (e) { /* a part of the drive that cannot be read is written anew */
                if (e > 0 && ava1_try_later(e)) err = e;
                else bad = 1;
                break;
            }
            ava1_b3_group_cv(buf, (size_t)glen, gi, cv);
            bad = memcmp(cv, want, 32) != 0;
        }
        if (fd >= 0) close(fd);
        if (ob >= 0) close(ob);
        if (bad && !err && lf->durable.n) ava1_apply_reset(j, g.file_id, 0);
    }
    free(buf);
    if (!err) forget_ranges(j);
    return err;
}

/* A file whose every range and root are durable but that is not done was mid-commit when
 * the job stopped. Its part file still there: the commit runs again after the map. Gone:
 * the rename happened, so the file in place is it if it hashes to the root — journal it
 * done. A file with durable ranges whose part file is gone, or anything else, starts over.
 * The commit itself never recreates a missing part. */
static uint16_t reconcile(ava1_job_t *j, char *msg, size_t cap) {
    ava1_bits_t ok;
    uint32_t i;
    int any = 0;
    if (ava1_bits_init(&ok, j->m.n) != 0) {
        snprintf(msg, cap, "out of memory");
        return AVA1_ERR_INTERNAL;
    }
    for (i = 0; i < j->m.n; i++) {
        ava1_lfile_t *lf = j->lf[i];
        const ava1_ment_t *e = &j->m.e[i];
        char p[AVA1_PATH_CAP], f[AVA1_PATH_CAP];
        uint8_t root[32];
        struct stat st;
        int whole;
        if (e->kind != AVA1_ENTRY_FILE || !lf || ava1_bits_get(&j->done, i)) continue;
        pthread_mutex_lock(&j->mu);
        whole = lf->has_root && lf->root_journaled && (e->size == 0 || ava1_rset_covers(&lf->durable, 0, e->size));
        memcpy(root, lf->root, 32);
        pthread_mutex_unlock(&j->mu);
        if (!whole && !lf->durable.n) continue;
        ava1_apply_path(j, i, 1, p, sizeof p);
        ava1_apply_path(j, i, 0, f, sizeof f);
        if (p[0] && lstat(p, &st) == 0) {
            if (S_ISREG(st.st_mode)) {
                /* Whole: commit_ready. Unless it was cut since, or its hashes are gone: then there is nothing to go on with. */
                char obp[600];
                struct stat os;
                int short_ = lf->durable.n && (uint64_t)st.st_size < lf->durable.v[2 * lf->durable.n - 1];
                snprintf(obp, sizeof obp, "%s/%u.ob", j->dir, i);
                if (short_ || (ava1_groups_of(e->size) >= 2 && lstat(obp, &os) != 0 && not_there(errno))) ava1_apply_reset(j, i, 0);
                continue;
            }
        } else if (p[0] && !not_there(errno)) {
            ava1_bits_free(&ok); /* what is in `ok` is found again by the next try */
            return cannot_look(errno, msg, cap);
        }
        /* The part file is gone: only a finished rename explains that for a whole file. */
        if (whole && p[0] && f[0] && strcmp(p, f) != 0 && lstat(f, &st) == 0 && S_ISREG(st.st_mode) &&
            (uint64_t)st.st_size == e->size && hashes_to(j, f, root, 0)) {
            /* The run that renamed it stopped before the folder's sync, or that sync failed. */
            int e2;
            ava1_parent_of(f, p, sizeof p);
            if ((e2 = ava1_sync_dir(p)) != 0) {
                ava1_bits_free(&ok);
                snprintf(msg, cap, "syncing the folder failed: %s", strerror(e2));
                return AVA1_ERR_IO;
            }
            ava1_bits_set(&ok, i);
            any = 1;
        } else if (!j->stopping) { /* cut short, the check says nothing */
            /* The new part file first: where none can be made (the drive is not there) the journal stays as it is. */
            int fd = p[0] ? open(p, O_WRONLY | O_CREAT | O_NOFOLLOW, 0600) : -1;
            if (fd < 0 && p[0]) {
                int e2 = errno;
                ava1_bits_free(&ok);
                snprintf(msg, cap, "cannot write %.60s: %s", ava1_mstore_path(&j->m, i), strerror(e2));
                return AVA1_ERR_IO;
            }
            if (fd >= 0) close(fd);
            ava1_apply_reset(j, i, 0);
        }
    }
    if (any) {
        if (journal_files(j, &ok) != 0) {
            ava1_bits_free(&ok);
            snprintf(msg, cap, "journal append failed");
            return AVA1_ERR_IO;
        }
        for (i = 0; i < j->m.n; i++)
            if (ava1_bits_get(&ok, i)) {
                pthread_mutex_lock(&j->mu);
                ava1_bits_set(&j->done, i);
                pthread_mutex_unlock(&j->mu);
                drop_part(j, i); /* only its outboard is left */
            }
    }
    ava1_bits_free(&ok);
    return AVA1_STATUS_OK;
}

/* A manifest need not list a file's parent folders (SPEC.md 15.1), and every open and mkdir
 * below follows a symlinked folder on the way (O_NOFOLLOW guards the last component only). So
 * each folder that already exists between the base and an entry must be a real folder, not a
 * symbolic link (which would lead the job's writes out of the destination, past may_write) nor
 * a file: SPEC.md 15.5's ERR_PATH. What does not exist yet this job makes itself, and it makes
 * folders only. `last` is the parent checked before (its every folder passed); a manifest lists
 * siblings together, so most entries cost no lstat at all. */
static uint16_t ancestors_ok(const ava1_job_t *j, const char *rel, char *last, char *msg, size_t cap) {
    char p[AVA1_PATH_CAP];
    struct stat st;
    const char *slash = strrchr(rel, '/');
    size_t n = slash ? (size_t)(slash - rel) : 0, from = 0, bl = strlen(j->base), i;
    if (!n || bl + 1 + n >= sizeof p) return AVA1_STATUS_OK; /* too long: never opened (ava1_apply_path) */
    if (strncmp(last, rel, n) == 0 && (last[n] == 0 || last[n] == '/')) return AVA1_STATUS_OK;
    for (i = 0; i < n && rel[i] == last[i]; i++)
        if (rel[i] == '/') from = i; /* the folders before `from` passed with `last` */
    if (i < n && rel[i] == '/' && last[i] == 0) from = i; /* `last` is itself one of them */
    snprintf(p, sizeof p, "%s/%.*s", j->base, (int)n, rel);
    for (i = from ? from + 1 : 0; i <= n; i++) {
        if (i < n && rel[i] != '/') continue;
        p[bl + 1 + i] = 0;
        if (lstat(p, &st) != 0) {
            int e = errno;
            if (e == ENOENT) break; /* nothing below it exists either */
            snprintf(msg, cap, "cannot check %.80s: %s", p + bl + 1, strerror(e));
            return AVA1_ERR_IO;
        }
        if (S_ISLNK(st.st_mode) || !S_ISDIR(st.st_mode)) {
            snprintf(msg, cap, "%.100s is %s", p + bl + 1, S_ISLNK(st.st_mode) ? "a symbolic link" : "not a folder");
            return AVA1_ERR_PATH;
        }
        if (i < n) p[bl + 1 + i] = '/';
    }
    memcpy(last, rel, n);
    last[n] = 0;
    return AVA1_STATUS_OK;
}

/* The base folder and every directory entry (merge mode refuses one that is a symlink, and one
 * under a symlinked folder), the parents of what was created synced; then the policies and the
 * resume check. */
/* JF_REVERIFY: one stripe of the finished files a resume carried over (j->recheck). */
static void recheck_stripe(ava1_job_t *j, void *arg, uint32_t s) {
    policy_t *p = arg;
    uint32_t i;
    for (i = s; i < j->m.n && !j->stopping; i += p->stripes) {
        const uint8_t *want;
        char path[AVA1_PATH_CAP];
        struct stat st;
        if (!ava1_bits_get(&j->recheck, i) || j->m.e[i].kind != AVA1_ENTRY_FILE) continue;
        ava1_job_worked(j);
        if (!(want = ava1_mstore_root(&j->m, i))) continue; /* no root to prove it: sent again */
        ava1_apply_path(j, i, 0, path, sizeof path);
        if (!path[0] || lstat(path, &st) != 0 || !S_ISREG(st.st_mode) || (uint64_t)st.st_size != j->m.e[i].size)
            continue;
        if (hashes_to(j, path, want, 0)) {
            pthread_mutex_lock(&p->mu);
            ava1_bits_set(&p->hit, i);
            pthread_mutex_unlock(&p->mu);
        }
    }
}

/* The finished files a JF_REVERIFY resume carried over count again only when they hash to the new
 * manifest's roots (SPEC.md §11.5); the others are sent again. Staged or in place: they are ours. */
static uint16_t recheck_carried(ava1_job_t *j) {
    policy_t pol;
    uint16_t status = AVA1_STATUS_OK;
    uint32_t i;
    memset(&pol, 0, sizeof pol);
    pol.stripes = j->want_workers ? j->want_workers : 1;
    if (ava1_bits_init(&pol.hit, j->m.n) != 0) return AVA1_ERR_INTERNAL;
    pthread_mutex_init(&pol.mu, NULL);
    /* Also when it was cut short: what it found by then need not be read again by the next try. */
    (void)ava1_apply_parallel(j, recheck_stripe, &pol, pol.stripes);
    if (ava1_bits_count(&pol.hit)) {
        if (journal_files(j, &pol.hit) != 0) status = AVA1_ERR_IO;
        else
            for (i = 0; i < j->m.n; i++)
                if (ava1_bits_get(&pol.hit, i)) {
                    pthread_mutex_lock(&j->mu);
                    ava1_bits_set(&j->done, i);
                    ava1_bits_set(&j->proven, i);
                    pthread_mutex_unlock(&j->mu);
                }
    }
    ava1_bits_free(&pol.hit);
    pthread_mutex_destroy(&pol.mu);
    return status;
}

/* ---- names another job still counts as its own ------------------------------------- */

/* Two jobs can write the same file names, one after the other: into a folder that was there, or a single file (a new
 * folder is staged apart). The first one may have stopped on the way. Its part file is about to become ours, and going
 * on later it would take our bytes for its own, since it trusts its journal. So before the first byte is written it
 * forgets the files both name, for good: should it go on, it sends them again. And its log is settled first, or the old
 * small files in it would be written over the new ones. */

/* Where a job's names lie: in its root, or for a single file in the folder around it. */
typedef struct {
    char dir[AVA1_MAX_PATH + 1];
    const char *one; /* the single file's name, or NULL */
} place_t;

static void place_of(const char *root, uint32_t flags, place_t *p) {
    char *s;
    snprintf(p->dir, sizeof p->dir, "%s", root);
    p->one = NULL;
    if ((flags & AVA1_JF_SINGLE_FILE) && (s = strrchr(p->dir, '/')) != NULL) {
        *s = 0;
        p->one = s + 1;
    }
}

/* What this job is about to write. */
typedef struct {
    place_t at;
    ava1_names_t names;
    ava1_place_t place; /* of `at.dir` */
} claim_t;

static int claim_init(claim_t *c, const ava1_job_t *j) {
    memset(c, 0, sizeof *c);
    place_of(j->root, j->flags, &c->at);
    ava1_place_of(c->at.dir, &c->place);
    return c->at.one ? 0 : ava1_names_init(&c->names, &j->m);
}

/* How the folder `dir` lies to ours: 0 when neither is in the other, else 1 with either *in (its path in ours) or *under
 * (our path in it) not empty, or both empty when they are the same. */
static int related(const claim_t *c, const char *dir, const char **in, const char **under) {
    const char *ours = c->at.dir, *theirs = dir, *r;
    ava1_place_t at;
    int k;
    *in = *under = "";
    for (k = 0; k < 2; k++) {
        if ((r = ava1_path_below(theirs, ours)) != NULL) *in = r;
        else if ((r = ava1_path_below(ours, theirs)) != NULL) *under = r;
        if (r) return 1;
        if (k) return 0;
        /* by their names they are two: on the drive, below a folder that both go through */
        ava1_place_of(dir, &at);
        if (ava1_place_common(c->at.dir, &c->place, dir, &at, &ours, &theirs) <= 0) return 0;
    }
    return 0;
}

/* The file the other job calls `name` is one of ours too. */
static int we_write(const claim_t *c, const char *in, const char *under, const char *name) {
    size_t u = strlen(under);
    if (u) {
        if (strncasecmp(name, under, u) != 0 || name[u] != '/') return 0;
        name += u + 1;
    }
    if (c->at.one) return !*in && strcasecmp(name, c->at.one) == 0;
    return ava1_names_has(&c->names, in, name);
}

/* How many files of the job at `root` with the files `m` are ours too. `left` (may be NULL) gets the others and every
 * folder; -1 out of memory. */
static int64_t shared_names(const claim_t *c, const char *root, uint32_t flags, const ava1_mstore_t *m, ava1_mstore_t *left) {
    place_t *at = malloc(sizeof *at);
    const char *in, *under;
    int64_t n = 0;
    uint32_t i;
    if (!at) return -1;
    place_of(root, flags, at);
    if (related(c, at->dir, &in, &under))
        for (i = 0; i < m->n && n >= 0; i++) {
            const char *name = at->one ? at->one : ava1_mstore_path(m, i);
            if (m->e[i].kind == AVA1_ENTRY_FILE && we_write(c, in, under, name)) n++;
            else if (left) {
                ava1_manifest_entry_t e;
                const uint8_t *r = ava1_mstore_root(m, i);
                memset(&e, 0, sizeof e);
                e.file_id = left->n;
                e.kind = m->e[i].kind;
                e.mode = m->e[i].mode;
                e.size = m->e[i].size;
                e.mtime = m->e[i].mtime;
                e.path = (const uint8_t *)ava1_mstore_path(m, i);
                e.path_len = (uint16_t)strlen((const char *)e.path);
                if (r) {
                    e.has_root = 1;
                    memcpy(e.root, r, 32);
                }
                if (ava1_mstore_add(left, &e) != 0) n = -1;
            }
        }
    free(at);
    return n;
}

static uint16_t adopt(ava1_job_t *j, ava1_mstore_t *in, const uint8_t hash[32], char *msg, size_t cap);
static int tree_in_place(const ava1_job_t *j);
static int is_its_tree(ava1_job_t *j);

static uint16_t busy_other(char *msg, size_t cap) {
    snprintf(msg, cap, "the console is finishing another transfer to the same files; try again");
    return AVA1_ERR_BUSY;
}

/* `t` is another job's directory, loaded (load_from_disk) and held: it gives up what is ours. */
static uint16_t give_way(ava1_job_t *t, const claim_t *c, char *msg, size_t cap) {
    ava1_mstore_t left;
    uint8_t hash[32];
    int64_t n;
    uint32_t files;
    uint16_t st = AVA1_STATUS_OK;
    if (t->replay_done && t->replay_status == AVA1_STATUS_OK) return AVA1_STATUS_OK; /* it ended; its files are the user's */
    if (t->staged && !(t->flags & AVA1_JF_SINGLE_FILE)) return AVA1_STATUS_OK; /* a new folder: it has a tree of its own */
    memset(&left, 0, sizeof left);
    n = shared_names(c, t->root, t->flags, &t->m, &left);
    files = left.files;
    if (n > 0) {
        ava1_mstore_hash(&left, hash);
        st = adopt(t, &left, hash, msg, cap); /* its journal is safe on the drive when this returns */
        if (st == AVA1_STATUS_OK) {
            fprintf(stderr, "[ava1] job %02x%02x%02x%02x: %lld of its files are written by another transfer now; it starts them "
                    "over should it go on\n", t->id[0], t->id[1], t->id[2], t->id[3], (long long)n);
            if (!files) { /* nothing of it is left to go on with */
                ava1_jnl_close(&t->jnl);
                (void)ava1_rm_tree(t->dir);
            }
        }
    } else if (n < 0) {
        snprintf(msg, cap, "out of memory");
        st = AVA1_ERR_INTERNAL;
    }
    ava1_mstore_free(&left);
    return st;
}

/* By their names, whatever the case of the letters, `theirs` and `ours` are one folder. Two when the drive tells them apart: theirs is
 * there and ours is not, or is another one. */
static int two_folders(const char *theirs, const char *ours) {
    struct stat a, b;
    return strcmp(theirs, ours) != 0 && stat(theirs, &a) == 0 && (stat(ours, &b) != 0 || (a.st_ino && a.st_ino != b.st_ino));
}

/* One other job, by its directory's id. */
static uint16_t settle_other(ava1_job_t *j, const claim_t *c, const uint8_t id[16], char *msg, size_t cap) {
    static const uint8_t zero_owner[32];
    const uint64_t until = ava1_mono_ms() + 10000u;
    const char *in, *under;
    char dir[sizeof j->dir], root[AVA1_MAX_PATH + 1];
    uint8_t buf[AVA1_MAX_PATH + 256], *blob;
    ava1_jnl_open_t o;
    ava1_mstore_t m;
    ava1_job_t *t;
    place_t *at;
    size_t len;
    int64_t n = 0;
    int rc, near, same, tree, nothing = 0;
    uint16_t st;
    ava1_job_dir(ava1_data_cfg()->jobs_dir, id, dir, sizeof dir);
again:
    if (j->stopping) return busy_other(msg, cap);
    if ((t = ava1_job_find(id)) != NULL) { /* listed. One that still runs writes elsewhere (root_in_use) */
        int ended, ok, held = owner_is_recovery(t->owner);
        pthread_mutex_lock(&t->mu);
        ended = t->finished || t->stopping;
        ok = t->finished && t->final_status == AVA1_STATUS_OK;
        pthread_mutex_unlock(&t->mu);
        if ((!ended && !held) || (t->kind != AVA1_JOB_UPLOAD && t->kind != AVA1_JOB_COPY)) {
            ava1_job_put(t);
            return AVA1_STATUS_OK;
        }
        if (!held) {
            n = ok && !t->unswept_n ? 0 : shared_names(c, t->root, t->flags, &t->m, NULL);
            if (n <= 0) {
                ava1_job_put(t);
                return n < 0 ? busy_other(msg, cap) : AVA1_STATUS_OK;
            }
            if (ok) { /* done, but small files of it still wait in its log */
                rc = ava1_pack_drain(t);
                ava1_job_put(t);
                return rc ? busy_other(msg, cap) : AVA1_STATUS_OK;
            }
            if (ava1_job_retire(t) == 0) goto again; /* it failed: from its directory, then */
        } else {
            ava1_job_put(t); /* recovery has it, for a moment */
        }
        if (ava1_mono_ms() > until) return busy_other(msg, cap);
        ava1_platform_sleep_ms(20);
        goto again;
    }
    rc = ava1_jnl_peek_open(dir, buf, sizeof buf, &o);
    if (rc == AVA1_JNL_LATER) {
        if (ava1_mono_ms() > until) return busy_other(msg, cap);
        ava1_platform_sleep_ms(20);
        goto again;
    }
    if (rc != 0 || (o.kind != AVA1_JOB_UPLOAD && o.kind != AVA1_JOB_COPY) || !o.root_len || o.root_len > AVA1_MAX_PATH)
        return AVA1_STATUS_OK; /* no job that could go on */
    memcpy(root, o.root, o.root_len);
    root[o.root_len] = 0;
    if (ava1_jnl_ended_ok(dir) == 1 && ava1_dir_has_pack(dir) == 0) return AVA1_STATUS_OK; /* most are: before their drives are asked about places */
    if (!(at = malloc(sizeof *at))) return busy_other(msg, cap);
    place_of(root, o.flags, at);
    near = related(c, at->dir, &in, &under);
    same = near && !*in && !*under; /* the very folder */
    if (same && two_folders(at->dir, c->at.dir)) near = 0;
    free(at);
    if (!near) return AVA1_STATUS_OK;
    tree = (o.staged & 1) && !(o.flags & AVA1_JF_SINGLE_FILE);
    if (tree) {
        /* A new folder that is not finished has a tree of its own. But when ours is the same one, somebody has deleted its
         * (or this job would not have been let in): taken up again it would take our files for its own. */
        if (!ava1_own_tree(j) || !same || ava1_drive_away(dir, root, o.flags) > 0) return AVA1_STATUS_OK;
        nothing = 1;
    } else {
        /* The folder it wrote to was deleted: nothing of it is left, and what waits in its log must not come back among ours. */
        struct stat into;
        char where[AVA1_PATH_CAP];
        into_of(root, o.flags, where, sizeof where);
        nothing = stat(where, &into) != 0 && not_there(errno) && ava1_drive_away(dir, root, o.flags) <= 0;
    }
    if (nothing) {
        if (!(t = ava1_data_hold(id, root, 0))) {
            if (ava1_mono_ms() > until) return busy_other(msg, cap);
            ava1_platform_sleep_ms(20);
            goto again;
        }
        rc = ava1_rm_tree(dir);
        fprintf(stderr, "[ava1] job %02x%02x%02x%02x: the folder it wrote to was deleted, and another transfer makes it anew: it is forgotten\n",
                id[0], id[1], id[2], id[3]);
        ava1_job_free_one(t->id);
        ava1_job_put(t);
        return rc == 0 || rc == -ENOENT ? AVA1_STATUS_OK : busy_other(msg, cap);
    }
    memset(&m, 0, sizeof m);
    rc = ava1_manifest_file_read(dir, &blob, &len);
    if (rc != 0) return ava1_try_later(-rc) ? busy_other(msg, cap) : AVA1_STATUS_OK; /* unreadable: it would start afresh */
    if (ava1_mstore_from_blob(&m, blob, len) == 0) n = shared_names(c, root, o.flags, &m, NULL);
    free(blob);
    ava1_mstore_free(&m);
    if (n == 0) return AVA1_STATUS_OK;
    if (n < 0) return busy_other(msg, cap);
    /* Held like recovery holds one: a JobOpen for it is answered BUSY meanwhile. */
    if (!(t = ava1_job_create(id, zero_owner))) {
        if (ava1_mono_ms() > until) return busy_other(msg, cap);
        ava1_platform_sleep_ms(20);
        goto again;
    }
    t->flags = o.flags;
    {
        ava1_place_t where;
        ava1_place_of(root, &where);
        ava1_job_name(t, o.kind, root, &where);
    }
    snprintf(t->dir, sizeof t->dir, "%s", dir);
    t->ub_excluded = 1;
    rc = load_from_disk(t);
    /* Without its drive it is not there to give anything up; should its files be where ours go, that drive is here. */
    st = rc == 0 ? give_way(t, c, msg, cap) : rc == LOAD_UNRECOVERED ? busy_other(msg, cap) : AVA1_STATUS_OK;
    ava1_job_free_one(t->id);
    ava1_job_put(t);
    return st;
}

static uint16_t take_names(ava1_job_t *j, char *msg, size_t cap) {
    const char *jobs = ava1_data_cfg()->jobs_dir, *self = strrchr(j->dir, '/');
    uint8_t (*ids)[16];
    uint32_t n, k;
    uint16_t st = AVA1_STATUS_OK;
    claim_t *c;
    int e;
    if (!jobs[0] || !self) return AVA1_STATUS_OK;
    if ((e = job_ids(jobs, self + 1, &ids, &n)) != 0) return e == ENOMEM ? busy_other(msg, cap) : cannot_look(e, msg, cap);
    if (n) {
        c = malloc(sizeof *c);
        if (!c || claim_init(c, j) != 0) st = busy_other(msg, cap);
        for (k = 0; k < n && st == AVA1_STATUS_OK; k++) {
            st = settle_other(j, c, ids[k], msg, cap);
            ava1_job_worked(j);
        }
        if (c) ava1_names_free(&c->names);
        free(c);
    }
    free(ids);
    j->names_mine = st == AVA1_STATUS_OK;
    return st;
}

/* The folder was made, or written to, a moment ago. Its name may not be safe on the drive yet: a run that was stopped makes a folder and
 * does not come to sync it. (Every system writes out by itself what is older.) */
static int just_made(const struct stat *st) {
    const int64_t at = st->st_mtime > st->st_ctime ? st->st_mtime : st->st_ctime;
    return (int64_t)time(NULL) - at < 600;
}

static uint16_t prepare(ava1_job_t *j, char *msg, size_t cap) {
    uint32_t i, nd = 0;
    char p[AVA1_PATH_CAP], parent[AVA1_PATH_CAP], last[AVA1_PATH_CAP];
    struct stat st;
    uint16_t status;
    int rc;
    /* SPEC.md 11.8: a single-file job's manifest has one file entry. Every id of such a job
     * names <root> (ava1_apply_path), so a second entry would write over the first. */
    if ((j->flags & AVA1_JF_SINGLE_FILE) && (j->m.n != 1 || j->m.e[0].kind != AVA1_ENTRY_FILE)) {
        snprintf(msg, cap, "a single-file job has one file entry");
        return AVA1_ERR_PROTOCOL;
    }
    if (!j->names_mine && (status = take_names(j, msg, cap)) != AVA1_STATUS_OK) return status;
    j->names_mine = 0; /* for this run: another one may begin before the next */
    if ((status = take_dest(j, 0, msg, cap)) != AVA1_STATUS_OK) return status;
    if (!(j->flags & AVA1_JF_SINGLE_FILE)) {
        ava1_dirent_t *d = calloc((size_t)j->m.n + 1, sizeof *d);
        if (!d) {
            snprintf(msg, cap, "out of memory");
            return AVA1_ERR_INTERNAL;
        }
        if (stat(j->base, &st) == 0 && just_made(&st)) {
            ava1_parent_of(j->base, parent, sizeof parent);
            (void)ava1_sync_dir(parent); /* it may not be ours to sync */
        }
        if (ava1_mkdirs(j->base, 1) != 0) {
            snprintf(msg, cap, "cannot create the destination");
            free(d);
            return AVA1_ERR_IO;
        }
        if (lstat(j->base, &st) == 0) j->base_dev = st.st_dev;
        status = AVA1_STATUS_OK;
        last[0] = 0;
        for (i = 0; i < j->m.n && status == AVA1_STATUS_OK; i++) {
            const char *rel = ava1_mstore_path(&j->m, i);
            int new_one = 0;
            if (!rel) continue;
            ava1_job_worked(j);
            /* Files too: the policies below and every later open take their paths as given. */
            if ((status = ancestors_ok(j, rel, last, msg, cap)) != AVA1_STATUS_OK) break;
            if (j->m.e[i].kind != AVA1_ENTRY_DIR) continue;
            if (snprintf(p, sizeof p, "%s/%s", j->base, rel) >= (int)sizeof p) {
                snprintf(msg, cap, "a path is too long");
                status = AVA1_ERR_PATH;
            } else if (lstat(p, &st) == 0) {
                if (S_ISLNK(st.st_mode) && !j->staged) {
                    snprintf(msg, cap, "%.100s is a symbolic link", rel);
                    status = AVA1_ERR_PATH;
                } else if (!S_ISDIR(st.st_mode)) {
                    snprintf(msg, cap, "%.100s is not a folder", rel);
                    status = AVA1_ERR_PATH;
                } else {
                    new_one = just_made(&st);
                }
            } else if (mkdir(p, AVA1_CONSOLE_DIR_MODE) == 0 || (errno == ENOENT && ava1_mkdirs(p, 1) == 0)) {
                new_one = 1;
            } else {
                int e = errno;
                snprintf(msg, cap, "cannot create %.80s: %s", rel, strerror(e));
                status = AVA1_ERR_IO;
            }
            if (new_one) {
                ava1_parent_of(p, parent, sizeof parent);
                if (!(d[nd].dir = strdup(parent))) status = AVA1_ERR_INTERNAL;
                else d[nd++].id = i;
            }
        }
        rc = ava1_sync_dirset(j, d, nd, AVA1_HOOK_PREP_DIR_SYNCED); /* frees the strings */
        free(d);
        if (status != AVA1_STATUS_OK) return status;
        if (rc) {
            snprintf(msg, cap, "syncing the new folders failed");
            return AVA1_ERR_IO;
        }
    } else {
        ava1_parent_of(j->root, parent, sizeof parent);
        if (stat(parent, &st) == 0 && just_made(&st)) {
            ava1_parent_of(parent, p, sizeof p);
            (void)ava1_sync_dir(p);
        }
        if (ava1_mkdirs(parent, 1) != 0) {
            snprintf(msg, cap, "cannot create the destination's folder");
            return AVA1_ERR_IO;
        }
    }
    ava1_apply_settled_in(j);
    note_drive(j);
    /* JF_REVERIFY: the finished files a resume carried over count again only when they hash to the new
     * manifest's roots (SPEC.md §11.5); the others are sent again. Staged or not: they are ours. */
    if (j->recheck.n) {
        status = ava1_bits_count(&j->recheck) ? recheck_carried(j) : AVA1_STATUS_OK;
        ava1_bits_free(&j->recheck);
        if (status != AVA1_STATUS_OK) {
            snprintf(msg, cap, status == AVA1_ERR_IO ? "journal append failed" : "out of memory");
            return status;
        }
    }
    if (j->stopping) return AVA1_ERR_CANCELLED;
    /* Policies apply where the target can already exist: merge mode or a single file. And in a tree of our own to what an
     * earlier run left in it that its journal does not count as done, such as a check like the one above that was cut short. */
    if (ava1_own_tree(j) ? j->policy == AVA1_POLICY_VERIFY && j->tree_kept : j->policy != AVA1_POLICY_REPLACE) {
        policy_t pol;
        memset(&pol, 0, sizeof pol);
        pol.stripes = j->want_workers ? j->want_workers : 1;
        pthread_mutex_init(&pol.mu, NULL);
        if (ava1_bits_init(&pol.hit, j->m.n) == 0) {
            (void)ava1_apply_parallel(j, policy_stripe, &pol, pol.stripes); /* cut short: what it found counts */
            if (ava1_bits_count(&pol.hit)) {
                if (journal_files(j, &pol.hit) != 0) {
                    snprintf(msg, cap, "journal append failed");
                    status = AVA1_ERR_IO;
                } else {
                    for (i = 0; i < j->m.n; i++)
                        if (ava1_bits_get(&pol.hit, i)) {
                            pthread_mutex_lock(&j->mu);
                            ava1_bits_set(&j->done, i);
                            if (j->policy == AVA1_POLICY_VERIFY) ava1_bits_set(&j->proven, i);
                            pthread_mutex_unlock(&j->mu);
                            if (j->lf[i]) drop_part(j, i); /* the existing file won */
                        }
                }
            }
            ava1_bits_free(&pol.hit);
        }
        pthread_mutex_destroy(&pol.mu);
        if (status != AVA1_STATUS_OK) return status;
    }
    if (j->stopping) return AVA1_ERR_CANCELLED;
    if ((rc = resume_check(j)) != 0) return j->stopping ? AVA1_ERR_CANCELLED : cannot_look(rc, msg, cap);
    status = reconcile(j, msg, cap);
    return status == AVA1_STATUS_OK && j->stopping ? AVA1_ERR_CANCELLED : status;
}

static int is_its_tree(ava1_job_t *j);
/* ---- the job thread's events ------------------------------------------------------- */

/* A held staged job whose .ava-part is gone, whose <root> is a folder and whose files are
 * all done: the final rename happened. -1 (and errno) when that cannot be seen now. */
static int staged_tree_landed(ava1_job_t *j) {
    struct stat st;
    int all;
    if (!j->staged || !j->dest_held || (j->flags & AVA1_JF_SINGLE_FILE)) return 0;
    if (lstat(j->base, &st) == 0) return 0;
    if (errno != ENOENT) return not_there(errno) ? 0 : -1;
    if (lstat(j->root, &st) != 0) return not_there(errno) ? 0 : -1;
    if (!S_ISDIR(st.st_mode) || !is_its_tree(j)) return 0;
    pthread_mutex_lock(&j->mu);
    recount(j);
    /* With no files, "all done" says nothing about the tree: prepare must make its folders. */
    all = j->m.files > 0 && j->files_done >= j->m.files;
    if (all) j->prepared = 1;
    pthread_mutex_unlock(&j->mu);
    return all;
}

/* A staged job whose tree is in place: its .ava-part is gone and <root> is a folder. (Or a journaled Done
 * says so, whatever has taken the .ava-part name since.) -1 (and errno) when that cannot be seen now: taken for "no",
 * every file of a finished folder would be asked for again. */
static int tree_in_place(const ava1_job_t *j) {
    struct stat st;
    if (!j->staged || !j->dest_held || (j->flags & AVA1_JF_SINGLE_FILE)) return 0;
    if (!j->replay_done) {
        if (lstat(j->base, &st) == 0) return 0;
        if (errno != ENOENT) return not_there(errno) ? 0 : -1;
    }
    if (lstat(j->root, &st) != 0) return not_there(errno) ? 0 : -1;
    return S_ISDIR(st.st_mode);
}

/* No .ava-part any more, and <root> is a folder (tree_in_place); the journal has no Done. That is the job's own tree only if it had all its
 * files, as it is renamed last, and they are the ones there: of another job that wrote to the same place, or of the user, they have
 * other sizes and times. */
static int is_its_tree(ava1_job_t *j) {
    char p[AVA1_PATH_CAP];
    struct stat st;
    uint32_t i;
    int kept = -1;
    if (j->replay_done) return 1;
    pthread_mutex_lock(&j->mu);
    recount(j);
    pthread_mutex_unlock(&j->mu);
    if (!j->m.files || j->files_done < j->m.files) return 0;
    for (i = 0; i < j->m.n; i++) {
        const char *rel = ava1_mstore_path(&j->m, i);
        if (j->m.e[i].kind != AVA1_ENTRY_FILE) continue;
        if (snprintf(p, sizeof p, "%s/%s%s", j->root, rel, ava1_mstore_held(&j->m, rel) ? ".ava-hold" : "") >= (int)sizeof p) return 0;
        if (lstat(p, &st) != 0 && (!ava1_mstore_held(&j->m, rel) || snprintf(p, sizeof p, "%s/%s", j->root, rel) < 0 || lstat(p, &st) != 0))
            continue; /* deleted since */
        if (!S_ISREG(st.st_mode) || (uint64_t)st.st_size != j->m.e[i].size) return 0;
        if (j->m.e[i].mtime < 315619200u || j->m.e[i].mtime > 4354732799u) continue; /* (0: its sender knew none) exFAT has no date before 1980 or after 2107 */
        if ((uint64_t)st.st_mtime != j->m.e[i].mtime) {
            const int by_one = (uint64_t)st.st_mtime + 1 == j->m.e[i].mtime || (uint64_t)st.st_mtime == j->m.e[i].mtime + 1;
            if (kept < 0) kept = ava1_times_kept(j->root, j->id);
            if (kept == 1 || (kept == 2 && !by_one)) return 0;
        }
    }
    return 1;
}

/* From here on the job writes into <root> itself, like a merge; the caller has the journal say so. */
static void work_in_place(ava1_job_t *j) {
    pthread_mutex_lock(&j->mu);
    j->staged = j->dest_held = 0;
    snprintf(j->base, sizeof j->base, "%s", j->root);
    pthread_mutex_unlock(&j->mu);
}

/* A name of the manifest that a merge would write another file's part under (SPEC.md 15.1): the status. */
static uint16_t part_names_ok(const ava1_mstore_t *m, char *msg, size_t cap) {
    uint32_t pf, pe;
    int c = ava1_mstore_part_clash(m, &pf, &pe);
    if (c == 0) return AVA1_STATUS_OK;
    if (c > 0)
        snprintf(msg, cap, "%.48s is the name %.48s is written under until it is complete", ava1_mstore_path(m, pe),
                 ava1_mstore_path(m, pf));
    else snprintf(msg, cap, "out of memory");
    return c > 0 ? AVA1_ERR_PATH : AVA1_ERR_INTERNAL;
}

/* Where a question about names is asked: a folder of its own on the drive the job writes to. */
typedef struct {
    char dir[AVA1_PATH_CAP];
    int made; /* 1, 0 not yet, -1 it cannot be: nothing is asked, and the job meets the reason itself */
} probe_t;

static void probe_make(ava1_job_t *j, probe_t *q) {
    char at[AVA1_PATH_CAP], up[AVA1_PATH_CAP];
    struct stat st;
    q->made = -1;
    snprintf(at, sizeof at, "%s", j->root);
    while (stat(at, &st) != 0 || !S_ISDIR(st.st_mode)) { /* the folder around it that is there */
        if (strcmp(at, "/") == 0) return;
        ava1_parent_of(at, up, sizeof up);
        snprintf(at, sizeof at, "%s", up);
    }
    if (snprintf(q->dir, sizeof q->dir, "%s/.ava1-names-%02x%02x%02x%02x", at, j->id[0], j->id[1], j->id[2], j->id[3]) >=
            (int)sizeof q->dir - 256 ||
        !ava1_data_cfg()->may_write || !ava1_data_cfg()->may_write(q->dir))
        return;
    if (mkdir(q->dir, 0700) != 0 && (errno != EEXIST || ava1_rm_tree(q->dir) != 0 || mkdir(q->dir, 0700) != 0)) return;
    q->made = 1;
}

typedef struct {
    ava1_job_t *j;
    probe_t at;
} names_ask_t;

/* Whether the drive takes `a` and `b`, two paths of the list that differ in the case of letters, for one: each folder name
 * and the last one, where they differ. */
static int one_on_drive(void *ctx, const char *a, const char *b) {
    names_ask_t *q = ctx;
    if (!q->at.made) probe_make(q->j, &q->at);
    if (q->at.made < 0) return 0;
    for (;;) {
        size_t n = strcspn(a, "/"), k = strcspn(b, "/");
        if (n != k || memcmp(a, b, n) != 0) {
            char x[AVA1_PATH_CAP], y[AVA1_PATH_CAP];
            struct stat st;
            int fd, one;
            if (snprintf(x, sizeof x, "%s/%.*s", q->at.dir, (int)n, a) >= (int)sizeof x ||
                snprintf(y, sizeof y, "%s/%.*s", q->at.dir, (int)k, b) >= (int)sizeof y)
                return 0;
            if ((fd = open(x, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW, 0600)) < 0) return 0;
            close(fd);
            one = lstat(y, &st) == 0;
            (void)unlink(x);
            if (!one) return 0;
        }
        a += n;
        b += k;
        if (!*a || !*b) return !*a && !*b;
        a++;
        b++;
    }
}

/* The list names each file once (SPEC.md §11.2), on this drive too, and no file by the name another one is written under. */
static uint16_t names_ok(ava1_job_t *j, const ava1_mstore_t *m, char *msg, size_t cap) {
    names_ask_t *q;
    uint32_t a, b;
    int c;
    if (j->flags & AVA1_JF_SINGLE_FILE) return AVA1_STATUS_OK;
    if (!(q = calloc(1, sizeof *q))) c = -1;
    else {
        q->j = j;
        c = ava1_mstore_twins(m, one_on_drive, q, &a, &b);
        if (q->at.made > 0) (void)rmdir(q->at.dir);
        free(q);
    }
    if (c < 0) {
        snprintf(msg, cap, "out of memory");
        return AVA1_ERR_INTERNAL;
    }
    if (c > 0) {
        if (strcmp(ava1_mstore_path(m, a), ava1_mstore_path(m, b)) == 0)
            snprintf(msg, cap, "%.100s is in the list twice", ava1_mstore_path(m, a));
        else
            snprintf(msg, cap, "%.50s and %.50s are one name on this drive", ava1_mstore_path(m, a), ava1_mstore_path(m, b));
        return AVA1_ERR_PATH;
    }
    return j->staged ? AVA1_STATUS_OK : part_names_ok(m, msg, cap);
}

/* A list with the same names, sizes and times as before (its hash says no more, SPEC.md §11.3): its source may have changed
 * all the same. 1 when it names another root for a file; or with JF_REVERIFY when a finished file is still to be read for
 * this attempt. */
static int source_changed(const ava1_job_t *j, const ava1_mstore_t *in) {
    uint32_t i;
    for (i = 0; i < j->m.n; i++) {
        if (j->m.e[i].kind != AVA1_ENTRY_FILE) continue;
        if (other_root(j, i, in, i)) return 1;
        if (!j->reverify) continue;
        if (ava1_bits_get(&j->done, i) ? !(ava1_bits_get(&j->proven, i) && same_root(j, i, in, i))
                                       : j->lf[i] && !same_root(j, i, in, i))
            return 1;
    }
    return 0;
}

/* A resume (SPEC.md 13.4): finished files that were deleted since are not done, and are sent again. Before
 * the map, on the job thread, with nothing of the job in flight. */
static uint16_t resend_missing(ava1_job_t *j, char *msg, size_t cap) {
    ava1_bits_t lost;
    uint32_t i, gone;
    int placed = tree_in_place(j), e = errno;
    uint16_t status = AVA1_STATUS_OK;
    if (j->replay_done && j->replay_status != AVA1_STATUS_OK) return AVA1_STATUS_OK; /* it ended without them */
    if (placed < 0) return cannot_look(e, msg, cap);
    if (placed && !is_its_tree(j)) placed = 0;
    pthread_mutex_lock(&j->mu);
    if (j->replay_done)
        for (i = 0; i < j->m.n; i++)
            if (j->m.e[i].kind == AVA1_ENTRY_FILE) ava1_bits_set(&j->done, i);
    recount(j);
    i = j->files_done;
    pthread_mutex_unlock(&j->mu);
    if (!i) return AVA1_STATUS_OK;
    if (ava1_bits_init(&lost, j->m.n) != 0) {
        snprintf(msg, cap, "out of memory");
        return AVA1_ERR_INTERNAL;
    }
    if (ava1_apply_missing(j, placed ? j->root : j->base, &lost) == 0 && (gone = ava1_bits_count(&lost)) != 0) {
        /* All of them, and the folder they were in: rather a drive that is not there than files somebody deleted.
         * Unless a folder can be made in their place nothing is struck from the journal. */
        char up[AVA1_PATH_CAP];
        struct stat st;
        if (gone == i && !placed && lstat(j->base, &st) != 0 && errno == ENOENT) {
            if ((status = take_dest(j, 0, msg, cap)) == AVA1_STATUS_OK) {
                if (j->flags & AVA1_JF_SINGLE_FILE) ava1_parent_of(j->root, up, sizeof up);
                else snprintf(up, sizeof up, "%s", j->base);
                if ((e = ava1_mkdirs(up, 1)) != 0) {
                    snprintf(msg, cap, "the destination is not there: %s", strerror(-e));
                    status = AVA1_ERR_IO;
                }
            }
            if (status != AVA1_STATUS_OK) {
                ava1_bits_free(&lost);
                return status;
            }
        }
        fprintf(stderr, "[ava1] job %02x%02x%02x%02x: %u finished files are no longer there and are asked for again\n",
                j->id[0], j->id[1], j->id[2], j->id[3], (unsigned)gone);
        if (placed && (status = part_names_ok(&j->m, msg, cap)) == AVA1_STATUS_OK) work_in_place(j);
        if (status == AVA1_STATUS_OK) {
            for (i = 0; i < j->m.n; i++)
                if (ava1_bits_get(&lost, i)) {
                    pthread_mutex_lock(&j->mu);
                    ava1_bits_clear(&j->done, i);
                    pthread_mutex_unlock(&j->mu);
                    if (j->lf[i]) drop_part(j, i); /* it starts afresh */
                }
            pthread_mutex_lock(&j->mu);
            j->replay_done = 0;
            recount(j);
            pthread_mutex_unlock(&j->mu);
            /* One step: without the files, without the Done, with the staging as it is now. Should it fail, the
             * old journal stands, nothing may be added to it, and the next resume finds the same files missing. */
            if (ava1_apply_compact(j) != 0) {
                snprintf(msg, cap, "writing the job's journal failed");
                status = AVA1_ERR_IO;
            }
        }
    }
    ava1_bits_free(&lost);
    return status;
}

/* Folders of an ended job that were deleted since are made again, as files are asked for again (resend_missing). Never through a link. */
static void folders_again(ava1_job_t *j) {
    const size_t top = strlen(j->root);
    char p[AVA1_PATH_CAP];
    struct stat st;
    uint32_t i;
    if (lstat(j->root, &st) != 0 && not_there(errno)) (void)ava1_mkdirs(j->root, 1);
    for (i = 0; i < j->m.n && !j->stopping; i++) {
        size_t k;
        int ok = 1;
        if (j->m.e[i].kind != AVA1_ENTRY_DIR || snprintf(p, sizeof p, "%s/%s", j->root, ava1_mstore_path(&j->m, i)) >= (int)sizeof p) continue;
        if (lstat(p, &st) == 0 || !not_there(errno)) continue;
        for (k = top + 1; ok && p[k]; k++) {
            if (p[k] != '/') continue;
            p[k] = 0;
            ok = lstat(p, &st) != 0 || S_ISDIR(st.st_mode);
            p[k] = '/';
        }
        if (ok) (void)ava1_mkdirs(p, 1);
    }
}

/* The map for a manifest that is in place: prepared once, then answered from the state. */
static void answer(ava1_job_t *j) {
    char msg[160] = "";
    uint16_t st;
    uint32_t i;
    int landed, rc;
    /* Small files an earlier run left in its log are put in their place first: what follows looks at them there. */
    if (!j->prepared && j->unswept_n && (rc = ava1_pack_drain(j)) != 0) {
        if (j->stopping) return;
        snprintf(msg, sizeof msg, "files of this job could not be recovered on the console; try again");
        emit_map(j, AVA1_ERR_BUSY, msg);
        ava1_apply_fail(j, AVA1_ERR_BUSY, msg, 0, 0);
        return;
    }
    if (!j->prepared && (st = resend_missing(j, msg, sizeof msg)) != AVA1_STATUS_OK) {
        emit_map(j, st, msg);
        ava1_apply_fail(j, st, msg, 0, 0);
        return;
    }
    if (j->replay_done) {
        /* The journal says the job ended: every byte was durable. All done, then the
         * journaled status — the idempotent answer to a sender that lost the first JobDone. */
        if (j->replay_status == AVA1_STATUS_OK && !(j->flags & AVA1_JF_SINGLE_FILE)) folders_again(j);
        pthread_mutex_lock(&j->mu);
        for (i = 0; i < j->m.n; i++)
            if (j->m.e[i].kind == AVA1_ENTRY_FILE) ava1_bits_set(&j->done, i);
        recount(j);
        j->prepared = 1;
        pthread_mutex_unlock(&j->mu);
        emit_map(j, AVA1_STATUS_OK, NULL);
        ava1_apply_fail(j, j->replay_status,
                        j->replay_status == AVA1_ERR_EXISTS && j->staged ? "the destination is not empty; the files are in .ava-part" : "", 0,
                        0); /* the journal already has its Done */
        return;
    }
    landed = j->prepared ? 0 : staged_tree_landed(j);
    if (landed < 0) {
        st = cannot_look(errno, msg, sizeof msg);
        emit_map(j, st, msg);
        ava1_apply_fail(j, st, msg, 0, 0);
        return;
    }
    if (landed) {
        /* Stopped between the staging rename and its journaled Done: the tree is in place. */
        emit_map(j, AVA1_STATUS_OK, NULL);
        ava1_apply_finish_landed(j);
        return;
    }
    if (!j->prepared && (st = prepare(j, msg, sizeof msg)) != AVA1_STATUS_OK) {
        if (st == AVA1_ERR_CANCELLED) return; /* it is stopping: nothing was decided */
        emit_map(j, st, msg);
        /* A destination that is somebody else's is final for this job; anything else may succeed on a retry. */
        ava1_apply_fail(j, st, msg, 0, st == AVA1_ERR_EXISTS && !j->dest_held && j->jnl.fd >= 0);
        return;
    }
    pthread_mutex_lock(&j->mu);
    recount(j);
    j->prepared = 1;
    pthread_mutex_unlock(&j->mu);
    emit_map(j, AVA1_STATUS_OK, NULL);
    /* Files every byte and root of which are durable commit now: no sync batch may come to
     * trigger it (nothing is left to send). */
    ava1_apply_commit_ready(j);
    /* JF_READBACK: what the other files hold durable from before (the journal's ranges of a job taken up
     * again) is read back while the rest of them arrives, not all of it after their last byte. */
    ava1_apply_readback_resumed(j);
}

/* Removes what is in <root>.ava-part. It is this job's alone: no other one that writes there is listed
 * (root_in_use), and one that could go on was not let in (taken_by_upload). An errno. */
static int clear_staged(ava1_job_t *j) {
    char part[AVA1_PATH_CAP];
    int rc;
    snprintf(part, sizeof part, "%s.ava-part", j->root);
    rc = ava1_rm_tree_counted(part, &j->work);
    return rc == -ENOENT ? 0 : -rc;
}

/* A new or changed manifest becomes the job's: written, then journaled. */
static uint16_t adopt(ava1_job_t *j, ava1_mstore_t *in, const uint8_t hash[32], char *msg, size_t cap) {
    ava1_bits_t changed;
    uint8_t *blob;
    size_t len;
    uint32_t i;
    uint16_t st;
    int fresh = !j->have_manifest, same;
    memset(&changed, 0, sizeof changed);
    pthread_mutex_lock(&j->mu);
    j->prepared = 0;
    pthread_mutex_unlock(&j->mu);
    if (fresh) {
        pthread_mutex_lock(&j->mu);
        j->m = *in;
        memset(in, 0, sizeof *in);
        pthread_mutex_unlock(&j->mu);
        if (alloc_state(j) != 0) {
            snprintf(msg, cap, "out of memory");
            return AVA1_ERR_INTERNAL;
        }
    } else if (remap(j, in, &changed) != 0) {
        ava1_bits_free(&changed);
        snprintf(msg, cap, "carrying the progress over failed");
        return AVA1_ERR_IO;
    }
    if (ava1_data_cfg()->crash_at == AVA1_CRASH_MID_REMAP && !fresh) {
        ava1_bits_free(&changed);
        ava1_apply_crash(j); /* tests: the renames are done, the manifest and journal are not */
        return AVA1_STATUS_OK;
    }
    same = !fresh && memcmp(j->manifest_hash, hash, 32) == 0;
    pthread_mutex_lock(&j->mu); /* a status reader looks at them */
    memcpy(j->manifest_hash, hash, 32);
    j->have_manifest = 1;
    j->replay_done = 0;
    pthread_mutex_unlock(&j->mu);
    /* A list with other roots alone has the hash of the one before (SPEC.md §11.3), so nothing tells a journal that still has the old
     * files as done from one that goes with it: the journal is written first here. */
    if (same && ava1_apply_compact(j) != 0) {
        ava1_bits_free(&changed);
        snprintf(msg, cap, "writing the job's journal failed");
        return AVA1_ERR_IO;
    }
    if (ava1_mstore_blob(&j->m, &blob, &len) != 0) {
        ava1_bits_free(&changed);
        snprintf(msg, cap, "out of memory");
        return AVA1_ERR_INTERNAL;
    }
    st = ava1_manifest_file_write(j->dir, blob, len) == 0 ? AVA1_STATUS_OK : AVA1_ERR_IO;
    free(blob);
    if (st != AVA1_STATUS_OK) {
        ava1_bits_free(&changed);
        snprintf(msg, cap, "writing the job's manifest failed");
        return st;
    }
    if (fresh) {
        ava1_jnl_open_t o;
        /* What is in the .ava-part already goes, or the final rename would deliver files the new manifest does
         * not have: what earlier runs of a job that starts over left, or, when there is no <root> yet, a job
         * nobody remembers (root_in_use: no other one writes there now). */
        struct stat rs;
        const int holds = j->staged && !(j->flags & AVA1_JF_SINGLE_FILE);
        int ours, e;
        /* Before the folder that holds its place is there: the log of a job whose folder was deleted would go on in it. */
        if ((st = take_names(j, msg, cap)) != AVA1_STATUS_OK) return st;
        e = ava1_own_tree(j) && (j->dest_held || lstat(j->root, &rs) != 0) ? clear_staged(j) : 0;
        if (e) {
            snprintf(msg, cap, "clearing the unfinished copy failed: %s", strerror(e));
            return AVA1_ERR_IO;
        }
        memset(&o, 0, sizeof o);
        memcpy(o.job_id, j->id, 16);
        memcpy(o.manifest_hash, hash, 32);
        o.kind = j->kind;
        o.flags = j->flags;
        /* The hold is journaled before the folder is made: the other way round, a power cut in between would leave an
         * empty folder that nobody knows, and every later copy to this place would be refused. */
        o.staged = (uint8_t)((j->staged ? 1 : 0) | (holds ? AVA1_STAGED_HELD : 0));
        o.root = (const uint8_t *)j->root;
        o.root_len = (uint16_t)strlen(j->root);
        if (!owner_is_recovery(j->owner)) { /* job.parked lists it to this key alone (SPEC.md §7.1.2) */
            pthread_mutex_lock(&j->mu); /* job.parked looks at it meanwhile (from_table) */
            memcpy(j->jnl_owner, j->owner, 32);
            j->has_jnl_owner = 1;
            pthread_mutex_unlock(&j->mu);
        }
        if (j->has_jnl_owner) {
            o.has_owner = 1;
            memcpy(o.owner, j->jnl_owner, 32);
        }
        if (ava1_jnl_create(&j->jnl, j->dir, &o) != 0) {
            snprintf(msg, cap, "creating the job's journal failed");
            return AVA1_ERR_IO;
        }
        ours = j->dest_held;
        if ((st = take_dest(j, 1, msg, cap)) != AVA1_STATUS_OK) {
            if (!ours && !j->dest_held) { /* the folder there is somebody else's: no journal may call it ours */
                char p[600];
                ava1_jnl_close(&j->jnl);
                snprintf(p, sizeof p, "%s/journal", j->dir);
                (void)unlink(p);
            }
            return st;
        }
        if (ava1_data_cfg()->crash_at == AVA1_CRASH_AFTER_TAKE) {
            ava1_apply_crash(j);
            return AVA1_STATUS_OK;
        }
    } else {
        /* Open (the new hash) + Snapshot of the carried state. Records with the new ids in a journal that still
         * names the old manifest would make a recovery give up the log, the only copy of files not yet swept. */
        if (!same && ava1_apply_compact(j) != 0) {
            ava1_bits_free(&changed);
            snprintf(msg, cap, "writing the job's journal failed");
            return AVA1_ERR_IO;
        }
        for (i = 0; i < changed.n; i++)
            if (ava1_bits_get(&changed, i)) {
                ava1_lfile_t *lf;
                pthread_mutex_lock(&j->mu);
                lf = ava1_lfile_get(j, i);
                pthread_mutex_unlock(&j->mu);
                if (lf) ava1_apply_reset(j, i, 0); /* before any of its ranges is asked for */
            }
        ava1_bits_free(&changed);
    }
    return AVA1_STATUS_OK;
}

static void recv_events_take(ava1_job_t *j);

/* `adopting` covers a ManifestEnd from the moment it is taken until its map is out: a FileRoot
 * that follows it names the new manifest's ids, and remap frees the old large-file states. */
static void recv_events(ava1_job_t *j) {
    recv_events_take(j);
    pthread_mutex_lock(&j->mu);
    j->adopting = 0;
    pthread_cond_broadcast(&j->cv);
    pthread_mutex_unlock(&j->mu);
}

static void recv_events_take(ava1_job_t *j) {
    int end, res;
    ava1_mstore_t in;
    uint32_t efiles;
    uint64_t ebytes;
    uint8_t ehash[32], hash[32];
    char msg[160] = "";
    uint16_t st;
    int refused = 0; /* it had ended ERR_EXISTS: its whole tree is still in the .ava-part */
    int renew;
    memset(&in, 0, sizeof in);
    pthread_mutex_lock(&j->mu);
    end = j->ev_end;
    res = j->ev_resume;
    j->ev_end = j->ev_resume = 0;
    if (end) { /* else these are the first pages of a session that has just come */
        j->adopting = 1;
        in = j->m_in;
        memset(&j->m_in, 0, sizeof j->m_in);
    }
    efiles = j->end_files;
    ebytes = j->end_bytes;
    memcpy(ehash, j->end_hash, 32);
    if (end || res) { /* from here on the job's answers are that session's */
        pthread_mutex_lock(&j->cmu);
        j->answer_gen = j->ev_gen ? j->ev_gen : j->att_gen;
        pthread_mutex_unlock(&j->cmu);
    }
    pthread_mutex_unlock(&j->mu);
    if (j->finished) { /* an ended job answers with how it ended */
        if (end && j->have_manifest && j->final_status == AVA1_STATUS_OK && memcmp(ehash, j->manifest_hash, 32) != 0) {
            /* The source changed since: this job's answer is about other files. It leaves the table shortly
             * after its end; the next JobOpen then takes the changes up from the journal. */
            ava1_mstore_free(&in);
            emit_map(j, AVA1_ERR_BUSY, "the previous run of this job is still closing; try again");
            return;
        }
        if (end && j->kind == AVA1_JOB_UPLOAD && j->have_manifest && j->final_status == AVA1_STATUS_OK) {
            /* So with a file deleted since: the next JobOpen, from the journal, asks for it. */
            uint32_t i;
            for (i = 0; i < j->m.n; i++)
                if (j->m.e[i].kind == AVA1_ENTRY_FILE && !ava1_apply_file_there(j, j->root, i)) {
                    ava1_mstore_free(&in);
                    emit_map(j, AVA1_ERR_BUSY, "files of this finished job were deleted since; try again");
                    return;
                }
        }
        ava1_mstore_free(&in);
        emit_map(j, j->final_status, j->message);
        ava1_apply_done_again(j);
        return;
    }
    if (!end) {
        if (!res) return;
        if (j->have_manifest && memcmp(ehash, j->manifest_hash, 32) == 0) answer(j);
        else emit_map(j, AVA1_ERR_UNKNOWN_JOB, "send the manifest again");
        return;
    }
    /* No entries is a valid manifest (an empty folder): it declares zero files. */
    ava1_mstore_hash(&in, hash);
    if (in.files != efiles || in.bytes != ebytes || memcmp(hash, ehash, 32) != 0) {
        ava1_mstore_free(&in);
        emit_map(j, AVA1_ERR_PROTOCOL, "the manifest does not match its end");
        return;
    }
    renew = !j->have_manifest || memcmp(hash, j->manifest_hash, 32) != 0 || source_changed(j, &in);
    /* A new file list for a staged job whose tree has reached its place (it had finished): the changes are
     * made there. Staged again, they would end as a second tree that cannot replace the first. */
    if (j->have_manifest && !j->prepared && renew &&
        (j->replay_done || (j->m.files > 0 && j->files_done >= j->m.files))) {
        int placed = tree_in_place(j);
        if (placed < 0) {
            st = cannot_look(errno, msg, sizeof msg);
            ava1_mstore_free(&in);
            emit_map(j, st, msg);
            ava1_apply_fail(j, st, msg, 0, 0);
            return;
        }
        if (placed && is_its_tree(j)) { /* (not another upload's folder: answer() says then that the place is taken) */
            refused = j->replay_done && j->replay_status == AVA1_ERR_EXISTS;
            work_in_place(j);
        }
    }
    /* Two entries for one file would be written one over the other, and a move then deletes the sources of both. And a
     * merge writes each file through `<path>.ava-part` beside it: an entry of that name would share
     * it with the file's part, and either one's bytes would land in the other. Refused before the
     * manifest is stored or journaled (and for one an earlier version stored: it is checked again). */
    if ((renew || !j->prepared) && (st = names_ok(j, &in, msg, sizeof msg)) != AVA1_STATUS_OK) {
        ava1_mstore_free(&in);
        emit_map(j, st, msg);
        ava1_apply_fail(j, st, msg, 0, 0);
        return;
    }
    if (!renew) {
        ava1_mstore_free(&in); /* the same manifest: the replayed state stands */
    } else {
        int stopped;
        /* frames of an earlier session name the old ids; and files not yet durable in place must settle first,
         * or the sweep queue would name other files once the ids move (SPEC.md §15.7) */
        /* The feeder keeps handing lane frames to the engine while this thread re-prepares; one
         * checked against the old manifest and queued after the quiesce would be applied with the
         * new one's ids and sizes (or read the old one after remap frees it). Hold it first. */
        if (ava1_data_test_reprep_delay_ms) ava1_platform_sleep_ms(ava1_data_test_reprep_delay_ms);
        ava1_data_feed_hold(j, 1);
        if (ava1_apply_quiesce(j) != 0) {
            ava1_data_feed_hold(j, 0);
            snprintf(msg, sizeof msg, "files are still being made durable on the console; try again");
            pthread_mutex_lock(&j->mu);
            stopped = j->stopping;
            st = j->final_status ? j->final_status : AVA1_ERR_IO; /* a worker failed meanwhile: its reason */
            if (j->final_status) snprintf(msg, sizeof msg, "%s", j->message);
            pthread_mutex_unlock(&j->mu);
            ava1_mstore_free(&in);
            if (stopped) return; /* a stop or a test crash point */
            emit_map(j, st, msg);
            ava1_apply_fail(j, st, msg, 0, 0);
            return;
        }
        st = adopt(j, &in, hash, msg, sizeof msg);
        ava1_data_feed_hold(j, 0); /* `prepared` stays 0 until the new map is out */
        ava1_mstore_free(&in);
        pthread_mutex_lock(&j->mu);
        stopped = j->stopping;
        pthread_mutex_unlock(&j->mu);
        if (stopped) return; /* a test crash point */
        if (st != AVA1_STATUS_OK) {
            emit_map(j, st, msg);
            ava1_apply_fail(j, st, msg, 0, 0);
            return;
        }
        /* The journal says "in place" from here on, so nothing else would ever remove that copy. */
        if (refused) (void)clear_staged(j);
    }
    answer(j);
}
