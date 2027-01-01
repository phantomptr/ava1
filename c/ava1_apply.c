#include "ava1_apply.h"
#include "ava1_events.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#include "ava1_b3.h"
#include "ava1_data.h"
#include "ava1_frame.h" /* AVA1_FLAG_IGNORABLE */
#include "ava1_internal.h"
#include "ava1_platform.h"
#include "ava1_send.h" /* ava1_send_timing_enabled: the shared timing opt-in */
#include "ava1_thread.h"

#define CREDIT_FLUSH (4u << 20)
#define BATCH_BYTES (64ull << 20)
#define BATCH_MS 250u
#define TICK_MS 25u
#define MAX_ITEMS 2000u
#define PATH_CAP AVA1_PATH_CAP

typedef struct {
    ava1_job_t *j;
    uint32_t idx;
} wctx_t;

void (*ava1_apply_hook)(ava1_job_t *j, int point, uint32_t id);
int (*ava1_apply_fault)(ava1_job_t *j, int point, uint32_t id);
int ava1_apply_hold_batches;
uint64_t ava1_apply_rb_pace_bytes;
uint32_t ava1_apply_rb_pace_stuck_ms;
uint64_t ava1_apply_rb_pace_holds_all;
uint64_t ava1_readback_min_bytes = AVA1_READBACK_MIN_BYTES;
uint64_t ava1_readback_lag_bytes = AVA1_READBACK_LAG_BYTES;
#define HOOK(j, point, id) \
    do { \
        if (ava1_apply_hook) ava1_apply_hook((j), (point), (id)); \
    } while (0)

static int is_stopping(ava1_job_t *j) {
    int s;
    pthread_mutex_lock(&j->mu);
    s = j->stopping;
    pthread_mutex_unlock(&j->mu);
    return s;
}

int ava1_apply_jnl_append(ava1_job_t *j, uint8_t kind, const uint8_t *body, size_t len) {
    int rc;
    pthread_mutex_lock(&j->jnl_mu);
    rc = ava1_jnl_append(&j->jnl, kind, body, len);
    pthread_mutex_unlock(&j->jnl_mu);
    return rc;
}

int ava1_sync_dir(const char *dir) {
    int fd = open(dir, O_RDONLY | O_DIRECTORY), rc = 0;
    if (fd < 0) return errno;
    rc = ava1_fsync_retry(fd, NULL, NULL, NULL);
    if (rc == EINVAL || rc == ENOTSUP || rc == EOPNOTSUPP) rc = 0; /* a filesystem that cannot sync a directory */
    close(fd);
    return rc;
}

/* A final rename that failed because something is already where it goes. */
static int in_the_way(int e) { return e == EEXIST || e == ENOTEMPTY || e == ENOTDIR || e == EISDIR; }

#define groups_of ava1_groups_of
#define sync_dir ava1_sync_dir
#define parent_of ava1_parent_of

/* A path that does not fit comes back empty (open() then fails) rather than truncated
 * (which would name some other file). The "final" path of a held file is its .ava-hold name. */
void ava1_apply_path(const ava1_job_t *j, uint32_t id, int part, char *out, size_t cap) {
    const char *rel = ava1_mstore_path(&j->m, id);
    int n;
    if (j->flags & AVA1_JF_SINGLE_FILE) n = snprintf(out, cap, "%s%s", j->root, part ? ".ava-part" : "");
    else if (rel)
        n = snprintf(out, cap, "%s/%s%s%s", j->base, rel, ava1_mstore_held(&j->m, rel) ? ".ava-hold" : "",
                     part && !j->staged ? ".ava-part" : "");
    else n = -1;
    if (cap && (n < 0 || (size_t)n >= cap)) out[0] = 0;
}

static int has_held(const ava1_job_t *j) {
    uint32_t i;
    if (j->flags & AVA1_JF_SINGLE_FILE) return 0;
    for (i = 0; i < j->m.n; i++)
        if (j->m.e[i].kind == AVA1_ENTRY_FILE && ava1_mstore_held(&j->m, ava1_mstore_path(&j->m, i))) return 1;
    return 0;
}

/* Renames each held file of the finished tree at `tree` into place (same folder, so never across
 * drives). A missing .ava-hold is one already released, or a file this job did not write. */
static int release_held(ava1_job_t *j, const char *tree) {
    char hold[PATH_CAP], fin[PATH_CAP], parent[PATH_CAP];
    uint32_t i;
    struct stat st;
    int e;
    if (j->flags & AVA1_JF_SINGLE_FILE) return 0;
    for (i = 0; i < j->m.n; i++) {
        const char *rel = ava1_mstore_path(&j->m, i);
        if (j->m.e[i].kind != AVA1_ENTRY_FILE || !ava1_mstore_held(&j->m, rel)) continue;
        if (snprintf(fin, sizeof fin, "%s/%s", tree, rel) >= (int)sizeof fin ||
            snprintf(hold, sizeof hold, "%s.ava-hold", fin) >= (int)sizeof hold)
            return ENAMETOOLONG;
        if (lstat(hold, &st) != 0) {
            if (errno != ENOENT && errno != ENOTDIR) return errno;
            if (ava1_bits_get(&j->done, i) && !j->staged && !ava1_apply_file_there(j, tree, i)) return ENOENT; /* somebody took it: the old one is there */
            continue; /* released before */
        }
        if (rename(hold, fin) != 0) return errno;
        parent_of(fin, parent, sizeof parent);
        if ((e = sync_dir(parent)) != 0) return e;
    }
    return 0;
}

static void ob_path(const ava1_job_t *j, uint32_t id, char *out, size_t cap) {
    snprintf(out, cap, "%s/%u.ob", j->dir, id);
}

void ava1_parent_of(const char *p, char *out, size_t cap) {
    const char *s = strrchr(p, '/');
    if (!s) snprintf(out, cap, ".");
    else if (s == p) snprintf(out, cap, "/");
    else snprintf(out, cap, "%.*s", (int)(s - p), p);
}

/* mkdir -p up to the last '/' (and of the whole path when `self`). */
static int mkdirs_to(const char *path, int self, int sync) {
    char p[PATH_CAP], parent[PATH_CAP];
    size_t i, n;
    if (!path[0] || (n = strlen(path)) >= sizeof p) return -ENAMETOOLONG;
    snprintf(p, sizeof p, "%s", path);
    for (i = 1; i <= n; i++) {
        int rc;
        if (i < n ? p[i] != '/' : !self) continue;
        p[i] = 0;
        if (mkdir(p, AVA1_CONSOLE_DIR_MODE) == 0) {
            if (sync) {
                parent_of(p, parent, sizeof parent);
                if ((rc = sync_dir(parent)) != 0) return -rc;
            }
        } else if (errno != EEXIST) {
            return -errno;
        }
        if (i < n) p[i] = '/';
    }
    return 0;
}

/* A file whose parents are not manifest entries (SPEC.md 15.1): each directory made here is synced
 * into its parent, as the batch syncs only the file's own directory. Nothing is synced when the
 * parents exist (prepare made the manifest's directories). */
int ava1_mkparents(const char *path) { return mkdirs_to(path, 0, 1); }
int ava1_mkdirs(const char *path, int sync) { return mkdirs_to(path, 1, sync); }

/* The folder the job writes into: its base, or for a single file the folder around it. */
static void into_folder(const ava1_job_t *j, char *out, size_t cap) {
    if (j->flags & AVA1_JF_SINGLE_FILE) parent_of(j->root, out, cap);
    else snprintf(out, cap, "%s", j->staged && j->landed ? j->root : j->base);
}

void ava1_apply_settled_in(ava1_job_t *j) {
    char dir[PATH_CAP];
    struct stat st;
    into_folder(j, dir, sizeof dir);
    if (stat(dir, &st) == 0) {
        j->into_dev = st.st_dev; /* first: a JobOpen that finds the job in memory looks at both */
        j->into_there = 1;
    } else {
        j->into_there = 0;
    }
}

/* The folder the job began in is there no more, or is another one: its drive was pulled out. That leaves an empty mount
 * point behind, and the rest of the job would fill the console's own drive below it. */
int ava1_apply_drive_gone(const ava1_job_t *j) {
    char dir[PATH_CAP];
    struct stat st;
    if (!j->into_there) return 0;
    into_folder(j, dir, sizeof dir);
    return stat(dir, &st) != 0 || st.st_dev != j->into_dev;
}

/* A file that was just opened to write it is on the job's drive, or on one mounted below. Else it goes again, and its
 * descriptor is closed: the job's folder was the mount point itself. 0, or -1 with errno set. */
static int on_its_drive(const ava1_job_t *j, int fd, const char *path) {
    struct stat st;
    if (!j->into_there || fstat(fd, &st) != 0 || st.st_dev == j->into_dev || !ava1_apply_drive_gone(j)) return 0;
    if (st.st_size == 0) (void)unlink(path);
    close(fd);
    errno = ENODEV;
    return -1;
}

/* A folder of the tree is missing where a file is to go: it is made again, in the folder the job began in. 0, or -1 with
 * errno set. */
static int parents_again(const ava1_job_t *j, const char *path) {
    int rc;
    if (ava1_apply_drive_gone(j)) {
        errno = ENODEV;
        return -1;
    }
    rc = ava1_mkparents(path);
    if (rc != 0) errno = -rc;
    return rc ? -1 : 0;
}

int ava1_times_kept(const char *dir, const uint8_t job_id[16]) {
    const uint64_t odd = 1700000001u;
    char p[PATH_CAP], name[48];
    struct stat got;
    int fd, steps = 1; /* when it cannot be asked */
    (void)ava1_small_name(name, sizeof name, job_id, UINT32_MAX);
    if (snprintf(p, sizeof p, "%s/%s", dir, name) >= (int)sizeof p) return steps;
    (void)unlink(p); /* one that a stop has left: the name is this job's own */
    if ((fd = open(p, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW, 0600)) < 0) return steps;
    ava1_platform_set_mtime(fd, p, odd);
    close(fd);
    if (lstat(p, &got) == 0 && (uint64_t)got.st_mtime != odd)
        steps = (uint64_t)got.st_mtime + 1 == odd || (uint64_t)got.st_mtime == odd + 1 ? 2 : 0;
    (void)unlink(p);
    return steps;
}

int ava1_has_time(ava1_job_t *j, const struct stat *st, uint64_t mtime) {
    static pthread_mutex_t mu = PTHREAD_MUTEX_INITIALIZER;
    const uint64_t is = (uint64_t)st->st_mtime;
    char p[PATH_CAP];
    if (is == mtime) return 1;
    if (is + 1 != mtime && is != mtime + 1) return 0;
    pthread_mutex_lock(&mu); /* the drive is asked once for a job: does it keep an odd second? */
    if (!j->time_steps) {
        into_folder(j, p, sizeof p);
        j->time_steps = ava1_times_kept(p, j->id) == 2 ? 2 : 1;
    }
    pthread_mutex_unlock(&mu);
    return j->time_steps == 2;
}

/* ---- the large-file index (see ava1_job.h: lfl) ----------------------------------- */

static int lfl_push(ava1_job_t *j, uint32_t id) {
    if (j->lfl_all) return 0; /* every scan walks the whole manifest anyway */
    if (j->lfl_n == j->lfl_cap) {
        uint32_t c = j->lfl_cap ? j->lfl_cap * 2 : 64;
        uint32_t *q = realloc(j->lfl, (size_t)c * sizeof *q);
        if (!q) return -1;
        j->lfl = q;
        j->lfl_cap = c;
    }
    j->lfl[j->lfl_n++] = id;
    return 0;
}

ava1_lfile_t *ava1_lfile_get(ava1_job_t *j, uint32_t id) {
    int fresh = 0;
    if (!j->lf[id]) {
        j->lf[id] = calloc(1, sizeof(ava1_lfile_t));
        if (!j->lf[id]) return NULL;
        j->lf[id]->fd = j->lf[id]->ob_fd = -1;
        if (j->rb_deferred) { /* the drive could not read back beside its writes: this file's commit does */
            j->lf[id]->rb_defer = 1;
            j->rb_deferred_files++;
        }
        fresh = 1;
    }
    if (!j->lf[id]->in_list) {
        if (lfl_push(j, id) != 0) {
            /* Out of memory: the index can no longer be trusted, so the scans take every
             * manifest entry from now on (slower, never wrong). */
            j->lfl_all = 1;
            (void)fresh;
        }
        j->lf[id]->in_list = 1;
    }
    return j->lf[id];
}

void ava1_lflist_rebuild(ava1_job_t *j) {
    uint32_t i;
    j->lfl_n = 0;
    j->lfl_all = 0;
    /* the open-descriptor list follows the files to their new ids */
    j->lfo_n = 0;
    j->lf_fds = 0;
    for (i = 0; j->lf && i < j->m.n; i++) {
        ava1_lfile_t *lf = j->lf[i];
        if (!lf || lf->fd < 0) continue;
        if (j->lfo_n == j->lfo_cap) {
            uint32_t c = j->lfo_cap ? j->lfo_cap * 2 : 16;
            uint32_t *q = realloc(j->lfo, (size_t)c * sizeof *q);
            if (!q) { /* cannot track it: close it, it reopens on demand */
                if (lf->fd >= 0) close(lf->fd);
                if (lf->ob_fd >= 0) close(lf->ob_fd);
                lf->fd = lf->ob_fd = -1;
                if (lf->held) ava1_lf_release(lf->held);
                lf->held = 0;
                continue;
            }
            j->lfo = q;
            j->lfo_cap = c;
        }
        j->lfo[j->lfo_n++] = i;
        j->lf_fds += lf->held;
    }
    for (i = 0; j->lf && i < j->m.n; i++) {
        if (!j->lf[i]) continue;
        j->lf[i]->in_list = 1;
        if (lfl_push(j, i) != 0) {
            j->lfl_all = 1;
            return;
        }
    }
}

void ava1_lflist_reset(ava1_job_t *j, int release) {
    j->lfl_n = 0;
    j->lfl_all = 0;
    if (release) {
        free(j->lfl);
        j->lfl = NULL;
        j->lfl_cap = 0;
    }
}

static int u32cmp(const void *a, const void *b);
static int stopping_cb(void *a);
static void run_commit(ava1_job_t *j, uint32_t id);
static void run_work(ava1_job_t *j, ava1_work_t *w);
static void rb_live_kick(ava1_job_t *j);

/* A lf with nothing left for a batch, a commit or a snapshot to do. */
static int lf_idle(const ava1_job_t *j, uint32_t id, const ava1_lfile_t *lf) {
    return (lf->committed || ava1_bits_get(&j->done, id)) && !lf->written.n && !(lf->has_root && !lf->root_journaled);
}

/* The ids to scan, ascending and unique, as a malloc'd array (caller holds j->mu). `*n` is
 * 0 with NULL when there is nothing to do, or UINT32_MAX with NULL when out of memory. */
static uint32_t *lfl_snapshot(ava1_job_t *j, uint32_t *n) {
    uint32_t *v, k, c = 0;
    *n = 0;
    if (j->lfl_all) {
        if (!j->m.n) return NULL;
        v = malloc((size_t)j->m.n * sizeof *v);
        if (!v) {
            *n = UINT32_MAX;
            return NULL;
        }
        for (k = 0; k < j->m.n; k++)
            if (j->lf[k]) v[c++] = k;
    } else {
        if (!j->lfl_n) return NULL;
        v = malloc((size_t)j->lfl_n * sizeof *v);
        if (!v) {
            *n = UINT32_MAX;
            return NULL;
        }
        memcpy(v, j->lfl, (size_t)j->lfl_n * sizeof *v);
        qsort(v, j->lfl_n, sizeof *v, u32cmp);
        for (k = 0; k < j->lfl_n; k++) {
            if (v[k] >= j->m.n || !j->lf[v[k]]) continue; /* stale: its lf was freed */
            if (c && v[c - 1] == v[k]) continue;
            v[c++] = v[k];
        }
    }
    if (!c) {
        free(v);
        return NULL;
    }
    *n = c;
    return v;
}

/* After a batch: the index keeps only the files that still have work (ids in `v`, sorted). */
static void lfl_prune(ava1_job_t *j, const uint32_t *v, uint32_t n) {
    uint32_t k;
    if (j->lfl_all) return;
    j->lfl_n = 0;
    for (k = 0; k < n; k++) {
        ava1_lfile_t *lf = j->lf[v[k]];
        if (lf_idle(j, v[k], lf)) lf->in_list = 0;
        else j->lfl[j->lfl_n++] = v[k]; /* never more than it held */
    }
}

static uint64_t mono_us(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (uint64_t)t.tv_sec * 1000000u + (uint64_t)t.tv_nsec / 1000u;
}

static int write_all(int fd, const uint8_t *p, size_t n) {
    while (n) {
        ssize_t k = write(fd, p, n);
        if (k < 0) {
            if (errno == EINTR) continue;
            return -errno;
        }
        p += k;
        n -= (size_t)k;
    }
    return 0;
}

size_t ava1_test_pwrite_max;
uint32_t ava1_test_chunk_delay_ms;

static int pwrite_all(int fd, const uint8_t *p, size_t n, uint64_t off) {
    while (n) {
        size_t cap = __atomic_load_n(&ava1_test_pwrite_max, __ATOMIC_RELAXED);
        ssize_t k = pwrite(fd, p, cap && n > cap ? cap : n, (off_t)off);
        if (k < 0) {
            if (errno == EINTR) continue;
            return -errno;
        }
        p += k;
        n -= (size_t)k;
        off += (uint64_t)k;
    }
    return 0;
}

/* ---- messages -------------------------------------------------------------------- */

static void emit_retry(ava1_job_t *j, uint32_t id, uint16_t reason) {
    ava1_file_retry_t r;
    uint8_t b[64];
    ava1_w_t w;
    memset(&r, 0, sizeof r);
    memcpy(r.job_id, j->id, 16);
    r.file_id = id;
    r.reason = reason;
    ava1_w_init(&w, b, sizeof b);
    if (ava1_file_retry_encode(&r, &w) == 0) ava1_job_emit(j, AVA1_TYPE_FILE_RETRY, 0, b, w.len);
}

/* Asks for bytes [off, off + len) of a large file alone (SPEC.md §13.6). */
static void emit_range_retry(ava1_job_t *j, uint32_t id, uint64_t off, uint64_t len) {
    ava1_file_retry_t r;
    uint8_t b[96];
    ava1_w_t w;
    memset(&r, 0, sizeof r);
    memcpy(r.job_id, j->id, 16);
    r.file_id = id;
    r.reason = AVA1_RETRY_VERIFY;
    r.has_offset = r.has_len = 1;
    r.offset = off;
    r.len = len;
    ava1_w_init(&w, b, sizeof b);
    if (ava1_file_retry_encode(&r, &w) == 0) ava1_job_emit(j, AVA1_TYPE_FILE_RETRY, 0, b, w.len);
}

/* The path comes last: it may be cut. */
void ava1_apply_log_file(ava1_job_t *j, uint32_t id, const char *what, const char *detail) {
    char line[AVA1_EVENTS_LINE_MAX];
    const char *path = ava1_mstore_path(&j->m, id);
    int n = snprintf(line, sizeof line, "%s job=%02x%02x%02x%02x file=%u size=%llu %s: ", what, j->id[0], j->id[1], j->id[2],
                     j->id[3], id, (unsigned long long)j->m.e[id].size, detail);
    if (n > 0 && (size_t)n < sizeof line)
        snprintf(line + n, sizeof line - (size_t)n, "%.*s", (int)(sizeof line - (size_t)n - 1), path[0] ? path : j->root);
    fprintf(stderr, "[ava1] %s\n", line);
    ava1_log_event(line);
}

static void emit_done(ava1_job_t *j) {
    ava1_job_done_t d;
    char text[sizeof j->message];
    uint8_t b[256];
    ava1_w_t w;
    memset(&d, 0, sizeof d);
    memcpy(d.job_id, j->id, 16);
    d.status = j->final_status;
    d.files = j->files_done;
    d.bytes = j->bytes_durable;
    pthread_mutex_lock(&j->mu);
    if (j->unswept_n || j->usw_n || j->sweeps_inflight) { /* the log is durable; files settle behind JobDone */
        d.has_settling = 1;
        d.settling = 1;
    }
    pthread_mutex_unlock(&j->mu);
    snprintf(text, sizeof text, "%s", j->message);
    ava1_text_clean(text);
    if (text[0]) {
        d.has_message = 1;
        d.message = (const uint8_t *)text;
        d.message_len = (uint16_t)strlen(text);
    }
    ava1_w_init(&w, b, sizeof b);
    if (ava1_job_done_encode(&d, &w) == 0) ava1_job_emit(j, AVA1_TYPE_JOB_DONE, 0, b, w.len);
    if (j->kind == AVA1_JOB_DOWNLOAD && d.status != AVA1_STATUS_OK) {
        /* A sender ends a job with JobCancel (SPEC.md 11.7): a receiver need not look at the JobDone before it,
         * which only adds the cause as text. */
        ava1_job_cancel_t c;
        memset(&c, 0, sizeof c);
        memcpy(c.job_id, j->id, 16);
        c.reason = d.status;
        ava1_w_init(&w, b, sizeof b);
        if (ava1_job_cancel_encode(&c, &w) == 0) ava1_job_emit(j, AVA1_TYPE_JOB_CANCEL, 0, b, w.len);
    }
}

/* Durable{files, ranges}, split so each message stays under a control frame. */
static void emit_durable(ava1_job_t *j, const ava1_file_run_t *runs, uint32_t nr, const ava1_file_range_t *rg,
                         uint32_t ng) {
    uint8_t *fb = malloc(48u * MAX_ITEMS), *rb = malloc(48u * MAX_ITEMS), *out = malloc(64u * 1024u);
    uint32_t i = 0, k = 0;
    if (!fb || !rb || !out) {
        ava1_data_untold(j);
        goto done;
    }
    while (i < nr || k < ng || (nr == 0 && ng == 0 && i == 0 && k == 0)) {
        ava1_w_t fw, rw, w;
        ava1_durable_t d;
        uint32_t items = 0;
        ava1_w_init(&fw, fb, 48u * MAX_ITEMS);
        ava1_w_init(&rw, rb, 48u * MAX_ITEMS);
        for (; i < nr && items < MAX_ITEMS; i++, items++) (void)ava1_file_run_append(&fw, &runs[i]);
        for (; k < ng && items < MAX_ITEMS; k++, items++) (void)ava1_file_range_append(&rw, &rg[k]);
        memset(&d, 0, sizeof d);
        memcpy(d.job_id, j->id, 16);
        d.files = fb;
        d.files_len = (uint32_t)fw.len;
        d.ranges = rb;
        d.ranges_len = (uint32_t)rw.len;
        ava1_w_init(&w, out, 64u * 1024u);
        if (ava1_durable_encode(&d, &w) == 0) ava1_job_emit(j, AVA1_TYPE_DURABLE, 0, out, w.len);
        if (nr == 0 && ng == 0) break;
    }
done:
    free(fb);
    free(rb);
    free(out);
}

static uint64_t rb_bytes_left(const ava1_job_t *j);

/* Caller holds j->mu. The length, 0 when it does not fit. */
static size_t status_body(ava1_job_t *j, uint8_t *out, size_t cap) {
    ava1_status_t st;
    char sm[96];
    ava1_w_t w;
    uint8_t bn;
    const ava1_data_cfg_t *cfg = ava1_data_cfg();
    memset(&st, 0, sizeof st);
    memcpy(st.job_id, j->id, 16);
    if (j->ticks && j->q_busy_ticks * 2 >= j->ticks)
        bn = (j->want_workers >= cfg->workers_max || j->tune.hold) ? AVA1_BN_DISK : AVA1_BN_WORKERS;
    else bn = AVA1_BN_NETWORK;
    j->ticks = j->q_busy_ticks = 0;
    st.files_done = j->files_done;
    st.files_total = j->m.files;
    st.bytes_received = j->bytes_received;
    st.bytes_durable = j->bytes_durable;
    st.bytes_total = j->m.bytes;
    st.bottleneck = bn;
    st.workers = j->want_workers;
    st.lanes = j->lanes;
    if (j->unswept_n) {
        st.has_unswept = 1;
        st.unswept = j->unswept_n;
    }
    if (j->readback) { /* how much the read-back has left: a sender shows it after the last byte (§13.5) */
        st.has_readback_left = 1;
        st.readback_left = rb_bytes_left(j);
    }
    if (j->sweep_err) { /* files cannot be made durable: the sender must hear it (SPEC.md §15.7) */
        st.has_code = 1;
        st.code = AVA1_ERR_IO;
        snprintf(sm, sizeof sm, "%s", j->sweep_msg);
        st.has_current = 1;
        st.current = (const uint8_t *)sm;
        st.current_len = (uint16_t)strlen(sm);
    }
    ava1_w_init(&w, out, cap);
    return ava1_status_encode(&st, &w) == 0 ? w.len : 0;
}

void ava1_apply_status(ava1_job_t *j) {
    uint8_t b[256];
    size_t n;
    pthread_mutex_lock(&j->mu);
    n = status_body(j, b, sizeof b);
    pthread_mutex_unlock(&j->mu);
    if (n) ava1_job_emit(j, AVA1_TYPE_STATUS, AVA1_FLAG_IGNORABLE, b, n);
}

size_t ava1_apply_status_try(ava1_job_t *j, uint8_t *out, size_t cap) {
    size_t n;
    if (pthread_mutex_trylock(&j->mu) != 0) return 0;
    n = status_body(j, out, cap);
    pthread_mutex_unlock(&j->mu);
    return n;
}

size_t ava1_apply_summary(const ava1_job_t *j, char *out, size_t cap) {
    double wall = (double)(mono_us() - j->start_us);
    int n;
    if (wall < 1.0) wall = 1.0;
#define SHARE(us) (100.0 * (double)(us) / wall)
    n = snprintf(out, cap,
                 "[ava1] job %02x%02x%02x%02x: finished in %.0f ms, %llu batches, share of time: scan %.1f%% data fsync "
                 "%.1f%% dirs %.1f%% journal %.1f%% (job thread); commit %.1f%% preallocate %.1f%% (summed over workers)",
                 j->id[0], j->id[1], j->id[2], j->id[3], wall / 1000.0, (unsigned long long)j->tot_batches,
                 SHARE(j->tot_scan_us), SHARE(j->tot_data_us), SHARE(j->tot_dirs_us), SHARE(j->tot_jnl_us),
                 SHARE(__atomic_load_n(&j->tot_commit_us, __ATOMIC_RELAXED)),
                 SHARE(__atomic_load_n(&j->pre_us, __ATOMIC_RELAXED)));
#undef SHARE
    if (n < 0) return 0;
    if ((size_t)n < cap && __atomic_load_n(&j->rb_files, __ATOMIC_RELAXED)) {
        /* rb_us is the commits' read-back time, what the job waits for: the rate is of what they read */
        uint64_t us = __atomic_load_n(&j->rb_us, __ATOMIC_RELAXED), by = __atomic_load_n(&j->rb_bytes, __ATOMIC_RELAXED),
                 live = __atomic_load_n(&j->rb_live_bytes, __ATOMIC_RELAXED), after = __atomic_load_n(&j->rb_after_bytes, __ATOMIC_RELAXED),
                 lreads = __atomic_load_n(&j->rb_live_reads, __ATOMIC_RELAXED);
        int m = snprintf(out + n, cap - (size_t)n,
                         "; read back %llu files, %llu MiB: %llu MiB while they arrived (%llu ranges handed over, %llu reads of "
                         "%.1f MiB on average, %llu "
                         "with chunks waiting), %llu MiB after their last byte in %llu ms (%.0f MiB/s; threads spent %llu ms "
                         "reading, %llu ms hashing; %llu of %llu reads with the cache dropped first, %llu with O_DIRECT), "
                         "%llu mismatches",
                         (unsigned long long)__atomic_load_n(&j->rb_files, __ATOMIC_RELAXED),
                         (unsigned long long)(by >> 20), (unsigned long long)(live >> 20),
                         (unsigned long long)__atomic_load_n(&j->rb_todo_ranges, __ATOMIC_RELAXED),
                         (unsigned long long)lreads, lreads ? (double)live / 1048576.0 / (double)lreads : 0.0,
                         (unsigned long long)__atomic_load_n(&j->rb_live_crowded, __ATOMIC_RELAXED), (unsigned long long)(after >> 20),
                         (unsigned long long)(us / 1000u), us ? (double)after / 1048576.0 / ((double)us / 1e6) : 0.0,
                         (unsigned long long)(__atomic_load_n(&j->rb_read_us, __ATOMIC_RELAXED) / 1000u),
                         (unsigned long long)(__atomic_load_n(&j->rb_hash_us, __ATOMIC_RELAXED) / 1000u),
                         (unsigned long long)__atomic_load_n(&j->rb_drops_ok, __ATOMIC_RELAXED),
                         (unsigned long long)__atomic_load_n(&j->rb_drops, __ATOMIC_RELAXED),
                         (unsigned long long)__atomic_load_n(&j->rb_direct_reads, __ATOMIC_RELAXED),
                         (unsigned long long)__atomic_load_n(&j->rb_mismatches, __ATOMIC_RELAXED));
        if (m > 0) n += m;
        if (m > 0 && (size_t)n < cap)
            m = snprintf(out + n, cap - (size_t)n, "; at most %llu MiB behind the writes, data held for it %llu times, %llu ms",
                         (unsigned long long)(__atomic_load_n(&j->rb_lag_max, __ATOMIC_RELAXED) >> 20),
                         (unsigned long long)__atomic_load_n(&j->rb_pace_holds, __ATOMIC_RELAXED),
                         (unsigned long long)__atomic_load_n(&j->rb_pace_ms, __ATOMIC_RELAXED));
        if (m > 0) n += m;
        if (m > 0 && (size_t)n < cap) {
            m = snprintf(out + n, cap - (size_t)n, "; %llu files left to their commit, %llu ms dropping pages, %llu ms opening",
                         (unsigned long long)j->rb_deferred_files,
                         (unsigned long long)(__atomic_load_n(&j->rb_drop_us, __ATOMIC_RELAXED) / 1000u),
                         (unsigned long long)(__atomic_load_n(&j->rb_open_us, __ATOMIC_RELAXED) / 1000u));
            if (m > 0) n += m;
        }
        if (m > 0 && (size_t)n < cap && __atomic_load_n(&j->rb_pace_letgo, __ATOMIC_RELAXED)) {
            m = snprintf(out + n, cap - (size_t)n, " (%llu let go with no read finishing)",
                         (unsigned long long)__atomic_load_n(&j->rb_pace_letgo, __ATOMIC_RELAXED));
            if (m > 0) n += m;
        }
    }
    if ((size_t)n < cap && (__atomic_load_n(&j->damaged_blocks, __ATOMIC_RELAXED) || __atomic_load_n(&j->files_restarted, __ATOMIC_RELAXED))) {
        int m = snprintf(out + n, cap - (size_t)n, "; %llu damaged blocks asked for again, %llu files started over",
                         (unsigned long long)__atomic_load_n(&j->damaged_blocks, __ATOMIC_RELAXED),
                         (unsigned long long)__atomic_load_n(&j->files_restarted, __ATOMIC_RELAXED));
        if (m > 0) n += m;
    }
    return (size_t)n < cap ? (size_t)n : (cap ? cap - 1 : 0);
}

/* Every end of a job goes through here, success included (finish() passes AVA1_STATUS_OK):
 * one place sets `finished`, journals Done and sends JobDone, exactly once. */
void ava1_apply_fail(ava1_job_t *j, uint16_t status, const char *what, int err, int journal_done) {
    int first;
    int done_written = 0;
    uint64_t credit = 0;
    pthread_mutex_lock(&j->mu);
    first = !j->finished;
    if (first) {
        /* before `finished`, which some read without the lock */
        j->final_status = status;
        if (status == AVA1_STATUS_OK) j->landed = 1;
        /* Its age in the table counts from its end. The reaper reads both without this lock: the stamp goes first. */
        if (j->kind == AVA1_JOB_COPY) j->parked_at_ms = ava1_mono_ms();
        j->finished = 1;
        snprintf(j->message, sizeof j->message, "%s%s%s", what, err ? ": " : "", err ? strerror(err) : "");
        /* An ended job takes no more frames (reserve now fails): its credit goes back to
         * the data budget at once, not when the job is finally freed. */
        credit = j->credit;
        j->credit = 0;
        pthread_cond_broadcast(&j->rb_cv); /* the live read-back threads end */
        pthread_cond_broadcast(&j->cv);    /* so does a worker's wait in pend_add: no batch will make room */
    }
    /* Commits already queued or running must finish (a queued one starts, sees `finished` and
     * returns) before Done is appended and JobDone sent: nothing may be journaled or acknowledged
     * after the job's end. Not while stopping: workers no longer run then. */
    while (first && j->commits_inflight && !j->stopping) pthread_cond_wait(&j->cv, &j->mu);
    pthread_mutex_unlock(&j->mu);
    if (!first) return;
    if (j->kind == AVA1_JOB_DOWNLOAD) ava1_send_over(j->id); /* the next one is a new run: it lists its folder itself */
    if (!j->replay_done) /* else it ended before, and was logged then */
        ava1_log_job_event(status == AVA1_STATUS_OK ? "done" : "fail", j, status);
    if (j->start_us) { /* the apply engine ran: where its time went (a download or a move has none) */
        char line[1024];
        (void)ava1_apply_summary(j, line, sizeof line);
        fprintf(stderr, "%s\n", line);
    }
    if (__atomic_load_n(&j->pre_files, __ATOMIC_RELAXED))
        fprintf(stderr, "[ava1] job %02x%02x%02x%02x: preallocate took %llu ms for %llu MiB, %u files opened again after it\n",
                j->id[0], j->id[1], j->id[2], j->id[3],
                (unsigned long long)(__atomic_load_n(&j->pre_us, __ATOMIC_RELAXED) / 1000u),
                (unsigned long long)(__atomic_load_n(&j->pre_bytes, __ATOMIC_RELAXED) >> 20),
                (unsigned)__atomic_load_n(&j->pre_reopens, __ATOMIC_RELAXED));
    if (credit) ava1_budget_give(credit);
    if (journal_done) {
        ava1_jnl_done_t d;
        uint8_t b[16];
        ava1_w_t w;
        d.status = status;
        ava1_w_init(&w, b, sizeof b);
        if (ava1_jnl_done_encode(&d, &w) == 0 && ava1_apply_jnl_append(j, AVA1_JNL_DONE, b, w.len) == 0)
            done_written = 1;
    }
    pthread_mutex_lock(&j->mu);
    /* A journaled Done(OK) that a restart replayed is itself the proof: the rename, the
     * directory sync and the Done append all succeeded before the crash. */
    j->durable_ok = status == AVA1_STATUS_OK && err == 0 && (done_written || j->replay_done);
    if (status == AVA1_STATUS_OK && journal_done && !done_written) {
        j->final_status = AVA1_ERR_IO;
        snprintf(j->message, sizeof j->message, "journal append failed");
    }
    pthread_mutex_unlock(&j->mu);
    emit_done(j);
    j->concluded_ms = ava1_mono_ms() | 1u; /* the table may now let it go (ava1_job.c) */
}

void ava1_apply_done_again(ava1_job_t *j) {
    if (j->finished) emit_done(j);
}

/* Workers never end the job themselves: they record the first failure here (a nonzero
 * final_status on an unfinished job) and the job thread ends it, so JobDone has one
 * emitter and can never overtake a Durable the job thread is still sending. */
static void worker_fail(ava1_job_t *j, uint16_t status, const char *what, int err) {
    pthread_mutex_lock(&j->mu);
    if (!j->finished && !j->final_status) {
        j->final_status = status;
        snprintf(j->message, sizeof j->message, "%s%s%s", what, err ? ": " : "", err ? strerror(err) : "");
        pthread_cond_broadcast(&j->cv);
    }
    pthread_mutex_unlock(&j->mu);
}

/* The same for a failure on one file: `<what> <rel path>: <errno text>`, the path relative to the
 * destination and cut from the front (its end tells files apart) so the cause still fits. */
static void worker_fail_file(ava1_job_t *j, uint16_t status, const char *what, int err, uint32_t file_id) {
    const char *rel = file_id < j->m.n ? ava1_mstore_path(&j->m, file_id) : NULL;
    char shown[72];
    size_t l;
    if (err == ENODEV) { /* parents_again */
        worker_fail(j, status, "the destination folder is gone; was its drive removed?", 0);
        return;
    }
    if (!rel || !rel[0]) {
        worker_fail(j, status, what, err);
        return;
    }
    l = strlen(rel);
    if (l >= sizeof shown) snprintf(shown, sizeof shown, "...%s", rel + l - (sizeof shown - 4));
    else snprintf(shown, sizeof shown, "%s", rel);
    pthread_mutex_lock(&j->mu);
    if (!j->finished && !j->final_status) {
        j->final_status = status;
        snprintf(j->message, sizeof j->message, "%s %s%s%s", what, shown, err ? ": " : "", err ? strerror(err) : "");
    }
    pthread_mutex_unlock(&j->mu);
}

/* The file never arrives as it was sent: the job ends (SPEC.md §13.6). A later try starts its counts anew. */
static void give_up(ava1_job_t *j, uint32_t id, const char *what) {
    pthread_mutex_lock(&j->mu);
    ava1_tally_drop(&j->bad_blocks, id, 0, UINT64_MAX);
    ava1_tally_drop(&j->bad_files, id, 0, UINT64_MAX);
    pthread_mutex_unlock(&j->mu);
    worker_fail_file(j, AVA1_ERR_VERIFY, what, 0, id);
    ava1_log_job_event("damaged-gave-up", j, AVA1_ERR_VERIFY);
}

/* ---- credit ------------------------------------------------------------------------ */

int ava1_apply_reserve(ava1_job_t *j, size_t n) {
    int ok;
    pthread_mutex_lock(&j->mu);
    ok = j->outstanding + n <= j->credit;
    if (ok) j->outstanding += n;
    pthread_mutex_unlock(&j->mu);
    return ok ? 0 : -1;
}

void ava1_apply_unreserve(ava1_job_t *j, size_t n) {
    pthread_mutex_lock(&j->mu);
    j->outstanding -= n;
    pthread_mutex_unlock(&j->mu);
}

static void give_back(ava1_job_t *j, size_t n) {
    int flush;
    pthread_mutex_lock(&j->mu);
    j->outstanding -= n;
    j->credit_back += n;
    flush = j->credit_back >= CREDIT_FLUSH;
    pthread_mutex_unlock(&j->mu);
    if (flush) ava1_data_give_credit(j, CREDIT_FLUSH); /* less than that: the job thread, at its next tick */
}

/* ---- the queue --------------------------------------------------------------------- */

static int enqueue(ava1_job_t *j, ava1_work_t *w, int front) {
    pthread_mutex_lock(&j->mu);
    if (front) {
        w->next = j->q_head;
        j->q_head = w;
        if (!j->q_tail) j->q_tail = w;
    } else {
        w->next = NULL;
        if (j->q_tail) j->q_tail->next = w;
        else j->q_head = w;
        j->q_tail = w;
    }
    j->q_len++;
    pthread_cond_broadcast(&j->cv);
    pthread_mutex_unlock(&j->mu);
    return 0;
}

static void release_owned(uint8_t *owned, size_t cap) {
    if (cap) (void)ava1_frame_free(owned, cap);
    else free(owned);
}

int ava1_apply_chunk(ava1_job_t *j, uint8_t *owned, size_t owned_len, uint32_t file_id, uint64_t off,
                     const uint8_t *data, size_t len) {
    return ava1_apply_chunk_pooled(j, owned, owned_len, 0, file_id, off, data, len);
}

int ava1_apply_bundle(ava1_job_t *j, uint8_t *owned, size_t owned_len, const ava1_bundle_t *b) {
    return ava1_apply_bundle_pooled(j, owned, owned_len, 0, b);
}

int ava1_apply_chunk_pooled(ava1_job_t *j, uint8_t *owned, size_t owned_len, size_t owned_cap, uint32_t file_id,
                            uint64_t off, const uint8_t *data, size_t len) {
    return ava1_apply_chunk_checked(j, owned, owned_len, owned_cap, file_id, off, data, len, NULL, 0);
}

int ava1_apply_chunk_checked(ava1_job_t *j, uint8_t *owned, size_t owned_len, size_t owned_cap, uint32_t file_id,
                             uint64_t off, const uint8_t *data, size_t len, const uint8_t *cvs, size_t cvs_len) {
    ava1_work_t *w;
    uint64_t size;
    /* Inside the file (written so a hostile offset cannot wrap), group-aligned, and a whole
     * number of groups unless it ends the file: write_chunk hashes whole groups out of `data`. */
    if (file_id >= j->m.n || j->m.e[file_id].kind != AVA1_ENTRY_FILE || off % AVA1_GROUP_LEN != 0 ||
        off > (size = j->m.e[file_id].size) || len > size - off ||
        (len % AVA1_GROUP_LEN != 0 && off + len != size) ||
        (cvs && cvs_len != (len + AVA1_GROUP_LEN - 1) / AVA1_GROUP_LEN * 32u)) {
        release_owned(owned, owned_cap);
        give_back(j, owned_len);
        return AVA1_E_PROTO;
    }
    w = calloc(1, sizeof *w);
    if (!w) {
        release_owned(owned, owned_cap);
        give_back(j, owned_len);
        return AVA1_E_IO;
    }
    w->kind = AVA1_W_CHUNK;
    w->owned = owned;
    w->owned_cap = owned_cap;
    w->owned_len = owned_len;
    w->file_id = file_id;
    w->offset = off;
    w->data = data;
    w->len = len;
    w->cvs = cvs;
    return enqueue(j, w, 0);
}

int ava1_apply_bundle_pooled(ava1_job_t *j, uint8_t *owned, size_t owned_len, size_t owned_cap,
                            const ava1_bundle_t *b) {
    ava1_work_t *w;
    ava1_r_t it;
    ava1_bundle_record_t r;
    uint32_t n = 0;
    int k;
    /* The whole bundle up front: every record well formed and naming a file, and as many
     * as it claims. A bad one is refused here, never half-applied by a worker. */
    ava1_r_init(&it, b->records, b->records_len);
    while ((k = ava1_bundle_record_next(&it, &r)) == 1) {
        if (r.file_id >= j->m.n || j->m.e[r.file_id].kind != AVA1_ENTRY_FILE) {
            k = -1;
            break;
        }
        n++;
    }
    if (k != 0 || n != b->records_count) {
        release_owned(owned, owned_cap);
        give_back(j, owned_len);
        return AVA1_E_PROTO;
    }
    w = calloc(1, sizeof *w);
    if (!w) {
        release_owned(owned, owned_cap);
        give_back(j, owned_len);
        return AVA1_E_IO;
    }
    w->kind = AVA1_W_BUNDLE;
    w->owned = owned;
    w->owned_cap = owned_cap;
    w->owned_len = owned_len;
    w->data = b->records;
    w->len = b->records_len;
    return enqueue(j, w, 0);
}

/* The attach the job is under now, or was last. *away: its sender is not there. */
static uint64_t session_gen(ava1_job_t *j, int *away) {
    uint64_t gen;
    pthread_mutex_lock(&j->cmu);
    gen = j->att_gen;
    if (away) *away = !j->attached;
    pthread_mutex_unlock(&j->cmu);
    return gen;
}

int ava1_apply_root(ava1_job_t *j, uint32_t file_id, const uint8_t root[32]) {
    int rc = 0;
    uint64_t gen = session_gen(j, NULL);
    pthread_mutex_lock(&j->mu);
    /* A FileRoot that follows a ManifestEnd names the new manifest's ids, and while the job thread
     * adopts it the old large-file states are moved and freed without j->mu (remap): wait until
     * the new manifest is the job's. Frames are taken in order, so one sent before that ManifestEnd
     * was applied before it was handed over (ev_end). */
    while ((j->ev_end || j->adopting || j->feed_hold) && !j->stopping) pthread_cond_wait(&j->cv, &j->mu);
    if (j->stopping) {
        pthread_mutex_unlock(&j->mu);
        return 0; /* the job ends: the root goes with it */
    }
    if (file_id >= j->m.n || j->m.e[file_id].kind != AVA1_ENTRY_FILE) {
        rc = AVA1_E_PROTO;
    } else if (!ava1_bits_get(&j->done, file_id)) { /* done: sent once more after a range that was read again */
        if (!ava1_lfile_get(j, file_id)) rc = AVA1_E_IO;
        else if (!j->lf[file_id]->has_root || memcmp(j->lf[file_id]->root, root, 32) != 0) {
            memcpy(j->lf[file_id]->root, root, 32);
            j->lf[file_id]->has_root = 1;
            j->lf[file_id]->root_journaled = 0;
            j->roots_new++;
        }
        if (rc == 0) j->lf[file_id]->root_gen = gen;
    }
    pthread_mutex_unlock(&j->mu);
    return rc;
}

/* Caller holds j->mu, a worker that has to wait. The job thread's batch has its stripes at the head of the queue, and if
 * every worker waited nobody would run them: this one does. 1 when it ran one (j->mu was released meanwhile). */
static int run_call_locked(ava1_job_t *j) {
    ava1_work_t *w = j->q_head;
    if (!w || w->kind != AVA1_W_CALL) return 0;
    j->q_head = w->next;
    if (!j->q_head) j->q_tail = NULL;
    j->q_len--;
    pthread_mutex_unlock(&j->mu);
    w->fn(j, w->arg, w->i);
    pthread_mutex_lock(&j->mu);
    if (--j->calls_left == 0) pthread_cond_broadcast(&j->cv);
    free(w);
    return 1;
}

int ava1_apply_parallel(ava1_job_t *j, void (*fn)(ava1_job_t *, void *, uint32_t), void *arg, uint32_t n) {
    uint32_t i;
    int dropped = 0;
    pthread_mutex_lock(&j->mu);
    j->calls_left += n;
    pthread_mutex_unlock(&j->mu);
    for (i = 0; i < n; i++) {
        ava1_work_t *w = calloc(1, sizeof *w);
        if (!w) { /* run it here rather than lose it */
            fn(j, arg, i);
            pthread_mutex_lock(&j->mu);
            j->calls_left--;
            pthread_mutex_unlock(&j->mu);
            continue;
        }
        w->kind = AVA1_W_CALL;
        w->fn = fn;
        w->arg = arg;
        w->i = i;
        enqueue(j, w, 1);
    }
    pthread_mutex_lock(&j->mu);
    while (j->calls_left) {
        if (j->stopping) {
            /* Workers no longer take work: drop our items they never started, then wait
             * only for the ones running (they still read `arg`, which the caller frees). */
            ava1_work_t **pp = &j->q_head, *prev = NULL;
            while (*pp) {
                ava1_work_t *w = *pp;
                if (w->kind == AVA1_W_CALL && w->fn == fn && w->arg == arg) {
                    *pp = w->next;
                    if (j->q_tail == w) j->q_tail = prev;
                    j->q_len--;
                    j->calls_left--;
                    dropped = 1;
                    free(w);
                } else {
                    prev = w;
                    pp = &w->next;
                }
            }
            if (!j->calls_left) break;
        }
        pthread_cond_wait(&j->cv, &j->mu);
    }
    pthread_mutex_unlock(&j->mu);
    return dropped ? -1 : 0;
}

/* ---- applying ---------------------------------------------------------------------- */

uint64_t ava1_test_prealloc_reopen_min;

/* Part files smaller than this keep the descriptor that preallocated them (the slowdown builds up over
 * many GB; the sync, close and open cost a little time per file). */
#define PREALLOC_REOPEN_MIN (1ull << 30)
/* Each part file of at least this size gets a line in the log (its drive, how it was preallocated),
 * at most PREALLOC_LOG_MAX per job. */
#define PREALLOC_LOG_MIN (1ull << 30)
#define PREALLOC_LOG_MAX 16u
/* How long the closed part file is left alone before it is opened again (see prealloc_reopen). */
#ifndef AVA1_PREALLOC_REOPEN_WAIT_MS
#define AVA1_PREALLOC_REOPEN_WAIT_MS 2000u
#endif
uint32_t ava1_prealloc_reopen_wait_ms = AVA1_PREALLOC_REOPEN_WAIT_MS;

/* Issue #1049 (ps5upload): on the PS5's exFAT, a file written through the descriptor that grew it
 * (the preallocation) slows down more and more: a 96 GB copy to a USB drive fell from about 300 to
 * 23 MB/s, while the same file opened again after its preallocation kept full speed to the end.
 * Batch fsyncs alone (every 64 MiB here) do not stop it. So, before any data is written: fsync, close,
 * wait, open the same path again (no O_CREAT, no O_TRUNC) and check it is the same file at the same
 * size. Nothing has been written yet, so nothing can be lost or resumed at a wrong offset.
 *
 * Issue #1178 (ps5upload): on some consoles that reopen failed with EIO on every large file and the
 * job died, leaving the preallocated part file behind at full size. The reopen is only a speed fix,
 * so it never fails a job on its own any more (see prealloc_reopen). */

/* Opens of the closed part file before falling back, and the most wait between two of them. */
#define PREALLOC_REOPEN_TRIES 3
#define PREALLOC_REOPEN_RETRY_MS 500u

/* The reopen's runtime switch (ava1_apply.h). */
int ava1_prealloc_reopen_on = 1;

static int prealloc_reopen_switched_on(void) {
    const char *v;
    if (!__atomic_load_n(&ava1_prealloc_reopen_on, __ATOMIC_RELAXED)) return 0;
    v = getenv("AVA1_PREALLOC_REOPEN");
    return !(v && (strcmp(v, "0") == 0 || strcmp(v, "off") == 0 || strcmp(v, "no") == 0));
}

#if defined(__APPLE__)
#define ST_CTIME(s) ((s)->st_ctimespec)
#define ST_MTIME(s) ((s)->st_mtimespec)
#else
#define ST_CTIME(s) ((s)->st_ctim)
#define ST_MTIME(s) ((s)->st_mtim)
#endif

static int same_time(struct timespec x, struct timespec y) { return x.tv_sec == y.tv_sec && x.tv_nsec == y.tv_nsec; }

/* The fallback when the closed part file cannot be opened again: make it anew and keep the
 * descriptor that preallocated it, as before 1.0.14 (slower on the PS5's exFAT, but it works).
 * Nothing has been written to the old one. 0 with *fdp open, or an errno with *fdp -1. */
static int prealloc_remake(ava1_job_t *j, uint32_t id, const char *path, uint64_t size, int *fdp) {
    const char *how = "";
    int fd, err;
    *fdp = -1;
    HOOK(j, AVA1_HOOK_PREALLOC_REMAKE, id);
    if (ava1_apply_fault && (err = ava1_apply_fault(j, AVA1_HOOK_PREALLOC_REMAKE, id)) != 0) return err; /* tests */
    if (unlink(path) != 0 && errno != ENOENT) return errno;
    fd = open(path, O_RDWR | O_CREAT | O_EXCL | O_NOFOLLOW, 0600);
    if (fd < 0) return errno;
    if ((err = ava1_platform_preallocate(fd, size, &how)) != 0) {
        close(fd);
        return err;
    }
    *fdp = fd;
    return 0;
}

/* *fdp (the descriptor that preallocated the part file) is replaced. `why` gets what happened, for
 * the file's log line. 0, or an errno with *fdp closed (-1): the caller then removes the part file.
 * *reopened: 1 opened again (the times may differ, see below), 2 made again by prealloc_remake.
 * -2: refused, another file (or a changed one) holds the name now; it is not ours to remove.
 * Job mutex not held. */
static int prealloc_reopen(ava1_job_t *j, uint32_t id, const char *path, uint64_t size, int *fdp, int *reopened,
                           char *why, size_t cap) {
    struct stat a, b;
    int fd = *fdp, err = 0, tries = 0;
    uint32_t ms = __atomic_load_n(&ava1_prealloc_reopen_wait_ms, __ATOMIC_RELAXED);
    *reopened = 0;
    if ((err = ava1_fsync_retry(fd, stopping_cb, j, NULL)) != 0) {
        snprintf(why, cap, "; syncing it before the reopen failed: %s", strerror(err));
        goto fail_open;
    }
    if (fstat(fd, &a) != 0) { /* after the sync: what the drive holds when it is closed */
        err = errno;
        snprintf(why, cap, "; fstat before the reopen failed: %s", strerror(err));
        goto fail_open;
    }
    *fdp = -1;
    if (close(fd) != 0 && errno != EINTR) {
        err = errno; /* the descriptor is gone either way */
        snprintf(why, cap, "; closing it for the reopen failed: %s", strerror(err));
        return err;
    }
    if (ms) ava1_platform_sleep_ms(ms); /* the wait that worked on the reporter's console */
    fd = -1;
    while (tries < PREALLOC_REOPEN_TRIES) {
        if (tries++ && ms) ava1_platform_sleep_ms(ms < PREALLOC_REOPEN_RETRY_MS ? ms : PREALLOC_REOPEN_RETRY_MS);
        HOOK(j, AVA1_HOOK_PREALLOC_REOPEN, id);
        err = ava1_apply_fault ? ava1_apply_fault(j, AVA1_HOOK_PREALLOC_REOPEN, id) : 0; /* tests: open() fails */
        if (!err && (fd = open(path, O_RDWR | O_NOFOLLOW)) < 0) err = errno;
        if (!err && fstat(fd, &b) != 0) {
            err = errno;
            close(fd);
            fd = -1;
        }
        if (!err) break;
    }
    if (err) {
        int n = snprintf(why, cap, "; opening it again failed %d times (errno %d, %s)", tries, err, strerror(err));
        if ((err = prealloc_remake(j, id, path, size, fdp)) != 0) {
            if (n >= 0 && (size_t)n < cap)
                snprintf(why + n, cap - (size_t)n, ", and making it again failed: %s", strerror(err));
            return err;
        }
        if (n >= 0 && (size_t)n < cap) snprintf(why + n, cap - (size_t)n, ", so it was made again and kept open");
        *reopened = 2;
        return 0;
    }
    /* Another file under its name (replaced between the close and the open): never write into it. */
    if (a.st_dev != b.st_dev || a.st_ino != b.st_ino) {
        snprintf(why, cap, "; another file took its name (inode %llu, was %llu): refused",
                 (unsigned long long)b.st_ino, (unsigned long long)a.st_ino);
        *reopened = -2; /* not ours any more: the caller must not remove it */
        err = EIO;
        goto fail_open;
    }
    if (a.st_size != b.st_size) {
        snprintf(why, cap, "; its size changed while closed (%lld, was %lld): refused", (long long)b.st_size,
                 (long long)a.st_size);
        *reopened = -2; /* changed by someone else while closed: leave it alone */
        err = EIO;
        goto fail_open;
    }
    /* Same device, inode and size. The times were a guard against a file deleted and made again under the
     * same inode number; exFAT keeps coarse times and a driver may report others after a close, so a
     * difference alone is logged and accepted (nothing has been written yet). */
    if (!same_time(ST_CTIME(&a), ST_CTIME(&b)) || !same_time(ST_MTIME(&a), ST_MTIME(&b)))
        snprintf(why, cap, "; opened again (try %d) with other times (%s%s%s), same device, inode and size: accepted",
                 tries, same_time(ST_CTIME(&a), ST_CTIME(&b)) ? "" : "ctime",
                 !same_time(ST_CTIME(&a), ST_CTIME(&b)) && !same_time(ST_MTIME(&a), ST_MTIME(&b)) ? " and " : "",
                 same_time(ST_MTIME(&a), ST_MTIME(&b)) ? "" : "mtime");
    else if (tries > 1)
        snprintf(why, cap, "; opened again on try %d", tries);
    *fdp = fd;
    *reopened = 1;
    __atomic_add_fetch(&j->pre_reopens, 1, __ATOMIC_RELAXED);
    return 0;
fail_open:
    if (fd >= 0) close(fd);
    *fdp = -1;
    return err;
}

/* Opens a large file's part file and outboard, preallocating a new part file (this
 * used to run under j->mu, so a minutes-long preallocation on a slow drive stalled
 * every other worker and the feeder). It touches no job lock; the caller publishes the
 * descriptors under j->mu. create == 0 (the commit's reopen): a missing part file or outboard
 * is ENOENT, never a new empty file — an empty part would hash to nothing and be renamed over
 * the real file. 0, or an errno with both descriptors closed. */
static int lfile_open_fds(ava1_job_t *j, uint32_t id, int create, uint64_t held_to, int *fdp, int *obp) {
    const ava1_ment_t *e = &j->m.e[id];
    char path[PATH_CAP];
    struct stat st;
    int fd, ob = -1, err;
    *fdp = *obp = -1;
    ava1_apply_path(j, id, 1, path, sizeof path);
    if (!path[0]) return ENAMETOOLONG;
    fd = open(path, O_RDWR | (create ? O_CREAT : 0) | O_NOFOLLOW, 0600);
    if (fd < 0 && create && errno == ENOENT && parents_again(j, path) == 0) fd = open(path, O_RDWR | O_CREAT | O_NOFOLLOW, 0600);
    if (fd < 0) return errno;
    if (create && on_its_drive(j, fd, path) != 0) return errno;
    if (held_to && (fstat(fd, &st) != 0 || (uint64_t)st.st_size < held_to)) { /* emptied or cut since */
        close(fd);
        return ENOENT;
    }
    if (fstat(fd, &st) == 0 && st.st_size == 0 && e->size > 0) {
        /* the old protocol preallocated for the same reason (runtime.c, "a sparse file on PS5 UFS collapses
         * from 60 to 2-3 MiB/s under dirty-buffer throttling"): keep it, and keep ENOSPC first. */
        uint64_t t0, dt, reopen_ms = 0;
        const char *how = "fault";
        char fs[32] = "", why[192] = "";
        int rc, reopened = 0;
        HOOK(j, AVA1_HOOK_PREALLOC, id);
        t0 = mono_us();
        rc = ava1_apply_fault ? ava1_apply_fault(j, AVA1_HOOK_PREALLOC, id) : 0; /* tests: an injected errno */
        if (!rc) rc = ava1_platform_preallocate(fd, e->size, &how);
        dt = mono_us() - t0;
        __atomic_add_fetch(&j->pre_us, dt, __ATOMIC_RELAXED);
        __atomic_add_fetch(&j->pre_bytes, e->size, __ATOMIC_RELAXED);
        __atomic_add_fetch(&j->pre_files, 1, __ATOMIC_RELAXED);
        /* more than a second per GiB: say so once per job, so it can be recorded per drive */
        if (dt * (1ull << 30) > 1000000ull * e->size && !__atomic_exchange_n(&j->pre_slow_logged, 1, __ATOMIC_RELAXED))
            fprintf(stderr, "[ava1] job %02x%02x%02x%02x: preallocation on this drive is slow (%llu ms for %llu MiB)\n",
                    j->id[0], j->id[1], j->id[2], j->id[3], (unsigned long long)(dt / 1000u),
                    (unsigned long long)(e->size >> 20));
        if (e->size >= PREALLOC_LOG_MIN) ava1_platform_fs_type(fd, fs, sizeof fs); /* before the reopen closes fd */
        if (rc == 0) {
            uint64_t min = __atomic_load_n(&ava1_test_prealloc_reopen_min, __ATOMIC_RELAXED);
            if ((min ? e->size >= min : e->size >= PREALLOC_REOPEN_MIN && ava1_platform_reopen_after_prealloc(fd)) &&
                prealloc_reopen_switched_on()) {
                uint64_t t1 = mono_us();
                if (!fs[0]) ava1_platform_fs_type(fd, fs, sizeof fs);
                err = prealloc_reopen(j, id, path, e->size, &fd, &reopened, why, sizeof why);
                reopen_ms = (mono_us() - t1) / 1000u;
                if (err && reopened != -2) reopened = -1;
            }
        }
        /* Issue #1049: what a large file's drive did, so a slow copy's report says it. A few lines per job. */
        if (e->size >= PREALLOC_LOG_MIN && __atomic_add_fetch(&j->pre_logged, 1, __ATOMIC_RELAXED) <= PREALLOC_LOG_MAX) {
            char after[64] = "";
            if (reopened == 1)
                snprintf(after, sizeof after, "; synced, closed and opened again in %llu ms", (unsigned long long)reopen_ms);
            else if (reopened == 2 || reopened < 0)
                snprintf(after, sizeof after, "; the reopen took %llu ms", (unsigned long long)reopen_ms);
            fprintf(stderr, "[ava1] job %02x%02x%02x%02x: file %u, %llu MiB, on %s: preallocated by %s in %llu ms (%s)%s%s\n",
                    j->id[0], j->id[1], j->id[2], j->id[3], (unsigned)id, (unsigned long long)(e->size >> 20),
                    fs[0] ? fs : "an unknown filesystem", how, (unsigned long long)(dt / 1000u), rc ? strerror(rc) : "ok",
                    after, why);
        } else if (why[0]) { /* past the cap: a retry, a fallback or a failure still gets a line */
            fprintf(stderr, "[ava1] job %02x%02x%02x%02x: file %u on %s%s\n", j->id[0], j->id[1], j->id[2], j->id[3],
                    (unsigned)id, fs[0] ? fs : "an unknown filesystem", why);
        }
        if (rc == ENOSPC || reopened < 0) {
            if (fd >= 0) close(fd);
            /* Issue #1178 (ps5upload): nothing was written to it, and left at full size it would fail the
             * next try's space check. Best effort. */
            if (reopened == -1 || rc == ENOSPC) (void)unlink(path); /* only our own part file; never one that took its name */
            return rc == ENOSPC ? ENOSPC : err;
        }
    }
    if (groups_of(e->size) >= 2) {
        ob_path(j, id, path, sizeof path);
        ob = open(path, O_RDWR | (create ? O_CREAT : 0), 0600);
        if (ob < 0) { /* never leave a data fd open without its outboard: CVs would go unwritten */
            err = errno;
            close(fd);
            return err;
        }
        /* Best effort: a short outboard is grown again when its groups are written. */
        if (fstat(ob, &st) == 0 && (uint64_t)st.st_size < groups_of(e->size) * 32u &&
            ftruncate(ob, (off_t)(groups_of(e->size) * 32u)) != 0) {
        }
    }
    *fdp = fd;
    *obp = ob;
    return 0;
}

void ava1_lf_close_fds(ava1_job_t *j, uint32_t id, ava1_lfile_t *lf) {
    uint32_t k;
    if (lf->fd >= 0) close(lf->fd);
    if (lf->ob_fd >= 0) close(lf->ob_fd);
    lf->fd = lf->ob_fd = -1;
    if (lf->held) {
        ava1_lf_release(lf->held);
        if (j->lf_fds >= lf->held) j->lf_fds -= lf->held;
        else j->lf_fds = 0;
        lf->held = 0;
    }
    for (k = 0; k < j->lfo_n; k++)
        if (j->lfo[k] == id) {
            j->lfo[k] = j->lfo[--j->lfo_n];
            break;
        }
}

/* Closes one large file that has nothing a batch, a commit or a writer needs its descriptors for:
 * no bytes written and not yet synced, no write in flight, no commit, no batch fsyncing the
 * descriptors it took (it uses them without j->mu). Reopened by lfile_open when a chunk or the
 * commit comes. Caller holds j->mu. 1 = one closed. */
static int lf_evict_one(ava1_job_t *j) {
    uint32_t k;
    if (j->syncing) return 0;
    for (k = 0; k < j->lfo_n; k++) {
        uint32_t id = j->lfo[k];
        ava1_lfile_t *lf = j->lf[id];
        if (!lf || lf->fd < 0 || lf->opening || lf->committing || lf->committed || lf->writers || lf->written.n || lf->batching.n) continue;
        /* Has its root AND every byte durable: its commit is about to run and needs them open. A root
         * alone does not mean that: it comes on the control connection and can arrive before the file's
         * last chunks are applied. Those chunks sit in the queue behind the workers waiting here, so such
         * a file can neither commit nor (before this check) be closed, and once a job's whole share was
         * files like it every worker waited for a slot forever (a 35k-file game froze on the console). */
        if (lf->has_root && (j->m.e[id].size == 0 || ava1_rset_covers(&lf->durable, 0, j->m.e[id].size))) continue;
        ava1_lf_close_fds(j, id, lf);
        return 1;
    }
    return 0;
}

/* Takes `need` descriptor slots for a large file about to open: this job's share and the global one.
 * Closes idle files of this job to make room; with none to close, waits (running queued sync stripes,
 * as the small-file gate does: the batch that makes files idle needs workers) and asks the job thread
 * for an early batch. Caller holds j->mu. 0, or EINTR when the job is stopping. */
static int lf_slots(ava1_job_t *j, uint32_t need, int force) {
    int waited = 0;
    if (force) { /* a commit's reopen (a resumed job): it is what gives slots back, so it never waits for one */
        ava1_lf_force_reserve(need);
        j->lf_fds += need;
        return 0;
    }
    for (;;) {
        ava1_work_t *w, **pp, *prev = NULL;
        if (j->stopping || j->finished) { /* ended: no batch will give a slot back */
            if (waited) j->lf_wait--;
            return EINTR;
        }
        if (j->lf_fds + need <= ava1_lf_job_share()) {
            if (ava1_lf_try_reserve(need)) break;
        }
        if (lf_evict_one(j)) continue;
        if (!waited) {
            waited = 1;
            j->lf_wait++;
        }
        /* Run queued sync stripes and commits ourselves, wherever they sit in the queue: they are what
         * frees slots, and if every worker waited here behind chunk items nobody would run them. */
        for (pp = &j->q_head; (w = *pp) != NULL; prev = w, pp = &w->next)
            if (w->kind == AVA1_W_CALL || w->kind == AVA1_W_COMMIT) break;
        if (w) {
            *pp = w->next;
            if (j->q_tail == w) j->q_tail = prev;
            j->q_len--;
            j->busy++;
            pthread_mutex_unlock(&j->mu);
            if (w->kind == AVA1_W_CALL) {
                w->fn(j, w->arg, w->i);
                pthread_mutex_lock(&j->mu);
                if (--j->calls_left == 0) pthread_cond_broadcast(&j->cv);
            } else {
                run_work(j, w);
                pthread_mutex_lock(&j->mu);
            }
            j->busy--;
            free(w);
        } else {
            pthread_mutex_unlock(&j->mu);
            ava1_platform_sleep_ms(2);
            pthread_mutex_lock(&j->mu);
        }
    }
    if (waited) j->lf_wait--;
    j->lf_fds += need;
    return 0;
}

/* The large file's state with open descriptors. Caller holds j->mu, which is released while
 * the files are opened and preallocated (another worker wanting the same file waits on
 * `opening`) and held again on return. NULL + *err on failure. */
static ava1_lfile_t *lfile_open(ava1_job_t *j, uint32_t id, int *err, int create) {
    ava1_lfile_t *lf = ava1_lfile_get(j, id);
    int fd, ob, rc;
    uint32_t need;
    uint64_t held_to; /* the end of what it holds durable; 0: nothing */
    *err = 0;
    if (!lf) {
        *err = ENOMEM;
        return NULL;
    }
    while (lf->opening && !j->stopping) /* minutes, when a slow drive preallocates a big file */
        if (!create || !run_call_locked(j)) pthread_cond_wait(&j->cv, &j->mu);
    if (lf->fd >= 0) return lf;
    if (lf->opening) { /* stopping while another thread still opens it */
        *err = EINTR;
        return NULL;
    }
    lf->opening = 1;
    need = ava1_groups_of(j->m.e[id].size) >= 2 ? 2u : 1u;
    rc = lf_slots(j, need, !create); /* may release j->mu while it waits; this lf stays `opening` */
    if (rc) {
        lf->opening = 0;
        pthread_cond_broadcast(&j->cv);
        *err = rc;
        return NULL;
    }
    held_to = lf->durable.n ? lf->durable.v[2 * lf->durable.n - 1] : 0;
    pthread_mutex_unlock(&j->mu);
    /* What it holds durable is in the part file that was there: gone, it is not made anew under those ranges. */
    rc = lfile_open_fds(j, id, create && !held_to, held_to, &fd, &ob);
    pthread_mutex_lock(&j->mu);
    lf->opening = 0;
    pthread_cond_broadcast(&j->cv);
    if (rc == 0 && j->lfo_n == j->lfo_cap) {
        uint32_t c = j->lfo_cap ? j->lfo_cap * 2 : 16;
        uint32_t *q = realloc(j->lfo, (size_t)c * sizeof *q);
        if (q) {
            j->lfo = q;
            j->lfo_cap = c;
        } else {
            close(fd);
            if (ob >= 0) close(ob);
            rc = ENOMEM;
        }
    }
    if (rc) {
        ava1_lf_release(need); /* the slots lf_slots took */
        j->lf_fds -= need;
        *err = rc;
        return NULL;
    }
    lf->fd = fd;
    lf->ob_fd = ob;
    lf->held = (uint8_t)need;
    j->lfo[j->lfo_n++] = id;
    return lf;
}

/* fsync after a chunk's pwrite: 0, or -errno. A retried fsync may have succeeded on pages the
 * kernel dropped, so then the chunk is read back and compared with what was received (the batch
 * path does the same with reread_ranges). */
static int chunk_sync(ava1_job_t *j, int fd, const uint8_t *d, size_t len, uint64_t off) {
    int retried = 0, e = ava1_fsync_retry(fd, stopping_cb, j, &retried);
    uint8_t *buf;
    size_t got = 0;
    int rc = 0;
    if (e) return -e;
    if (!retried) return 0;
    if (!(buf = malloc(len ? len : 1))) return -ENOMEM;
    while (got < len) {
        ssize_t k = pread(fd, buf + got, len - got, (off_t)(off + got));
        if (k < 0 && errno == EINTR) continue;
        if (k <= 0) {
            rc = k < 0 ? -errno : -EIO;
            break;
        }
        got += (size_t)k;
    }
    if (!rc && memcmp(buf, d, len) != 0) rc = -EIO;
    free(buf);
    return rc;
}

/* `cvs`: what each group of `d` hashes to, computed here from these bytes; NULL: not yet. */
static int write_groups(ava1_job_t *j, uint32_t id, uint64_t off, const uint8_t *d, size_t len, const uint8_t *cvs) {
    ava1_lfile_t *lf;
    int err, fd, ob, gone = 0;
    uint64_t size = j->m.e[id].size, g;
    pthread_mutex_lock(&j->mu);
    if (ava1_bits_get(&j->done, id) || (j->lf[id] && (j->lf[id]->committed || j->lf[id]->committing))) {
        pthread_mutex_unlock(&j->mu);
        return 0; /* a late duplicate */
    }
    while (!(lf = lfile_open(j, id, &err, 1)) && err == ENOENT && (lf = j->lf[id]) != NULL) {
        if (lf->committing) { /* another worker is starting it over: all of it is asked for again */
            pthread_mutex_unlock(&j->mu);
            return 0;
        }
        if (ava1_apply_drive_gone(j)) { /* nothing is gone but the drive: the journal stays as it is */
            err = ENODEV;
            lf = NULL;
            break;
        }
        if (lf->durable.n) { /* somebody deleted its part file: what it held is gone, so it starts over */
            lf->committing = 1;
            pthread_mutex_unlock(&j->mu);
            ava1_apply_log_file(j, id, "part-file-gone", "it starts over");
            ava1_apply_reset(j, id, AVA1_RETRY_IO);
            return 0;
        }
        if (++gone > 2) { /* not that: the folder cannot be made, for one */
            lf = NULL;
            break;
        }
    }
    if (lf && (lf->committed || lf->committing || ava1_bits_get(&j->done, id))) { /* committed while we opened it */
        pthread_mutex_unlock(&j->mu);
        return 0;
    }
    /* Our own descriptors: the job thread may close lf's at commit while we write, and a
     * reused descriptor number would then take these bytes into some other file. */
    fd = lf ? dup(lf->fd) : -1;
    ob = lf && lf->ob_fd >= 0 ? dup(lf->ob_fd) : -1;
    if (lf && (fd < 0 || (lf->ob_fd >= 0 && ob < 0))) err = errno;
    else if (lf) lf->writers++; /* until the range is recorded: lf_evict_one keeps its descriptors open */
    pthread_mutex_unlock(&j->mu);
    if (!lf || err) {
        if (fd >= 0) close(fd);
        if (ob >= 0) close(ob);
        return -err;
    }
    {
        uint32_t ms = __atomic_load_n(&ava1_test_chunk_delay_ms, __ATOMIC_RELAXED);
        if (ms) ava1_platform_sleep_ms(ms); /* tests: a drive slow enough to keep every worker busy */
    }
    err = pwrite_all(fd, d, len, off);
    if (err == 0 && ob >= 0 && cvs) {
        err = pwrite_all(ob, cvs, (len + AVA1_GROUP_LEN - 1) / AVA1_GROUP_LEN * 32u, off / AVA1_GROUP_LEN * 32u);
    } else if (err == 0 && ob >= 0) {
        for (g = off / AVA1_GROUP_LEN; g * AVA1_GROUP_LEN < off + len; g++) {
            uint64_t gs = g * AVA1_GROUP_LEN, glen = size - gs < AVA1_GROUP_LEN ? size - gs : AVA1_GROUP_LEN;
            uint8_t cv[32];
            ava1_b3_group_cv(d + (gs - off), (size_t)glen, g, cv);
            if ((err = pwrite_all(ob, cv, 32, g * 32u)) != 0) break;
        }
    }
    /* A drive too slow for batch fsyncs (see slow_drive_check): flush this chunk now, so the
     * device streams and each flush is short. The batch fsync that follows finds little to do. */
    if (err == 0 && __atomic_load_n(&j->perchunk, __ATOMIC_RELAXED)) err = chunk_sync(j, fd, d, len, off);
    close(fd);
    if (ob >= 0) close(ob);
    pthread_mutex_lock(&j->mu);
    lf->writers--;
    /* Over durable bytes (a duplicate): they are not durable again until their batch, so what was read back
     * of them no longer counts, and a read-back of the file in flight is void (see "read-back"). A write
     * that failed may have changed some of them too: what was read back of them counts for nothing either
     * (the job fails, and a later run of it in this process must not take them as read, rb_keep_save). */
    if (!lf->committed && ava1_rset_overlaps(&lf->durable, off, off + len)) {
        if (ava1_rset_remove(&lf->rb_todo, off, off + len) < 0) ava1_rset_clear(&lf->rb_todo);
        if (ava1_rset_remove(&lf->rb_done, off, off + len) < 0) ava1_rset_clear(&lf->rb_done);
        if (!err && lf->rb_found && lf->rb_found_g * AVA1_GROUP_LEN >= off && lf->rb_found_g * AVA1_GROUP_LEN < off + len)
            lf->rb_found = 0; /* the wrong group was written again: it is read back again */
        lf->rb_gen++;
    }
    if (err) {
        pthread_mutex_unlock(&j->mu);
        return err;
    }
    if (!lf->committed && ava1_rset_add(&lf->written, off, off + len) != 0) { /* committed: a late duplicate */
        pthread_mutex_unlock(&j->mu);
        return -ENOMEM; /* unrecorded, nobody would ever ask for it again */
    }
    if (j->bad_blocks.n) ava1_tally_drop(&j->bad_blocks, id, off / AVA1_GROUP_LEN, (off + len + AVA1_GROUP_LEN - 1) / AVA1_GROUP_LEN);
    j->unsynced_bytes += len;
    j->bytes_received += len;
    j->applied_since_tune++;
    pthread_mutex_unlock(&j->mu);
    return 0;
}

/* Bytes [off, off + len) arrived other than their sender read them: they are not written, and the sender is asked
 * for them alone (SPEC.md §13.6). Of no use any more (a late duplicate of what is here), they just go. */
static int groups_damaged(ava1_job_t *j, uint32_t id, uint64_t off, size_t len) {
    uint64_t size = j->m.e[id].size, g, g1 = (off + len + AVA1_GROUP_LEN - 1) / AVA1_GROUP_LEN, all;
    uint32_t tries = 0;
    ava1_lfile_t *lf;
    int wanted = 0;
    char detail[128];
    pthread_mutex_lock(&j->mu);
    lf = j->lf[id];
    if (j->stopping || j->finished || j->final_status || ava1_bits_get(&j->done, id) || (lf && (lf->committed || lf->committing))) {
        pthread_mutex_unlock(&j->mu);
        return 0;
    }
    for (g = off / AVA1_GROUP_LEN; !wanted && g < g1; g++) {
        uint64_t a = g * AVA1_GROUP_LEN, b = size - a < AVA1_GROUP_LEN ? size : a + AVA1_GROUP_LEN;
        wanted = !lf || !(ava1_rset_covers(&lf->durable, a, b) || ava1_rset_covers(&lf->written, a, b) ||
                          ava1_rset_covers(&lf->batching, a, b));
    }
    if (!wanted) {
        pthread_mutex_unlock(&j->mu);
        return 0;
    }
    if (!(lf = ava1_lfile_get(j, id))) {
        pthread_mutex_unlock(&j->mu);
        return -ENOMEM;
    }
    lf->asked = 1;
    for (g = off / AVA1_GROUP_LEN; g < g1; g++) {
        uint32_t n = ava1_tally_add(&j->bad_blocks, id, g);
        if (n > tries) tries = n;
    }
    pthread_mutex_unlock(&j->mu);
    all = __atomic_add_fetch(&j->damaged_blocks, g1 - off / AVA1_GROUP_LEN, __ATOMIC_RELAXED);
    if (tries >= AVA1_BLOCK_TRIES || ava1_damage_logged(all)) {
        snprintf(detail, sizeof detail, "bytes=%llu..%llu try=%u of %u, %llu blocks in this job", (unsigned long long)off,
                 (unsigned long long)(off + len), tries, AVA1_BLOCK_TRIES, (unsigned long long)all);
        ava1_apply_log_file(j, id, "damaged-block", detail);
    }
    if (tries >= AVA1_BLOCK_TRIES) give_up(j, id, "a block was damaged on the way (memory or network):");
    else emit_range_retry(j, id, off, len);
    return 0;
}

/* A chunk of a large file: written, the groups that are not what their sender read (`sent`: what it hashed each
 * to; NULL: it did not say) left out. They are compared before anything is written, so a damaged duplicate never
 * lands over good bytes. */
static int write_chunk(ava1_job_t *j, uint32_t id, uint64_t off, const uint8_t *d, size_t len, const uint8_t *sent) {
    size_t n = (len + AVA1_GROUP_LEN - 1) / AVA1_GROUP_LEN, k, from;
    uint8_t few[16][32], (*here)[32] = few;
    int rc = 0;
    if (!sent) return write_groups(j, id, off, d, len, NULL);
    if (n > 16 && !(here = malloc(n * 32u))) return -ENOMEM;
    for (k = 0; k < n; k++) {
        size_t at = k * AVA1_GROUP_LEN, l = len - at < AVA1_GROUP_LEN ? len - at : AVA1_GROUP_LEN;
        if (groups_of(j->m.e[id].size) >= 2) ava1_b3_group_cv(d + at, l, off / AVA1_GROUP_LEN + k, here[k]);
        else ava1_b3_hash(d + at, l, here[k]);
    }
    for (from = 0; from < n && rc == 0; from = k) {
        int good = memcmp(here[from], sent + from * 32u, 32) == 0;
        size_t at = from * AVA1_GROUP_LEN, l;
        for (k = from + 1; k < n && (memcmp(here[k], sent + k * 32u, 32) == 0) == good; k++) {}
        l = (k * AVA1_GROUP_LEN < len ? k * AVA1_GROUP_LEN : len) - at;
        rc = good ? write_groups(j, id, off + at, d + at, l, here[from]) : groups_damaged(j, id, off + at, l);
    }
    if (here != few) free(here);
    return rc;
}

/* ---- durable-by-log: the pack log (SPEC.md §15.7) ----------------------------------- */

static void put32le(uint8_t *p, uint32_t v) {
    p[0] = (uint8_t)v;
    p[1] = (uint8_t)(v >> 8);
    p[2] = (uint8_t)(v >> 16);
    p[3] = (uint8_t)(v >> 24);
}

static uint32_t get32le(const uint8_t *p) {
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) | ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
}

#define PACK_MAGIC "AVA1PCK1"
#define PACK_HDR 8u
#define PACK_REC_MAX (1u << 26) /* a record longer than this is not one of ours */
#define SWEEP_BATCH 64u

static void pack_path(const ava1_job_t *j, uint32_t seg, char *out, size_t cap) {
    snprintf(out, cap, "%s/pack.%u", j->dir, seg);
}

/* One pack record for a small file: u32le len ‖ kind 1 ‖ BundleRecord ‖ u32le crc32c(kind ‖ body),
 * len = 1 + body length. Malloc'd; *n is its whole length. */
static uint8_t *pack_frame(const ava1_bundle_record_t *r, size_t *n) {
    size_t cap = (size_t)r->data_len + 256u;
    uint8_t *buf = malloc(cap + 16u);
    ava1_w_t w;
    uint32_t len;
    if (!buf) return NULL;
    ava1_w_init(&w, buf + 5, cap);
    if (ava1_bundle_record_encode(r, &w) != 0) {
        free(buf);
        return NULL;
    }
    len = (uint32_t)(1 + w.len);
    put32le(buf, len);
    buf[4] = 1;
    put32le(buf + 4 + len, ava1_crc32c(buf + 4, len));
    *n = (size_t)len + 8u;
    return buf;
}

/* The job's unswept bytes and the cross-job counter move together, except while the job is excluded from the
 * cap (a sticky sweep error, or a recovery pass's throwaway): then only the job's own count moves, so a stuck
 * job's bytes never keep other jobs waiting. Caller holds j->mu. */
static void ub_delta_locked(ava1_job_t *j, int64_t d) {
    if (d >= 0) {
        j->unswept_bytes += (uint64_t)d;
    } else {
        uint64_t sub = (uint64_t)(-d);
        if (sub > j->unswept_bytes) sub = j->unswept_bytes;
        j->unswept_bytes -= sub;
        d = -(int64_t)sub;
    }
    if (!j->ub_excluded) ava1_unswept_add(d);
}

static void ub_exclude_locked(ava1_job_t *j, int on) {
    if (on == j->ub_excluded) return;
    ava1_unswept_add(on ? -(int64_t)j->unswept_bytes : (int64_t)j->unswept_bytes);
    j->ub_excluded = on;
}

/* Drops one file's claim on its segment (caller holds j->mu); a closed segment nobody claims is
 * deleted (I3: its files are swept and the sweep is journaled, or they never were journaled). */
static void pack_unref_locked(ava1_job_t *j, uint32_t seg, uint32_t len) {
    ava1_pseg_t *p;
    if (seg >= j->npsegs) return;
    p = &j->psegs[seg];
    if (p->nusw) p->nusw--;
    ub_delta_locked(j, -(int64_t)len);
    if (p->closed && !p->nusw && !p->removed) {
        char path[PATH_CAP];
        if (p->fd >= 0) close(p->fd);
        p->fd = -1;
        p->removed = 1;
        pack_path(j, seg, path, sizeof path);
        (void)unlink(path);
    }
}

/* Makes room for segment numbers below `n` (all closed and removed until a caller fills one).
 * Caller holds j->mu. 0, or -1 when out of memory. */
static int psegs_reserve_locked(ava1_job_t *j, uint32_t n) {
    if (n > (1u << 20)) return -1; /* a million segments of 64 MiB: not a log, a corrupt number */
    if (n > j->psegs_cap) {
        uint32_t c = j->psegs_cap ? j->psegs_cap : 8;
        ava1_pseg_t *q;
        while (c < n) c *= 2; /* n <= 2^20: this ends, and c stays far below 2^31 */
        if (!(q = realloc(j->psegs, (size_t)c * sizeof *q))) return -1;
        j->psegs = q;
        j->psegs_cap = c;
    }
    while (j->npsegs < n) {
        ava1_pseg_t *p = &j->psegs[j->npsegs++];
        memset(p, 0, sizeof *p);
        p->fd = -1;
        p->closed = p->removed = 1;
    }
    return 0;
}

/* Starts segment `n` (the next number): the file with its magic, its directory entry synced so the
 * journal can name it. Caller holds pack_mu. 0 or -errno. */
static int pack_roll(ava1_job_t *j) {
    char path[PATH_CAP];
    uint32_t n;
    int fd, rc;
    pthread_mutex_lock(&j->mu);
    n = j->npsegs;
    if (n && !j->psegs[n - 1].removed) j->psegs[n - 1].closed = 1;
    if (psegs_reserve_locked(j, n + 1) != 0) {
        pthread_mutex_unlock(&j->mu);
        return -ENOMEM;
    }
    if (n && j->psegs[n - 1].closed && !j->psegs[n - 1].nusw && !j->psegs[n - 1].removed) {
        if (j->psegs[n - 1].fd >= 0) close(j->psegs[n - 1].fd); /* an empty one: nothing to keep */
        pack_path(j, n - 1, path, sizeof path);
        (void)unlink(path);
        j->psegs[n - 1].fd = -1;
        j->psegs[n - 1].removed = 1;
    }
    pthread_mutex_unlock(&j->mu);
    pack_path(j, n, path, sizeof path);
    fd = open(path, O_RDWR | O_CREAT | O_TRUNC | O_NOFOLLOW, 0600);
    if (fd < 0) return -errno;
    if ((rc = pwrite_all(fd, (const uint8_t *)PACK_MAGIC, PACK_HDR, 0)) != 0 || (rc = -sync_dir(j->dir)) != 0) {
        close(fd);
        (void)unlink(path);
        return rc;
    }
    pthread_mutex_lock(&j->mu);
    j->psegs[n].fd = fd;
    j->psegs[n].tail = PACK_HDR;
    j->psegs[n].nusw = 0;
    j->psegs[n].dirty = 1; /* the magic is not yet synced */
    j->psegs[n].closed = j->psegs[n].removed = 0;
    pthread_mutex_unlock(&j->mu);
    return 0;
}

/* Appends one small file's record to the log (one pwrite at the tail). The tail offset is taken
 * and written under pack_mu, so every record below a written one is itself written and a batch's
 * byte range is a run of whole records. The file counts against its segment and the unswept cap
 * from here until it is swept (or dropped with pack_unref_locked). 0, or -errno. */
static int pack_append(ava1_job_t *j, const ava1_bundle_record_t *r, ava1_ploc_t *loc) {
    const ava1_data_cfg_t *cfg = ava1_data_cfg();
    size_t n;
    uint8_t *rec = pack_frame(r, &n);
    uint32_t seg;
    uint64_t off;
    int fd, rc = 0, roll;
    if (!rec) return -ENOMEM;
    pthread_mutex_lock(&j->pack_mu);
    pthread_mutex_lock(&j->mu);
    roll = !j->npsegs || j->psegs[j->npsegs - 1].closed ||
           (j->psegs[j->npsegs - 1].tail > PACK_HDR && j->psegs[j->npsegs - 1].tail + n > cfg->pack_segment);
    pthread_mutex_unlock(&j->mu);
    if (roll && (rc = pack_roll(j)) != 0) goto out;
    pthread_mutex_lock(&j->mu);
    seg = j->npsegs - 1;
    fd = j->psegs[seg].fd;
    off = j->psegs[seg].tail;
    j->psegs[seg].tail += n;
    j->psegs[seg].nusw++;
    ub_delta_locked(j, (int64_t)n);
    pthread_mutex_unlock(&j->mu);
    if ((rc = pwrite_all(fd, rec, n, off)) != 0) {
        pthread_mutex_lock(&j->mu);
        pack_unref_locked(j, seg, (uint32_t)n);
        pthread_mutex_unlock(&j->mu);
        goto out;
    }
    pthread_mutex_lock(&j->mu);
    j->psegs[seg].dirty = 1;
    pthread_mutex_unlock(&j->mu);
    loc->seg = seg;
    loc->off = off;
    loc->len = (uint32_t)n;
out:
    pthread_mutex_unlock(&j->pack_mu);
    free(rec);
    return rc;
}

static int sweep_step(ava1_job_t *j, int force);

static int sweep_due(ava1_job_t *j) { /* not inside the backoff of a sweep that failed */
    int due;
    pthread_mutex_lock(&j->mu);
    due = ava1_mono_ms() >= j->sweep_retry_ms;
    pthread_mutex_unlock(&j->mu);
    return due;
}

/* The open-file budget (ava1_data.h): a slot is taken before a small file is opened and given
 * back once its fd is closed. While the share is used up, a worker runs queued sync stripes
 * (the batch that frees slots needs workers) or waits; the job thread syncs early (pend_full). */
static int pend_gate_stopping(void *a) {
    ava1_job_t *j = a;
    int st;
    pthread_mutex_lock(&j->mu);
    st = j->stopping || j->finished || j->final_status; /* an ended job runs no batch: no slot comes free */
    pthread_mutex_unlock(&j->mu);
    return st;
}

static void pend_gate_idle(void *a) {
    ava1_job_t *j = a;
    pthread_mutex_lock(&j->mu);
    if (run_call_locked(j)) {
        pthread_mutex_unlock(&j->mu);
    } else {
        pthread_mutex_unlock(&j->mu);
        ava1_platform_sleep_ms(2);
    }
}

/* A copy's file is about to get its final name. In a new folder that name is not final yet, and a game's param files
 * are put in place at the very end: finish() asks for those (copy_may_land). 0 when the copy was cancelled. */
static int name_taken(ava1_job_t *j) {
    int ok;
    if (j->kind != AVA1_JOB_COPY || j->staged) return 1;
    pthread_mutex_lock(&j->mu);
    ok = !j->stopping;
    if (ok && ++j->names_n + j->files_done >= j->m.files && !has_held(j)) j->copy_late = 1;
    pthread_mutex_unlock(&j->mu);
    return ok;
}

/* Counted in files_done now, or (`lost`) not in its place after all. Caller holds j->mu. */
static void name_settled_locked(ava1_job_t *j, int lost) {
    if (j->names_n) j->names_n--;
    if (lost) j->copy_late = 0;
}

/* Small files wait here (holding their fd) until a sync batch covers them. */
static void pend_add(ava1_job_t *j, uint32_t id, int fd, const uint8_t root[32], const ava1_ploc_t *loc) {
    pthread_mutex_lock(&j->mu);
    while (j->pend_n >= AVA1_PEND_MAX && !j->stopping && !j->finished && !j->final_status) {
        if (!run_call_locked(j)) pthread_cond_wait(&j->cv, &j->mu);
    }
    if (j->pend_n == j->pend_cap) {
        uint32_t c = j->pend_cap ? j->pend_cap * 2 : 256;
        uint32_t *a = realloc(j->pend_small, c * sizeof *a);
        int *b = a ? realloc(j->pend_fd, c * sizeof *b) : NULL;
        uint8_t(*r)[32] = b ? realloc(j->pend_root, (size_t)c * sizeof *r) : NULL;
        ava1_ploc_t *pl = r ? realloc(j->pend_loc, (size_t)c * sizeof *pl) : NULL;
        if (a) j->pend_small = a;
        if (b) j->pend_fd = b;
        if (r) j->pend_root = r;
        if (pl) j->pend_loc = pl;
        if (a && b && r && pl) j->pend_cap = c;
    }
    if (j->pend_n < j->pend_cap) {
        j->pend_small[j->pend_n] = id;
        memcpy(j->pend_root[j->pend_n], root, 32);
        if (loc) j->pend_loc[j->pend_n] = *loc;
        else memset(&j->pend_loc[j->pend_n], 0, sizeof j->pend_loc[0]);
        j->pend_fd[j->pend_n++] = fd;
        if (fd >= 0) j->pend_n_fd++;
    } else { /* out of memory: the file will be in no batch and is sent again on resume */
        name_settled_locked(j, 1);
        if (fd >= 0) {
            close(fd);
            ava1_pend_release(1);
        } else if (loc) {
            pack_unref_locked(j, loc->seg, loc->len);
        }
        if (!j->finished && !j->final_status) {
            j->final_status = AVA1_ERR_IO;
            snprintf(j->message, sizeof j->message, "out of memory");
        }
    }
    pthread_mutex_unlock(&j->mu);
}

/* No room for the log: it is in the jobs folder, on the console's own drive, whatever drive the files go to. */
#define LOG_FULL (-100000)
static int log_elsewhere(const ava1_job_t *j) {
    struct stat st;
    return j->into_there && stat(j->dir, &st) == 0 && st.st_dev != j->into_dev;
}

/* Opens a small file to write it, its folder made again when it is missing. O_NONBLOCK does nothing to a file; a fifo of
 * that name has nobody who reads it, and the open would wait for one for ever (ENXIO instead). `excl`: O_EXCL, or 0. */
static int open_small(ava1_job_t *j, const char *path, int excl) {
    const int how = O_WRONLY | O_CREAT | O_TRUNC | O_NOFOLLOW | O_NONBLOCK | excl;
    int fd = open(path, how, 0600);
    if (fd < 0 && errno == ENOENT && parents_again(j, path) == 0) fd = open(path, how, 0600);
    return fd >= 0 && on_its_drive(j, fd, path) != 0 ? -1 : fd;
}

int ava1_small_name(char *out, size_t cap, const uint8_t job_id[16], uint32_t file_id) {
    return snprintf(out, cap, ".ava1-%02x%02x%02x%02x-%u", job_id[0], job_id[1], job_id[2], job_id[3], (unsigned)file_id);
}

/* The path of that name beside `path`. 0, or -1 with errno set. */
static int small_beside(const ava1_job_t *j, uint32_t id, const char *path, char *out, size_t cap) {
    const char *s = strrchr(path, '/');
    const size_t dir = s ? (size_t)(s - path) + 1 : 0;
    if (dir < cap) {
        memcpy(out, path, dir);
        if ((size_t)ava1_small_name(out + dir, cap - dir, j->id, id) < cap - dir) return 0;
    }
    errno = ENAMETOOLONG;
    return -1;
}

/* Writes the small file `id` whole. In a folder that was there its name may be somebody's file, which stays until the new one
 * can take its place in one step: a drive that gets full, or a stop, leaves the old file or the new one. And one that could not be
 * finished is not left under a name it does not deserve. `*fd`: the file, still open. 0 or -errno. */
static int put_small(ava1_job_t *j, uint32_t id, const char *path, const ava1_bundle_record_t *r, uint64_t mtime, int *fd) {
    char tmp[PATH_CAP];
    const char *at = path;
    struct stat st;
    int rc;
    *fd = open_small(j, path, ava1_own_tree(j) ? 0 : O_EXCL);
    if (*fd < 0 && errno == EEXIST && !ava1_own_tree(j)) {
        if (lstat(path, &st) != 0 || !S_ISREG(st.st_mode)) *fd = open_small(j, path, 0); /* says what is in the way */
        else if (small_beside(j, id, path, tmp, sizeof tmp) == 0) *fd = open_small(j, at = tmp, 0);
    }
    if (*fd < 0) return -errno;
    if ((rc = write_all(*fd, r->data, r->data_len)) != 0) {
        close(*fd);
        (void)unlink(at);
        return rc;
    }
    (void)fchmod(*fd, AVA1_CONSOLE_FILE_MODE);
    ava1_platform_set_mtime(*fd, at, mtime);
    if (at == path) return 0;
    close(*fd); /* not every system renames a file that is open */
    *fd = -1;
    if (rename(at, path) != 0) {
        rc = -errno;
        (void)unlink(at);
        return rc;
    }
    return (*fd = open(path, O_RDONLY | O_NOFOLLOW)) < 0 ? -errno : 0;
}

/* The durable-by-log path (SPEC.md §15.7): the record goes to the pack log, the file is written with no
 * fsync and no descriptor kept; the batch fsyncs the log once and the sweep makes the file durable in
 * place later. 0 or -errno. */
static int apply_record_logged(ava1_job_t *j, const ava1_bundle_record_t *r, const ava1_ment_t *e, const char *path,
                               const uint8_t root[32]) {
    const ava1_data_cfg_t *cfg = ava1_data_cfg();
    ava1_ploc_t loc;
    struct stat fst;
    uint64_t t0;
    int fd, rc;
    /* Backpressure (§3.4): past the unswept cap this worker sweeps (or runs queued sync stripes the
     * batch that would free room needs) instead of writing, so disk use stays bounded. */
    for (;;) {
        uint64_t b;
        int stop;
        pthread_mutex_lock(&j->mu);
        b = j->unswept_bytes;
        stop = j->stopping || j->finished || j->final_status;
        pthread_mutex_unlock(&j->mu);
        if (stop) return 0;
        /* The cross-job cap gates a job only past its own share (4 MiB, or half the cap when that is smaller):
         * a job that holds little is never held up by other jobs' bytes, however stuck they are. */
        {
            uint64_t need = r->data_len + 128u, floor = cfg->unswept_total / 2 < (4ull << 20) ? cfg->unswept_total / 2 : (4ull << 20);
            if (b + need <= cfg->unswept_max && (b < floor || ava1_unswept_total() + need <= cfg->unswept_total)) break;
        }
        if (!sweep_due(j) || sweep_step(j, 1) <= 0) pend_gate_idle(j);
    }
    memset(&loc, 0, sizeof loc);
    t0 = ava1_mono_ms();
    if ((rc = pack_append(j, r, &loc)) != 0) return rc == -ENOSPC ? LOG_FULL : rc;
    if (!name_taken(j)) goto fail; /* rc is 0: cancelled */
    if ((rc = put_small(j, r->file_id, path, r, e->mtime, &fd)) != 0) goto fail;
    if (fstat(fd, &fst) == 0) {
        loc.ino = (uint64_t)fst.st_ino;
        loc.ct_s = (int64_t)ST_CTIME(&fst).tv_sec;
        loc.ct_ns = (int64_t)ST_CTIME(&fst).tv_nsec;
        loc.mt_s = (int64_t)fst.st_mtime;
    }
    close(fd);
    pthread_mutex_lock(&j->mu);
    /* changed_since_logged takes a file that is newer than its log for somebody else's. A drive that kept this one
     * waiting would make it look like that: the log's time moves on with it (its first bytes are written once more: not every
     * console has a call for the time). */
    if (ava1_mono_ms() - t0 > 1000 && loc.seg < j->npsegs && j->psegs[loc.seg].fd >= 0 &&
        pwrite_all(j->psegs[loc.seg].fd, (const uint8_t *)PACK_MAGIC, PACK_HDR, 0) == 0)
        j->psegs[loc.seg].dirty = 1; /* the batch syncs it */
    j->bytes_received += r->data_len;
    j->applied_since_tune++;
    pthread_mutex_unlock(&j->mu);
    pend_add(j, r->file_id, -1, root, &loc);
    return 0;
fail:
    pthread_mutex_lock(&j->mu);
    pack_unref_locked(j, loc.seg, loc.len);
    pthread_mutex_unlock(&j->mu);
    return rc;
}

/* 0, -errno, or BAD_RECORD: a record naming no file (the rest of its bundle is dropped).
 * Positive so it can never collide with a -errno. */
#define BAD_RECORD 1

/* A small file one worker is writing. From here until it is pending (then in a batch, then done) a duplicate
 * of it is dropped: its O_TRUNC could otherwise empty a file that has become durable in the meantime. */
typedef struct ava1_claim {
    uint32_t id;
    struct ava1_claim *next;
} ava1_claim_t;

/* Caller holds j->mu. The file is durable, or on its way there. */
static int small_taken_locked(const ava1_job_t *j, uint32_t id) {
    const ava1_claim_t *c;
    uint32_t i;
    if (ava1_bits_get(&j->done, id)) return 1;
    for (i = 0; i < j->pend_n; i++)
        if (j->pend_small[i] == id) return 1;
    for (i = 0; i < j->batch_n; i++)
        if (j->batch_ids[i] == id) return 1;
    for (c = j->claims; c; c = c->next)
        if (c->id == id) return 1;
    return 0;
}

static int apply_claimed(ava1_job_t *j, const ava1_bundle_record_t *r, const ava1_ment_t *e, const uint8_t root[32]);

/* A small file that is not what its sender hashed: asked for again, AVA1_FILE_TRIES times at most. */
static int small_mismatch(ava1_job_t *j, uint32_t id) {
    char detail[64];
    uint32_t tries;
    uint64_t all;
    pthread_mutex_lock(&j->mu);
    tries = small_taken_locked(j, id) ? 0 : ava1_tally_add(&j->bad_files, id, 0);
    pthread_mutex_unlock(&j->mu);
    if (!tries) return 0; /* a late duplicate of a file that is here */
    all = __atomic_add_fetch(&j->files_restarted, 1, __ATOMIC_RELAXED);
    if (j->kind != AVA1_JOB_COPY && (tries >= AVA1_FILE_TRIES || ava1_damage_logged(all))) {
        snprintf(detail, sizeof detail, "try=%u of %u", tries, AVA1_FILE_TRIES);
        ava1_apply_log_file(j, id, "root-mismatch", detail);
    }
    if (tries >= AVA1_FILE_TRIES) give_up(j, id, "damaged on the way every time (memory or network):");
    else emit_retry(j, id, AVA1_RETRY_VERIFY);
    return 0;
}

/* Caller holds j->mu. The bytes of file `id` have the hash `root`: is it the one its list says? (See j->proven.) */
static void mark_proven(ava1_job_t *j, uint32_t id, const uint8_t root[32]) {
    const uint8_t *want = ava1_mstore_root(&j->m, id);
    if (want && memcmp(want, root, 32) == 0) ava1_bits_set(&j->proven, id);
    else ava1_bits_clear(&j->proven, id);
}

static int apply_record(ava1_job_t *j, const ava1_bundle_record_t *r) {
    const ava1_ment_t *e;
    uint8_t root[32];
    ava1_claim_t me, **at;
    int rc;
    if (r->file_id >= j->m.n || j->m.e[r->file_id].kind != AVA1_ENTRY_FILE) return BAD_RECORD;
    e = &j->m.e[r->file_id];
    if (r->data_len != e->size) {
        __atomic_add_fetch(&j->files_restarted, 1, __ATOMIC_RELAXED);
        emit_retry(j, r->file_id, AVA1_RETRY_CHANGED);
        return 0;
    }
    ava1_b3_hash(r->data, r->data_len, root);
    if (memcmp(root, r->root, 32) != 0) {
        return small_mismatch(j, r->file_id);
    }
    pthread_mutex_lock(&j->mu);
    if (small_taken_locked(j, r->file_id)) {
        pthread_mutex_unlock(&j->mu);
        return 0;
    }
    me.id = r->file_id;
    me.next = j->claims;
    j->claims = &me;
    mark_proven(j, r->file_id, root);
    pthread_mutex_unlock(&j->mu);
    rc = apply_claimed(j, r, e, root);
    pthread_mutex_lock(&j->mu);
    for (at = &j->claims; *at != &me; at = &(*at)->next) {}
    *at = me.next;
    pthread_mutex_unlock(&j->mu);
    return rc;
}

static int apply_claimed(ava1_job_t *j, const ava1_bundle_record_t *r, const ava1_ment_t *e, const uint8_t root[32]) {
    char path[PATH_CAP];
    int fd, rc;
    ava1_apply_path(j, r->file_id, 0, path, sizeof path);
    if (j->log_small) return apply_record_logged(j, r, e, path, root);
    if (!ava1_pend_reserve(pend_gate_stopping, pend_gate_idle, j)) return 0; /* stopping */
    if (!name_taken(j)) {
        ava1_pend_release(1);
        return 0;
    }
    if ((rc = put_small(j, r->file_id, path, r, e->mtime, &fd)) != 0) {
        ava1_pend_release(1);
        return rc;
    }
    pthread_mutex_lock(&j->mu);
    j->bytes_received += r->data_len;
    j->applied_since_tune++;
    pthread_mutex_unlock(&j->mu);
    pend_add(j, r->file_id, fd, root, NULL);
    return 0;
}

/* A queued sweep (job_main queues one when files are due): sweeps until none is due. */
static void run_sweep(ava1_job_t *j) {
    int n, rounds = 0;
    do {
        int force;
        pthread_mutex_lock(&j->mu);
        force = j->finished || j->final_status;
        pthread_mutex_unlock(&j->mu);
        n = sweep_step(j, force);
    } while (n > 0 && ++rounds < 16 && !is_stopping(j));
    pthread_mutex_lock(&j->mu);
    j->sweep_queued--;
    pthread_cond_broadcast(&j->cv);
    pthread_mutex_unlock(&j->mu);
}

static void run_work(ava1_job_t *j, ava1_work_t *w) {
    int rc = 0;
    uint32_t failed_id = w->file_id; /* the file a failure is about (a bundle: its failing record's) */
    if (w->kind == AVA1_W_COMMIT) {
        run_commit(j, w->file_id);
        return;
    }
    if (w->kind == AVA1_W_SWEEP) {
        run_sweep(j);
        return;
    }
    if (w->kind == AVA1_W_CHUNK) {
        rc = write_chunk(j, w->file_id, w->offset, w->data, w->len, w->cvs);
    } else if (w->kind == AVA1_W_BUNDLE) {
        ava1_r_t it;
        ava1_bundle_record_t r;
        int k;
        ava1_r_init(&it, w->data, w->len);
        while (rc == 0 && (k = ava1_bundle_record_next(&it, &r)) == 1) {
            rc = apply_record(j, &r);
            failed_id = r.file_id;
        }
    }
    if (rc == -ENOSPC) worker_fail(j, AVA1_ERR_NO_SPACE, "the destination drive is full", ENOSPC);
    else if (rc == LOG_FULL) worker_fail(j, AVA1_ERR_NO_SPACE, log_elsewhere(j) ? "the console's own drive is full (this transfer's log is there)" : "the destination drive is full", ENOSPC);
    else if (rc == BAD_RECORD) worker_fail(j, AVA1_ERR_PROTOCOL, "a bundle record names no file", 0);
    else if (rc < 0) worker_fail_file(j, AVA1_ERR_IO, "write failed:", -rc, failed_id);
    release_owned(w->owned, w->owned_cap);
    give_back(j, w->owned_len);
}

static void *worker_main(void *arg) {
    wctx_t *c = arg;
    ava1_job_t *j = c->j;
    uint32_t idx = c->idx;
    free(c);
    pthread_mutex_lock(&j->mu);
    for (;;) {
        ava1_work_t *w;
        /* a worker that reads a file back does not count against those wanted: it may do so for minutes */
        while (!j->stopping && (!j->q_head || idx >= j->want_workers + j->commits_reading)) pthread_cond_wait(&j->cv, &j->mu);
        if (j->stopping) break;
        w = j->q_head;
        j->q_head = w->next;
        if (!j->q_head) j->q_tail = NULL;
        j->q_len--;
        j->busy++;
        pthread_mutex_unlock(&j->mu);
        if (w->kind == AVA1_W_CALL) {
            w->fn(j, w->arg, w->i);
            pthread_mutex_lock(&j->mu);
            if (--j->calls_left == 0) pthread_cond_broadcast(&j->cv);
            pthread_mutex_unlock(&j->mu);
        } else {
            run_work(j, w);
        }
        free(w);
        pthread_mutex_lock(&j->mu);
        j->busy--;
    }
    pthread_mutex_unlock(&j->mu);
    return NULL;
}

static int add_workers(ava1_job_t *j, uint8_t n) {
    while (j->nworkers < n && j->nworkers < 16) {
        wctx_t *c = malloc(sizeof *c);
        if (!c) return -1;
        c->j = j;
        c->idx = j->nworkers;
        if (ava1_thread_start(worker_main, c, &j->workers[j->nworkers]) != 0) {
            free(c);
            return -1;
        }
        j->nworkers++;
    }
    return 0;
}

/* ---- sync batches ------------------------------------------------------------------ */

/* One large file's share of a batch, kept so its ranges can be re-read after a retried fsync. */
typedef struct {
    uint32_t id, fd_idx, rg_first, rg_n;
    int fd, ob_fd, ob_idx; /* ob_idx < 0: no outboard */
} chk_t;

typedef struct {
    ava1_job_t *job;
    int *fds;
    const uint32_t *ids;          /* the first n_small fds belong to these small files */
    const uint8_t (*roots)[32];   /* ... and carry these BLAKE3 roots */
    uint8_t *retried;             /* per fd: a retry is what made its fsync succeed */
    uint32_t n, n_small, stripes;
    int err, cut; /* cut: a stripe gave up because the job is stopping */
} fdlist_t;

static int stopping_cb(void *a) { return is_stopping(a); }

/* A small file whose fsync needed a retry is read back and compared with the root it arrived
 * with: if the kernel dropped dirty pages on the failed attempt, the retry succeeds on
 * nothing, and this is where it shows. 0, or an errno. */
static int reread_small(ava1_job_t *j, uint32_t id, const uint8_t root[32]) {
    uint64_t size = j->m.e[id].size, got = 0;
    uint8_t *buf = malloc(size ? (size_t)size : 1), h[32];
    char path[PATH_CAP];
    int rc = 0, fd;
    if (!buf) return ENOMEM;
    ava1_apply_path(j, id, 0, path, sizeof path); /* the pending descriptor is write-only */
    fd = open(path, O_RDONLY | O_NOFOLLOW);
    if (fd < 0) {
        free(buf);
        return errno;
    }
    while (got < size) {
        ssize_t k = pread(fd, buf + got, (size_t)(size - got), (off_t)got);
        if (k < 0 && errno == EINTR) continue;
        if (k <= 0) {
            rc = k < 0 ? errno : EIO;
            break;
        }
        got += (uint64_t)k;
    }
    if (!rc) {
        ava1_b3_hash(buf, (size_t)size, h);
        if (memcmp(h, root, 32) != 0) rc = EIO;
    }
    close(fd);
    free(buf);
    return rc;
}

/* The hashes of a part file are not to look older than it is: then all of it is read at the next resume, as something else may have
 * written to it (ava1_recv.c, resume_check). Some systems date a file when it is synced, and a slow drive may have taken longer over the
 * part than the console's own over its hashes. */
static void date_hashes(const ava1_job_t *j, const chk_t *c) {
    struct stat part, ob;
    char p[PATH_CAP];
    if (c->ob_fd < 0 || fstat(c->fd, &part) != 0 || fstat(c->ob_fd, &ob) != 0 || part.st_mtime <= ob.st_mtime) return;
    ob_path(j, c->id, p, sizeof p);
    ava1_platform_set_mtime(c->ob_fd, p, (uint64_t)part.st_mtime);
}

static void sync_stripe(ava1_job_t *j, void *arg, uint32_t i) {
    fdlist_t *l = arg;
    uint32_t k;
    uint32_t delay = ava1_data_cfg()->fsync_delay_us;
    for (k = i; k < l->n; k += l->stripes) {
        uint32_t ms = delay ? (delay / 1000u ? delay / 1000u : 1u) : 0;
        int e, retried = 0;
        while (ms && !is_stopping(j)) { /* a slow disk, in slices a stop can cut */
            uint32_t step = ms < 50u ? ms : 50u;
            ava1_platform_sleep_ms(step);
            ms -= step;
        }
        if (is_stopping(j)) {
            __atomic_store_n(&l->cut, 1, __ATOMIC_RELAXED);
            return;
        }
        e = ava1_fsync_retry(l->fds[k], stopping_cb, j, &retried);
        if (e) {
            if (is_stopping(j)) __atomic_store_n(&l->cut, 1, __ATOMIC_RELAXED);
            else __atomic_store_n(&l->err, e, __ATOMIC_RELAXED);
        } else if (retried) {
            l->retried[k] = 1;
            if (k < l->n_small && (e = reread_small(l->job, l->ids[k], l->roots[k])) != 0)
                __atomic_store_n(&l->err, e, __ATOMIC_RELAXED);
        }
    }
}

/* A large file whose data or outboard fsync needed a retry: every range of this batch is read
 * back and each group's chaining value compared with the outboard's. 0, or an errno. */
static int reread_ranges(const chk_t *c, const ava1_file_range_t *rg, uint64_t size) {
    uint32_t r;
    uint8_t *buf = malloc(AVA1_GROUP_LEN);
    int rc = 0;
    if (!buf) return ENOMEM;
    for (r = c->rg_first; r < c->rg_first + c->rg_n && !rc; r++) {
        uint64_t g, end = rg[r].offset + rg[r].len;
        for (g = rg[r].offset / AVA1_GROUP_LEN; g * AVA1_GROUP_LEN < end && !rc; g++) {
            uint64_t gs = g * AVA1_GROUP_LEN, glen, got = 0;
            uint8_t cv[32], want[32];
            if (gs >= size) break; /* a range never runs past the file; says so to the compiler too */
            glen = size - gs < AVA1_GROUP_LEN ? size - gs : AVA1_GROUP_LEN;
            while (got < glen) {
                /* glen <= AVA1_GROUP_LEN, so this is glen - got; the bound is for the compiler. */
                size_t room = AVA1_GROUP_LEN - (size_t)got, want = (size_t)(glen - got);
                ssize_t k = pread(c->fd, buf + got, want < room ? want : room, (off_t)(gs + got));
                if (k < 0 && errno == EINTR) continue;
                if (k <= 0) {
                    rc = k < 0 ? errno : EIO;
                    break;
                }
                got += (uint64_t)k;
            }
            if (rc) break;
            if (c->ob_fd < 0) continue; /* a one-group file: its root is the CV, checked at commit */
            ava1_b3_group_cv(buf, (size_t)glen, g, cv);
            if (pread(c->ob_fd, want, 32, (off_t)(g * 32u)) != 32 || memcmp(cv, want, 32) != 0) rc = EIO;
        }
    }
    free(buf);
    return rc;
}

typedef struct {
    uint32_t id;
    ava1_ploc_t loc;
} idloc_t;
static int idloc_cmp(const void *a, const void *b) {
    uint32_t x = ((const idloc_t *)a)->id, y = ((const idloc_t *)b)->id;
    return x < y ? -1 : x > y;
}
static int u32cmp(const void *a, const void *b) {
    uint32_t x = *(const uint32_t *)a, y = *(const uint32_t *)b;
    return x < y ? -1 : x > y;
}

/* Tests: stop dead between two steps of the durability chain, as a power cut would. */
void ava1_apply_crash(ava1_job_t *j) {
    pthread_mutex_lock(&j->mu);
    j->stopping = 1;
    pthread_cond_broadcast(&j->cv);
    pthread_mutex_unlock(&j->mu);
}

static int dirent_cmp(const void *a, const void *b) {
    return strcmp(((const ava1_dirent_t *)a)->dir, ((const ava1_dirent_t *)b)->dir);
}

/* A set of distinct directories to fsync, striped over the workers like the data fsyncs
 * (they used to run one after another on the job thread, ~3 ms each,
 * tens of seconds in prepare and a good share of every batch on a game-sized tree). The
 * directories are independent descriptors; each sync is the same call as before, so nothing
 * about what is durable when changes. */
typedef struct {
    const ava1_dirent_t *d;
    uint32_t n, stripes;
    int hook, crash; /* the test hook point (0: none); crash after the first sync (tests) */
    int err, cut;
} dirset_t;

static void dir_stripe(ava1_job_t *j, void *arg, uint32_t i) {
    dirset_t *l = arg;
    uint32_t k;
    for (k = i; k < l->n; k += l->stripes) {
        int e;
        if (is_stopping(j) || __atomic_load_n(&l->cut, __ATOMIC_RELAXED)) {
            __atomic_store_n(&l->cut, 1, __ATOMIC_RELAXED);
            return;
        }
        if ((e = sync_dir(l->d[k].dir)) != 0) {
            __atomic_store_n(&l->err, e, __ATOMIC_RELAXED);
            return;
        }
        ava1_job_worked(j);
        if (l->hook) HOOK(j, l->hook, l->d[k].id);
        if (l->crash) { /* tests: the power goes after one directory of the batch */
            __atomic_store_n(&l->cut, 1, __ATOMIC_RELAXED);
            ava1_apply_crash(j);
            return;
        }
    }
}

int ava1_sync_dirset(ava1_job_t *j, ava1_dirent_t *d, uint32_t n, int hook_point) {
    uint32_t i, m = 0;
    int rc = 0;
    dirset_t l;
    if (n) qsort(d, n, sizeof *d, dirent_cmp);
    for (i = 0; i < n; i++) { /* distinct only, in place; the repeats' strings go now */
        if (m && strcmp(d[i].dir, d[m - 1].dir) == 0) {
            free(d[i].dir);
            continue;
        }
        d[m++] = d[i];
    }
    memset(&l, 0, sizeof l);
    l.d = d;
    l.n = m;
    l.hook = hook_point;
    l.crash = hook_point == AVA1_HOOK_BATCH_DIR_SYNCED && ava1_data_cfg()->crash_at == AVA1_CRASH_MID_DIRS;
    l.stripes = j->want_workers < m ? j->want_workers : m;
    if (l.stripes >= 2 && m > 2) {
        if (ava1_apply_parallel(j, dir_stripe, &l, l.stripes) != 0) rc = -1; /* stopping */
    } else {
        l.stripes = 1;
        dir_stripe(j, &l, 0);
    }
    if (l.err) rc = l.err;
    else if (!rc && (l.cut || (m && is_stopping(j)))) rc = -1;
    for (i = 0; i < m; i++) free(d[i].dir);
    return rc;
}

/* ---- durable-by-log: sweep and recovery --------------------------------------------- */

/* Reads the record at (seg, off, len) from the pack, checks its frame and decodes it. `*buf` (malloc'd,
 * the caller frees) owns `r`'s data. 0, or an errno; `*bad` (may be NULL) is then 1 when what is there was read
 * and is no whole record, 0 when it could not be read. */
static int pack_read(ava1_job_t *j, uint32_t seg, uint64_t off, uint32_t len, uint8_t **buf, ava1_bundle_record_t *r,
                     int *bad) {
    int fd;
    uint8_t *b;
    uint32_t body;
    int none;
    if (!bad) bad = &none;
    *bad = 1;
    if (len < 9 || len > PACK_REC_MAX) return EIO;
    *bad = 0;
    pthread_mutex_lock(&j->mu);
    fd = seg < j->npsegs ? j->psegs[seg].fd : -1;
    pthread_mutex_unlock(&j->mu);
    if (fd < 0) return ENOENT;
    if (!(b = malloc(len))) return ENOMEM;
    {
        size_t got = 0;
        while (got < len) {
            ssize_t k = pread(fd, b + got, len - got, (off_t)(off + got));
            if (k < 0 && errno == EINTR) continue;
            if (k <= 0) {
                int err = k < 0 ? errno : EIO;
                *bad = k == 0; /* the file ends inside it */
                free(b);
                return err;
            }
            got += (size_t)k;
        }
    }
    body = get32le(b);
    if (body + 8u != len || b[4] != 1 || get32le(b + 4 + body) != ava1_crc32c(b + 4, body) ||
        ava1_bundle_record_decode(b + 5, body - 1, r) != 0) {
        *bad = 1;
        free(b);
        return EIO;
    }
    *buf = b;
    return 0;
}

/* Writes a small file from its log record (the part a crash or a lost page cache left out). Beside its place first, and
 * then there in one step: cut off half way (a full drive, the power), what is there would be newer than the log and pass
 * for a file somebody changed since, and the log, its only copy, would go. */
static int write_small(ava1_job_t *j, const ava1_ment_t *e, uint32_t id, const ava1_bundle_record_t *r) {
    char path[PATH_CAP], tmp[PATH_CAP];
    struct stat st;
    int fd, rc;
    ava1_apply_path(j, id, 0, path, sizeof path);
    if (!path[0]) return ENAMETOOLONG;
    if (lstat(path, &st) == 0 && !S_ISREG(st.st_mode)) return S_ISDIR(st.st_mode) ? EISDIR : ELOOP; /* somebody put it there */
    if (small_beside(j, id, path, tmp, sizeof tmp) != 0 || (fd = open_small(j, tmp, 0)) < 0) return errno;
    if ((rc = write_all(fd, r->data, r->data_len)) != 0) {
        close(fd);
        (void)unlink(tmp);
        return -rc;
    }
    (void)fchmod(fd, AVA1_CONSOLE_FILE_MODE);
    ava1_platform_set_mtime(fd, tmp, e->mtime);
    close(fd);
    if (rename(tmp, path) != 0) {
        rc = errno;
        (void)unlink(tmp);
        return rc;
    }
    return 0;
}

/* The file at `path` is a regular file of `size` bytes whose BLAKE3 is `root`. */
static int small_matches(const char *path, uint64_t size, const uint8_t root[32]) {
    struct stat st;
    uint8_t *buf, h[32];
    int fd = open(path, O_RDONLY | O_NOFOLLOW), ok = 0;
    size_t got = 0;
    if (fd < 0) return 0;
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || (uint64_t)st.st_size != size || size > PACK_REC_MAX ||
        !(buf = malloc(size ? (size_t)size : 1))) {
        close(fd);
        return 0;
    }
    while (got < size) {
        ssize_t k = pread(fd, buf + got, (size_t)(size - got), (off_t)got);
        if (k < 0 && errno == EINTR) continue;
        if (k <= 0) break;
        got += (size_t)k;
    }
    if (got == size) {
        ava1_b3_hash(buf, (size_t)size, h);
        ok = memcmp(h, root, 32) == 0;
    }
    free(buf);
    close(fd);
    return ok;
}

/* The file was changed after its record was logged: by the user, or by a newer transfer to the same place.
 * It then carries neither the manifest's mtime (which write_small sets) nor a time from before the log's last
 * append. A file a crash damaged was last touched before that, whatever its bytes are now. */
static int changed_since_logged(ava1_job_t *j, uint32_t seg, const struct stat *st, uint64_t mtime) {
    struct stat ss;
    int fd, ok;
    time_t t = st->st_mtime > st->st_ctime ? st->st_mtime : st->st_ctime;
    pthread_mutex_lock(&j->mu);
    fd = seg < j->npsegs ? j->psegs[seg].fd : -1;
    ok = fd >= 0 && fstat(fd, &ss) == 0;
    pthread_mutex_unlock(&j->mu);
    return ok && st->st_mtime != (time_t)mtime && t > ss.st_mtime + 2; /* exFAT counts in steps of 2 s */
}

/* The same for a file this process wrote itself and remembers: no time need have passed. */
static int near_to(int64_t a, int64_t b) { return a - b <= 2 && b - a <= 2; } /* exFAT: steps of 2 s, and other times after a close */
static int changed_since_written(const ava1_usw_t *u, const struct stat *st, uint64_t mtime) {
    return u->ct_s && !near_to((int64_t)st->st_mtime, (int64_t)mtime) && !near_to((int64_t)st->st_mtime, u->mt_s) &&
           ((uint64_t)st->st_ino != u->ino || (int64_t)ST_CTIME(st).tv_sec != u->ct_s || (int64_t)ST_CTIME(st).tv_nsec != u->ct_ns);
}

/* Makes one logged file durable in place: opens it (re-making it from its record when it is missing
 * or the wrong size), fsyncs it. A retried fsync may have lost pages, so the file is re-made and
 * synced again. 0, or an errno. */
static int sweep_one(ava1_job_t *j, ava1_usw_t *u) {
    const ava1_ment_t *e = &j->m.e[u->id];
    char path[PATH_CAP];
    struct stat st;
    int fd, rc, retried = 0, again;
    ava1_apply_path(j, u->id, 0, path, sizeof path);
    if (!path[0]) return ENAMETOOLONG;
    if (ava1_apply_fault && (rc = ava1_apply_fault(j, AVA1_HOOK_SWEEP_FILE, u->id)) != 0) return rc; /* tests */
    if (lstat(path, &st) == 0 && !S_ISREG(st.st_mode)) return 0; /* a folder or a link is there now: theirs, as a changed file */
    for (again = 0; again < 2; again++) {
        int bad;
        fd = open(path, O_RDONLY | O_NOFOLLOW);
        bad = fd < 0 || fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || (uint64_t)st.st_size != e->size || again;
        if (!bad) {
            /* Right size is not right content (zero-filled blocks after a power cut, a damaged page): check the
             * bytes against the record's BLAKE3 root before the file is fsynced and its record released
             *. A record that cannot be read here skips the check; it never fails a sound file. */
            ava1_bundle_record_t cr;
            uint8_t *cbuf = NULL;
            if (pack_read(j, u->seg, u->off, u->len, &cbuf, &cr, NULL) == 0) {
                bad = cr.file_id != u->id || !small_matches(path, e->size, cr.root);
                free(cbuf);
            }
        }
        if (bad) {
            ava1_bundle_record_t r;
            uint8_t *buf = NULL;
            if (fd >= 0 && fstat(fd, &st) == 0 && S_ISREG(st.st_mode) &&
                (changed_since_written(u, &st, e->mtime) || changed_since_logged(j, u->seg, &st, e->mtime))) {
                rc = ava1_fsync_retry(fd, stopping_cb, j, &retried); /* not ours to write over any more */
                close(fd);
                return rc;
            }
            if (fd >= 0) close(fd);
            u->ct_s = 0; /* what is there from now on is not what was remembered */
            if ((rc = pack_read(j, u->seg, u->off, u->len, &buf, &r, NULL)) != 0) return rc;
            if (r.file_id != u->id) rc = EIO;
            else rc = write_small(j, e, u->id, &r);
            free(buf);
            if (rc) return rc;
            fd = open(path, O_RDONLY | O_NOFOLLOW);
            if (fd < 0) return errno;
        }
        retried = 0;
        rc = ava1_fsync_retry(fd, stopping_cb, j, &retried);
        close(fd);
        if (rc) return rc;
        if (!retried) return 0;
    }
    return 0;
}

/* Room for `k` more files at the end of the sweep queue (caller holds j->mu): 0, or -1 out of memory. The
 * entries running sweeps took keep their room in front of the head, so a failed sweep can always put them
 * back: a done file missing from this queue would be missing from the next compacted journal too, and a
 * recovery would no longer look for it in the log. */
static int usw_reserve_locked(ava1_job_t *j, uint32_t k) {
    uint32_t c = j->usw_cap ? j->usw_cap : 256;
    ava1_usw_t *q;
    if ((size_t)j->usw_head + j->usw_n + k <= j->usw_cap) return 0;
    if (j->usw_head > j->usw_held) {
        memmove(j->usw + j->usw_held, j->usw + j->usw_head, (size_t)j->usw_n * sizeof *j->usw);
        j->usw_head = j->usw_held;
    }
    if ((size_t)j->usw_head + j->usw_n + k <= j->usw_cap) return 0;
    while (c < (size_t)j->usw_head + j->usw_n + k) c *= 2;
    if (ava1_apply_fault && ava1_apply_fault(j, AVA1_HOOK_LOG_ALLOC, AVA1_LOG_ALLOC_QUEUE)) return -1;
    if (!(q = realloc(j->usw, (size_t)c * sizeof *q))) return -1;
    j->usw = q;
    j->usw_cap = c;
    return 0;
}

/* Puts files a failed sweep took back at the front of the queue, so they are tried again (caller holds
 * j->mu). Their room is still there (usw_reserve_locked). */
static void usw_push_front_locked(ava1_job_t *j, const ava1_usw_t *take, uint32_t k) {
    j->usw_head -= k;
    j->usw_n += k;
    j->usw_held -= k;
    memcpy(j->usw + j->usw_head, take, (size_t)k * sizeof *take);
}

#define SWEEP_FAIL_MAX 5u /* consecutive failures before the error is sticky and a running job fails */

/* One sweep: up to 64 files (all that are old enough; every one when `force`) made durable in place,
 * their parent directories synced, then the sweep journaled; only then do the files stop holding
 * their pack segments (I3). Returns the number swept, 0 when none was due, or -errno (the job is
 * then failing). Runs on a worker, so its directory syncs are serial (a worker never waits on
 * other workers' stripes). */
static int sweep_step(ava1_job_t *j, int force) {
    const ava1_data_cfg_t *cfg = ava1_data_cfg();
    ava1_usw_t take[SWEEP_BATCH];
    ava1_dirent_t d[SWEEP_BATCH];
    uint32_t k = 0, i, nd = 0, ids[SWEEP_BATCH];
    uint64_t now = ava1_mono_ms();
    int rc = 0;
    pthread_mutex_lock(&j->mu);
    while (k < SWEEP_BATCH && k < j->usw_n && (force || now - j->usw[j->usw_head + k].t_ms >= cfg->sweep_age_ms)) {
        take[k] = j->usw[j->usw_head + k];
        k++;
    }
    j->usw_head += k;
    j->usw_n -= k;
    j->usw_held += k;
    if (k) j->sweeps_inflight++;
    pthread_mutex_unlock(&j->mu);
    if (!k) return 0;
    for (i = 0; i < k && !rc; i++) {
        char p[PATH_CAP], parent[PATH_CAP];
        if (is_stopping(j)) {
            rc = -1;
            break;
        }
        if ((rc = sweep_one(j, &take[i])) != 0) break;
        ava1_apply_path(j, take[i].id, 0, p, sizeof p);
        parent_of(p, parent, sizeof parent);
        if ((ava1_apply_fault && ava1_apply_fault(j, AVA1_HOOK_LOG_ALLOC, AVA1_LOG_ALLOC_SWEEP)) ||
            !(d[nd].dir = strdup(parent))) {
            rc = ENOMEM; /* its folder would go unsynced */
            break;
        }
        d[nd++].id = take[i].id;
        ids[i] = take[i].id;
    }
    if (!rc && nd) {
        qsort(d, nd, sizeof *d, dirent_cmp);
        for (i = 0; i < nd && !rc; i++)
            if (!i || strcmp(d[i].dir, d[i - 1].dir) != 0) rc = sync_dir(d[i].dir);
    }
    for (i = 0; i < nd; i++) free(d[i].dir);
    if (!rc && cfg->crash_at == AVA1_CRASH_MID_SWEEP) {
        ava1_apply_crash(j);
        rc = -1;
    }
    if (!rc) { /* the sweep record: runs of the (sorted) ids */
        uint8_t fb[SWEEP_BATCH * 16u + 16u], body[SWEEP_BATCH * 16u + 64u];
        ava1_w_t fw, w;
        ava1_jnl_sweep_t sw;
        ava1_file_run_t run;
        uint32_t nr = 0;
        qsort(ids, k, sizeof ids[0], u32cmp);
        ava1_w_init(&fw, fb, sizeof fb);
        for (i = 0; i < k; i++) {
            if (nr && run.first + run.count == ids[i]) {
                run.count++;
                continue;
            }
            if (nr) (void)ava1_file_run_append(&fw, &run);
            run.first = ids[i];
            run.count = 1;
            nr++;
        }
        if (nr) (void)ava1_file_run_append(&fw, &run);
        memset(&sw, 0, sizeof sw);
        sw.files = fb;
        sw.files_len = (uint32_t)fw.len;
        ava1_w_init(&w, body, sizeof body);
        if (ava1_jnl_sweep_encode(&sw, &w) != 0 || ava1_apply_jnl_append(j, AVA1_JNL_SWEEP, body, w.len) != 0) rc = EIO;
        else HOOK(j, AVA1_HOOK_SWEPT, UINT32_MAX);
    }
    if (!rc && cfg->crash_at == AVA1_CRASH_AFTER_SWEEP) {
        ava1_apply_crash(j);
        rc = -1;
    }
    pthread_mutex_lock(&j->mu);
    if (!rc) {
        for (i = 0; i < k; i++) pack_unref_locked(j, take[i].seg, take[i].len);
        j->unswept_n -= k;
        j->usw_held -= k;
        if (j->sweep_err) fprintf(stderr, "[ava1] job %02x%02x%02x%02x: sweeping works again\n", j->id[0], j->id[1], j->id[2], j->id[3]);
        j->sweep_fail_n = 0;
        j->sweep_err = 0;
        j->sweep_msg[0] = 0;
        ub_exclude_locked(j, 0);
    } else if (!j->stopping) {
        /* A failed sweep loses nothing: the files go back to the front of the queue and are tried again
         * after a backoff. After SWEEP_FAIL_MAX in a row the error is sticky (Status reports it) and a job
         * that is still running fails; an ended job keeps retrying. */
        usw_push_front_locked(j, take, k);
        if (ava1_mono_ms() >= j->sweep_retry_ms) { /* else another thread's sweep has just met the same */
            j->sweep_fail_n++;
            j->sweep_retry_ms = ava1_mono_ms() + (100u << (j->sweep_fail_n < 6 ? j->sweep_fail_n - 1 : 5));
        }
        if (j->sweep_fail_n >= SWEEP_FAIL_MAX && rc > 0) {
            int first = !j->sweep_err;
            j->sweep_err = rc;
            ub_exclude_locked(j, 1); /* its bytes stop counting against the other jobs' cap */
            snprintf(j->sweep_msg, sizeof j->sweep_msg, "making files durable on the console failed: %s", strerror(rc));
            if (first)
                fprintf(stderr, "[ava1] job %02x%02x%02x%02x: %s\n", j->id[0], j->id[1], j->id[2], j->id[3], j->sweep_msg);
        }
    }
    j->sweeps_inflight--;
    pthread_cond_broadcast(&j->cv);
    pthread_mutex_unlock(&j->mu);
    if (rc > 0 && j->sweep_fail_n >= SWEEP_FAIL_MAX && !j->finished) worker_fail(j, AVA1_ERR_IO, "making files durable failed", rc);
    return rc ? -(rc > 0 ? rc : EINTR) : (int)k;
}

static void sweep_stripe(ava1_job_t *j, void *arg, uint32_t s) {
    int *err = arg, n = 1;
    (void)s;
    while (n > 0 && !is_stopping(j) && !__atomic_load_n(err, __ATOMIC_RELAXED)) {
        if ((n = sweep_step(j, 1)) > 0) ava1_job_worked(j);
    }
    if (n < 0) __atomic_store_n(err, -n, __ATOMIC_RELAXED);
}

/* sweep_step for all there is, by every worker at once: a drive syncs files side by side faster than one after the other.
 * Before the workers run (a recovery) it is a single step. */
static int sweep_many(ava1_job_t *j) {
    int err = 0;
    uint32_t n;
    pthread_mutex_lock(&j->mu);
    n = (j->usw_n + SWEEP_BATCH - 1) / SWEEP_BATCH;
    if (n > j->nworkers) n = j->nworkers;
    pthread_mutex_unlock(&j->mu);
    if (n < 2) return sweep_step(j, 1);
    if (ava1_apply_parallel(j, sweep_stripe, &err, n) != 0) return -EINTR;
    return err ? -err : 1;
}

/* Every logged file durable in place before this returns (0), or an errno; EINTR when the job is
 * stopping (the caller must not fail or journal anything then). A failing sweep is tried again a few
 * times, with a backoff, before it gives up. `unswept_n` is the truth: the queue can look empty while a
 * failed sweep's files are still counted. */
int ava1_pack_drain(ava1_job_t *j) {
    uint32_t fails = 0;
    for (;;) {
        uint32_t left, queued, inflight;
        int n = sweep_many(j);
        if (n < 0) {
            if (n == -EINTR || is_stopping(j)) return EINTR;
            if (++fails >= SWEEP_FAIL_MAX) return -n;
            { /* the backoff, in slices a data-layer stop can cut (recovery drains run on a background thread) */
                uint32_t ms = 50u << (fails - 1);
                while (ms && ava1_data_running()) {
                    uint32_t step = ms < 20u ? ms : 20u;
                    ava1_platform_sleep_ms(step);
                    ms -= step;
                }
                if (!ava1_data_running()) return EINTR;
            }
            continue;
        }
        pthread_mutex_lock(&j->mu);
        left = j->unswept_n;
        queued = j->usw_n;
        inflight = j->sweeps_inflight;
        pthread_mutex_unlock(&j->mu);
        if (n > 0) ava1_job_worked(j);
        if (!left) return 0;
        if (n == 0) {
            if (!queued && !inflight) return EIO; /* counted files nobody holds: never say "settled" */
            ava1_platform_sleep_ms(2); /* another thread's sweep is finishing */
        }
    }
}

/* Deletes every pack file in the job directory and forgets the segment table (caller: nothing is
 * unswept any more). */
static void pack_forget_all(ava1_job_t *j) {
    char path[PATH_CAP];
    uint32_t i;
    pthread_mutex_lock(&j->mu);
    for (i = 0; i < j->npsegs; i++) {
        if (j->psegs[i].fd >= 0) close(j->psegs[i].fd);
        j->psegs[i].fd = -1;
        if (!j->psegs[i].removed) {
            pack_path(j, i, path, sizeof path);
            (void)unlink(path);
            j->psegs[i].removed = 1;
        }
    }
    j->npsegs = 0;
    ub_delta_locked(j, -(int64_t)j->unswept_bytes);
    pthread_mutex_unlock(&j->mu);
}

/* Why a record could not be written back to its place: something else stands there (the user put a folder
 * where the file was), so the record is of no use, or a failure that may pass (a full or read-only drive, no
 * descriptors), after which the log is still the only copy. */
static int place_is_gone(int err) {
    return err == ENOTDIR || err == EISDIR || err == ELOOP || err == EMLINK || err == ENAMETOOLONG || err == EEXIST; /* EMLINK: a link, on FreeBSD */
}

/* Deletes the log files this job does not use: what a crashed run left holds nothing journaled. */
static void packs_unnamed(ava1_job_t *j) {
    DIR *dp = opendir(j->dir);
    struct dirent *de;
    while (dp && (de = readdir(dp)) != NULL) {
        char p[PATH_CAP];
        uint32_t k;
        int ours = 0;
        if (strncmp(de->d_name, "pack.", 5) != 0) continue;
        snprintf(p, sizeof p, "%s/%s", j->dir, de->d_name);
        for (k = 0; k < j->npsegs && !ours; k++) {
            char q[PATH_CAP];
            if (j->psegs[k].removed) continue;
            pack_path(j, k, q, sizeof q);
            ours = strcmp(p, q) == 0;
        }
        if (!ours) (void)unlink(p);
    }
    if (dp) closedir(dp);
}

/* The folder they were in was deleted, so nobody waits for these files: the journal says that they are settled, and the log goes.
 * (Should the job go on, it finds them missing, and asks for them.) */
static int all_swept(ava1_job_t *j, const ava1_bits_t *b) {
    const size_t cap = 12u * (size_t)j->m.n + 16u;
    uint8_t *runs = malloc(cap), *body = malloc(cap + 64u);
    ava1_jnl_sweep_t s;
    ava1_w_t rw, w;
    int rc = -1;
    memset(&s, 0, sizeof s);
    if (runs && body) {
        ava1_w_init(&rw, runs, cap);
        ava1_w_init(&w, body, cap + 64u);
        if (ava1_bits_append_runs(b, &rw) == 0) {
            s.files = runs;
            s.files_len = (uint32_t)rw.len;
            if (ava1_jnl_sweep_encode(&s, &w) == 0) rc = ava1_apply_jnl_append(j, AVA1_JNL_SWEEP, body, w.len) == 0 ? 0 : -1;
        }
    }
    free(runs);
    free(body);
    if (rc == 0) packs_unnamed(j);
    return rc;
}

int ava1_pack_recover(ava1_job_t *j, const ava1_bits_t *unswept, const ava1_pack_ref_t *refs, uint32_t nrefs, int for_sender) {
    uint32_t i, r, nfound = 0, nlost = 0;
    ava1_bits_t found;
    int rc = 0, many;
    if (!ava1_bits_count(unswept)) {
        packs_unnamed(j);
        return 0;
    }
    {
        /* The folder of the files is not there: its drive is not plugged in (yet), or somebody deleted it. The log keeps
         * them meanwhile. A sender that has come back with them sends them again instead: nothing is then written from
         * the log to where the drive would be. */
        char dir[PATH_CAP];
        struct stat st;
        into_folder(j, dir, sizeof dir);
        if (stat(dir, &st) != 0) {
            const int gone = errno == ENOENT || errno == ENOTDIR;
            fprintf(stderr, "[ava1] job %02x%02x%02x%02x: the folder of %u logged files is not there: %s\n", j->id[0], j->id[1],
                    j->id[2], j->id[3], (unsigned)ava1_bits_count(unswept), strerror(errno));
            if (gone && j->tree_deleted) return all_swept(j, unswept);
            if (!gone || !for_sender) return -1;
            nrefs = 0;
        } else {
            ava1_apply_settled_in(j);
        }
    }
    if (ava1_bits_init(&found, j->m.n) != 0) return -1;
    for (r = 0; r < nrefs && !rc; r++) {
        char path[PATH_CAP];
        struct stat st;
        int fd;
        uint64_t pos = refs[r].offset, end = refs[r].offset + refs[r].len;
        uint32_t seg = refs[r].segment;
        pack_path(j, seg, path, sizeof path);
        fd = open(path, O_RDONLY | O_NOFOLLOW);
        if (fd < 0 && errno == ENOENT) continue; /* a missing segment fails every file it held */
        if (fd < 0 || fstat(fd, &st) != 0) { /* it is there and cannot be read now: nothing is given up */
            if (fd >= 0) close(fd);
            rc = -1;
            break;
        }
        if (end > (uint64_t)st.st_size) end = (uint64_t)st.st_size;
        pthread_mutex_lock(&j->mu);
        if (psegs_reserve_locked(j, seg + 1) != 0) {
            pthread_mutex_unlock(&j->mu);
            close(fd);
            rc = -1;
            break;
        }
        if (j->psegs[seg].removed) {
            j->psegs[seg].fd = fd;
            j->psegs[seg].removed = 0; /* still closed: new records go to a new one, and this one goes when it is swept */
            j->psegs[seg].tail = (uint64_t)st.st_size;
            fd = -1;
        }
        pthread_mutex_unlock(&j->mu);
        if (fd >= 0) close(fd); /* the segment was already opened by an earlier ref */
        while (pos + 9 <= end) {
            uint8_t hdr[4], *buf = NULL;
            ava1_bundle_record_t rec;
            uint32_t body;
            int fd2, e, bad = 0;
            ssize_t got;
            pthread_mutex_lock(&j->mu);
            fd2 = j->psegs[seg].fd;
            pthread_mutex_unlock(&j->mu);
            if (fd2 < 0) break;
            if (is_stopping(j)) { /* its sender has come back and takes it over (ava1_recv_open) */
                rc = -1;
                break;
            }
            do got = pread(fd2, hdr, 4, (off_t)pos);
            while (got < 0 && errno == EINTR);
            if (got < 0) e = errno;
            else e = ava1_apply_fault ? ava1_apply_fault(j, AVA1_HOOK_RECOVER_READ, UINT32_MAX) : 0;
            if (e) { /* it is there and cannot be read now: nothing is given up */
                fprintf(stderr, "[ava1] job %02x%02x%02x%02x: the log cannot be read yet: %s\n", j->id[0], j->id[1], j->id[2],
                        j->id[3], strerror(e));
                rc = -1;
                break;
            }
            if (got != 4) break;
            body = get32le(hdr);
            if (body < 1 || body > PACK_REC_MAX || pos + 8u + body > end) break;
            if ((e = pack_read(j, seg, pos, body + 8u, &buf, &rec, &bad)) != 0) {
                if (!bad) rc = -1; /* out of memory, or a read error: the record may still be whole */
                break; /* the torn tail ends the range */
            }
            if (rec.file_id < j->m.n && ava1_bits_get(unswept, rec.file_id) && !ava1_bits_get(&found, rec.file_id)) {
                uint8_t h[32];
                ava1_b3_hash(rec.data, rec.data_len, h);
                if (memcmp(h, rec.root, 32) == 0 && rec.data_len == j->m.e[rec.file_id].size) {
                    char fp[PATH_CAP];
                    ava1_usw_t u;
                    ava1_apply_path(j, rec.file_id, 0, fp, sizeof fp);
                    /* The sender waits for its JobOpenAck: that the log has the file is enough for now. The sweep looks
                     * at the file itself, with every worker, before the sender gets its map (ava1_recv.c, answer). */
                    if (!for_sender && !small_matches(fp, rec.data_len, rec.root)) {
                        struct stat fs;
                        int seen = lstat(fp, &fs) == 0;
                        /* changed by someone else since: theirs stays (the sweep syncs it as it is) */
                        if (!seen && ava1_try_later(errno)) e = errno; /* not to be written over unseen */
                        else if (seen && S_ISREG(fs.st_mode) && changed_since_logged(j, seg, &fs, j->m.e[rec.file_id].mtime)) e = 0;
                        else e = write_small(j, &j->m.e[rec.file_id], rec.file_id, &rec);
                        if (e != 0) {
                            free(buf);
                            pos += 8u + body;
                            if (place_is_gone(e)) continue; /* left to the reset below */
                            fprintf(stderr, "[ava1] job %02x%02x%02x%02x: a logged file cannot be made again yet: %s\n",
                                    j->id[0], j->id[1], j->id[2], j->id[3], strerror(e));
                            rc = -1; /* the log keeps it; a later recovery tries again */
                            break;
                        }
                    }
                    ava1_bits_set(&found, rec.file_id);
                    nfound++;
                    u.id = rec.file_id;
                    u.seg = seg;
                    u.off = pos;
                    u.len = body + 8u;
                    u.t_ms = 0;
                    u.ino = 0;
                    u.ct_s = u.ct_ns = u.mt_s = 0;
                    pthread_mutex_lock(&j->mu);
                    if (usw_reserve_locked(j, 1) == 0) {
                        j->usw[j->usw_head + j->usw_n++] = u;
                        j->psegs[seg].nusw++;
                        j->unswept_n++;
                        ub_delta_locked(j, (int64_t)u.len);
                    } else {
                        rc = -1;
                    }
                    pthread_mutex_unlock(&j->mu);
                }
            }
            free(buf);
            pos += 8u + body;
        }
    }
    /* A file whose record cannot be found or read is not done: forget it, it is sent again. Many at once in a new journal, as a
     * record each would be synced each. */
    many = ava1_bits_count(unswept) - nfound > 16u;
    for (i = 0; i < j->m.n && !rc; i++) {
        ava1_jnl_reset_t x;
        uint8_t b[16];
        ava1_w_t w;
        if (!ava1_bits_get(unswept, i) || ava1_bits_get(&found, i)) continue;
        x.file_id = i;
        ava1_w_init(&w, b, sizeof b);
        if (!many && (ava1_jnl_reset_encode(&x, &w) != 0 || ava1_apply_jnl_append(j, AVA1_JNL_RESET, b, w.len) != 0)) {
            rc = -1;
        } else {
            ava1_bits_clear(&j->done, i);
            nlost++;
        }
    }
    if (many && !rc && ava1_apply_compact(j) != 0) rc = -1;
    ava1_bits_free(&found);
    if (nlost) j->replay_done = 0; /* a journaled Done(OK) no longer holds: these files are asked for again */
    if (!rc && !for_sender && ava1_pack_drain(j) != 0) rc = -1;
    if (!rc) {
        if (!for_sender) pack_forget_all(j);
        packs_unnamed(j);
    }
    fprintf(stderr, "[ava1] job %02x%02x%02x%02x: %s %u logged files, %u lost (resent)%s\n", j->id[0], j->id[1], j->id[2],
            j->id[3], for_sender ? "took up" : "recovered", nfound, nlost, rc ? "; recovery failed" : "");
    return rc;
}

/* Syncs, once each, the directories that gained an entry in this batch: the small files'
 * (every one was just created or truncated) and the part files opened for the first time.
 * 0, an errno, or -1 when the job is stopping. */
static int sync_new_dirs(ava1_job_t *j, const uint32_t *small, uint32_t n_small, const uint32_t *large,
                         uint32_t n_large) {
    ava1_dirent_t *d = calloc((size_t)n_small + n_large + 1, sizeof *d);
    char p[PATH_CAP], parent[PATH_CAP];
    uint32_t i, n = 0;
    int rc = 0;
    if (!d) return ENOMEM;
    for (i = 0; i < n_small + n_large && !rc; i++) {
        uint32_t id = i < n_small ? small[i] : large[i - n_small];
        ava1_apply_path(j, id, i >= n_small, p, sizeof p);
        if (!p[0]) continue; /* its write failed already */
        parent_of(p, parent, sizeof parent);
        if (!(d[n].dir = strdup(parent))) rc = ENOMEM;
        else d[n++].id = id;
    }
    if (rc) {
        for (i = 0; i < n; i++) free(d[i].dir);
    } else {
        rc = ava1_sync_dirset(j, d, n, AVA1_HOOK_BATCH_DIR_SYNCED);
    }
    free(d);
    return rc;
}

/* Review 003 §6: after a batch's data fsync took `data_ms`, would the sender have run dry? The
 * intake rate is measured over the time data was flowing (from the end of the last batch to the
 * start of this one; the sender is parked on credit while an fsync runs, so including that would
 * understate it). When the fsync takes longer than the credit window holds data at that rate,
 * the job switches, for good, to an fsync after every chunk. */
static void slow_drive_check(ava1_job_t *j, uint64_t bytes, uint64_t flow_ms, uint64_t data_ms) {
    uint64_t credit, window_ms;
    if (__atomic_load_n(&j->perchunk, __ATOMIC_RELAXED) || bytes < (1ull << 20) || flow_ms < 50 || data_ms < 200) return;
    pthread_mutex_lock(&j->mu);
    credit = j->credit;
    pthread_mutex_unlock(&j->mu);
    if (!credit) return;
    window_ms = credit / (bytes / flow_ms ? bytes / flow_ms : 1u); /* bytes per ms */
    if (data_ms <= window_ms) return;
    if (__atomic_exchange_n(&j->perchunk, 1, __ATOMIC_RELAXED)) return;
    fprintf(stderr,
            "[ava1] job %02x%02x%02x%02x: slow drive: a batch fsync took %llu ms for %llu MiB, the %llu MiB window holds "
            "%llu ms at the current rate; fsync per chunk from now on\n",
            j->id[0], j->id[1], j->id[2], j->id[3], (unsigned long long)data_ms, (unsigned long long)(bytes >> 20),
            (unsigned long long)(credit >> 20), (unsigned long long)window_ms);
}

/* A pack fsync that needed a retry may have succeeded on pages the kernel dropped: every record of the
 * batch is read back and its CRC and BLAKE3 root checked (replacing reread_small for logged files). */
static int reread_pack_batch(ava1_job_t *j, const uint32_t *ids, const ava1_ploc_t *loc, const uint8_t (*roots)[32],
                             uint32_t n) {
    uint32_t i;
    for (i = 0; i < n; i++) {
        ava1_bundle_record_t r;
        uint8_t *buf = NULL, h[32];
        int rc;
        if (!loc[i].len) continue;
        if ((rc = pack_read(j, loc[i].seg, loc[i].off, loc[i].len, &buf, &r, NULL)) != 0) return rc;
        ava1_b3_hash(r.data, r.data_len, h);
        rc = (r.file_id != ids[i] || memcmp(h, roots[i], 32) != 0) ? EIO : 0;
        free(buf);
        if (rc) return rc;
    }
    return 0;
}

/* Appends one JnlBatch: small-file runs, large-file ranges and roots, and for a logged batch the pack range
 * (`pack_len` != 0) of its records. 0, or nonzero when it could not be journaled. */
static int append_batch(ava1_job_t *j, const ava1_file_run_t *runs, uint32_t nr, const ava1_file_range_t *rg, uint32_t ng,
                        const ava1_root_item_t *roots, uint32_t nroots, uint32_t seg, uint64_t off, uint64_t pack_len) {
    size_t cap = 96u + 16u * nr + 32u * ng + 48u * nroots;
    ava1_w_t fw, rw, ow, w;
    uint8_t *fb = malloc(16u * nr + 8), *rb = malloc(32u * ng + 8), *ob = malloc(48u * nroots + 8), *body = malloc(cap);
    ava1_jnl_batch_t b;
    uint32_t i;
    int rc;
    if (!fb || !rb || !ob || !body) {
        free(fb);
        free(rb);
        free(ob);
        free(body);
        return ENOMEM;
    }
    ava1_w_init(&fw, fb, 16u * nr + 8);
    ava1_w_init(&rw, rb, 32u * ng + 8);
    ava1_w_init(&ow, ob, 48u * nroots + 8);
    for (i = 0; i < nr; i++) (void)ava1_file_run_append(&fw, &runs[i]);
    for (i = 0; i < ng; i++) (void)ava1_file_range_append(&rw, &rg[i]);
    for (i = 0; i < nroots; i++) (void)ava1_root_item_append(&ow, &roots[i]);
    memset(&b, 0, sizeof b);
    b.files = fb;
    b.files_len = (uint32_t)fw.len;
    b.ranges = rb;
    b.ranges_len = (uint32_t)rw.len;
    b.roots = ob;
    b.roots_len = (uint32_t)ow.len;
    if (pack_len) {
        b.has_pack_segment = b.has_pack_offset = b.has_pack_len = 1;
        b.pack_segment = seg;
        b.pack_offset = off;
        b.pack_len = pack_len;
    }
    ava1_w_init(&w, body, cap);
    rc = ava1_jnl_batch_encode(&b, &w) == 0 ? ava1_apply_jnl_append(j, AVA1_JNL_BATCH, body, w.len) : -EIO;
    free(fb);
    free(rb);
    free(ob);
    free(body);
    return -rc;
}

typedef struct {
    uint32_t seg, id;
    uint64_t off, len;
} lent_t;

static int lent_cmp(const void *a, const void *b) {
    const lent_t *x = a, *y = b;
    if (x->seg != y->seg) return x->seg < y->seg ? -1 : 1;
    return x->off < y->off ? -1 : x->off > y->off;
}

/* The durability chain (SPEC.md §12.6), in this order and no other: (1) data fsync, then
 * the directories that gained entries, (2) journal append + fsync, (3) state, then Durable. */
static void sync_batch(ava1_job_t *j) {
    const ava1_data_cfg_t *cfg = ava1_data_cfg();
    uint32_t *ids, n_small, i, nr = 0, ng = 0, nroots = 0, cap_g = 0, nlf = 0, nnew = 0;
    uint32_t *snap = NULL, nsnap = 0, k; /* the large files with work (lfl_snapshot) */
    uint8_t (*sroots)[32];
    uint8_t *retried = NULL;
    chk_t *chk = NULL;
    uint32_t nchk = 0;
    uint64_t u0 = mono_us(), u1 = 0, u2 = 0, u3 = 0;
    uint32_t nfiles;
    uint32_t *newlf = NULL; /* large files whose part file's directory entry is not yet synced */
    int *sfds, rc;
    ava1_file_run_t *runs = NULL;
    ava1_file_range_t *rg = NULL;
    ava1_root_item_t *roots = NULL;
    fdlist_t l;
    uint64_t t0 = ava1_mono_ms(), bytes_in = 0;
    ava1_ploc_t *ploc = NULL;       /* durable-by-log: where each pending small file's record is */
    uint32_t *fids = NULL, nfd = 0, npk = 0, pk_first = 0, ndirty, held;
    uint8_t (*froots)[32] = NULL;   /* the pending files that hold a descriptor (the per-file fsync path) */
    int logmode = 0;
    lent_t *lg = NULL;
    memset(&l, 0, sizeof l);
    pthread_mutex_lock(&j->mu);
    ids = j->pend_small;
    sfds = j->pend_fd;
    sroots = j->pend_root;
    ploc = j->pend_loc;
    n_small = nfiles = j->pend_n;
    j->pend_small = NULL;
    j->pend_fd = NULL;
    j->pend_root = NULL;
    j->pend_loc = NULL;
    j->pend_n = j->pend_cap = 0;
    if (n_small && (j->batch_ids = malloc((size_t)n_small * sizeof *ids)) != NULL) {
        memcpy(j->batch_ids, ids, (size_t)n_small * sizeof *ids); /* a copy: `ids` is sorted without j->mu */
        j->batch_n = n_small;
    }
    held = j->pend_n_fd; /* every pending fd holds a reservation; `nfd` is only set once the lists exist */
    j->pend_n_fd = 0;
    logmode = n_small && ploc && ploc[0].len;
    for (ndirty = 0, k = 0; k < j->npsegs; k++)
        if (j->psegs[k].dirty && !j->psegs[k].removed) ndirty++;
    bytes_in = j->bytes_received;
    snap = lfl_snapshot(j, &nsnap);
    if (nsnap == UINT32_MAX || (n_small && !j->batch_n)) {
        if (nsnap == UINT32_MAX) nsnap = 0;
        pthread_mutex_unlock(&j->mu);
        ava1_apply_fail(j, AVA1_ERR_IO, "out of memory in a sync batch", ENOMEM, 0);
        goto out;
    }
    for (k = 0; k < nsnap; k++) {
        ava1_lfile_t *lf = j->lf[snap[k]];
        if (lf->committed || lf->committing || lf->fd < 0) {
            ava1_rset_clear(&lf->written); /* a late duplicate's range: nothing left to sync */
        } else if (lf->written.n) {
            cap_g += (uint32_t)lf->written.n;
            nlf++;
        }
        if (lf->has_root && !lf->root_journaled) nroots++;
    }
    l.fds = malloc(((size_t)n_small + 2u * nlf + ndirty + 1u) * sizeof *l.fds);
    fids = malloc(((size_t)n_small + 1u) * sizeof *fids);
    froots = malloc(((size_t)n_small + 1u) * sizeof *froots);
    lg = malloc(((size_t)n_small + 1u) * sizeof *lg);
    rg = malloc(((size_t)cap_g + 1u) * sizeof *rg);
    roots = malloc(((size_t)nroots + 1u) * sizeof *roots);
    runs = malloc(((size_t)n_small + 1u) * sizeof *runs);
    newlf = malloc(((size_t)nlf + 1u) * sizeof *newlf);
    retried = calloc((size_t)n_small + 2u * nlf + ndirty + 1u, 1);
    chk = malloc(((size_t)nlf + 1u) * sizeof *chk);
    if (!l.fds || !rg || !roots || !runs || !newlf || !retried || !chk || !fids || !froots || !lg ||
        (ava1_apply_fault && ava1_apply_fault(j, AVA1_HOOK_BATCH_ALLOC, 0))) {
        pthread_mutex_unlock(&j->mu);
        ava1_apply_fail(j, AVA1_ERR_IO, "out of memory in a sync batch", ENOMEM, 0);
        goto out;
    }
    for (i = 0; i < n_small; i++) {
        if (sfds[i] < 0) continue; /* logged: no descriptor, its record is in the pack */
        l.fds[l.n++] = sfds[i];
        fids[nfd] = ids[i];
        memcpy(froots[nfd], sroots[i], 32);
        nfd++;
    }
    pk_first = l.n;
    for (k = 0; k < j->npsegs; k++) /* the pack segments written since the last batch: one fsync each */
        if (j->psegs[k].dirty && !j->psegs[k].removed) {
            j->psegs[k].dirty = 0;
            l.fds[l.n++] = j->psegs[k].fd;
            npk++;
        }
    nroots = 0;
    for (k = 0; k < nsnap; k++) {
        ava1_lfile_t *lf = j->lf[snap[k]];
        size_t r;
        i = snap[k];
        if (lf->written.n) {
            chk[nchk].id = i;
            chk[nchk].fd = lf->fd;
            chk[nchk].ob_fd = lf->ob_fd;
            chk[nchk].fd_idx = l.n;
            chk[nchk].ob_idx = lf->ob_fd >= 0 ? (int)l.n + 1 : -1;
            chk[nchk].rg_first = ng;
            chk[nchk].rg_n = (uint32_t)lf->written.n;
            nchk++;
            for (r = 0; r < lf->written.n; r++) {
                rg[ng].file_id = i;
                rg[ng].offset = lf->written.v[2 * r];
                rg[ng].len = lf->written.v[2 * r + 1] - lf->written.v[2 * r];
                ng++;
            }
            lf->batching = lf->written; /* moved: a damaged duplicate must still find them (groups_damaged) */
            memset(&lf->written, 0, sizeof lf->written);
            l.fds[l.n++] = lf->fd;
            if (lf->ob_fd >= 0) l.fds[l.n++] = lf->ob_fd;
            if (!lf->dir_synced) newlf[nnew++] = i;
        }
        if (lf->has_root && !lf->root_journaled) {
            roots[nroots].file_id = i;
            memcpy(roots[nroots].root, lf->root, 32);
            nroots++;
        }
    }
    j->roots_new = 0;
    j->unsynced_bytes = 0;
    lfl_prune(j, snap, nsnap);
    j->syncing = 1; /* the descriptors in `l` and `chk` are used without j->mu until the sync is done */
    u1 = mono_us();
    pthread_cond_broadcast(&j->cv); /* workers waiting for pend space */
    pthread_mutex_unlock(&j->mu);

    /* 1. data sync, spread over the workers */
    l.stripes = j->want_workers ? j->want_workers : 1;
    l.job = j;
    l.ids = fids;
    l.roots = (const uint8_t(*)[32])froots;
    l.retried = retried;
    l.n_small = nfd;
    /* A stop mid-sync: some data may be unsynced, so nothing is journaled or acknowledged. */
    if ((l.n && ava1_apply_parallel(j, sync_stripe, &l, l.stripes) != 0) || l.cut || is_stopping(j)) goto out;
    for (k = 0; k < nchk && !l.err; k++) {
        if (retried[chk[k].fd_idx] || (chk[k].ob_idx >= 0 && retried[chk[k].ob_idx]))
            l.err = reread_ranges(&chk[k], rg, j->m.e[chk[k].id].size);
    }
    for (k = 0; k < npk && !l.err; k++)
        if (retried[pk_first + k]) l.err = reread_pack_batch(j, ids, ploc, (const uint8_t(*)[32])sroots, n_small);
    if (l.err) {
        ava1_apply_fail(j, AVA1_ERR_IO, "fsync failed", l.err, 0);
        goto out;
    }
    for (k = 0; k < nchk; k++) date_hashes(j, &chk[k]);
    pthread_mutex_lock(&j->mu);
    j->syncing = 0; /* the descriptors are not needed any more: idle files may be closed again */
    pthread_cond_broadcast(&j->cv);
    pthread_mutex_unlock(&j->mu);
    HOOK(j, AVA1_HOOK_BATCH_SYNCED, UINT32_MAX);
    u2 = mono_us();
    slow_drive_check(j, bytes_in > j->rate_bytes0 ? bytes_in - j->rate_bytes0 : 0, t0 - j->last_batch_end_ms, (u2 - u1) / 1000u);
    if (cfg->crash_at == AVA1_CRASH_AFTER_DATA) {
        ava1_apply_crash(j);
        goto out;
    }
    /* A new file's bytes are durable, its name only once its directory is synced. */
    if ((rc = sync_new_dirs(j, fids, nfd, newlf, nnew)) != 0) {
        if (rc > 0) ava1_apply_fail(j, AVA1_ERR_IO, "syncing a folder failed", rc, 0);
        goto out; /* rc < 0: stopped */
    }
    u3 = mono_us();
    pthread_mutex_lock(&j->mu);
    for (i = 0; i < nnew; i++)
        if (j->lf[newlf[i]]) j->lf[newlf[i]]->dir_synced = 1;
    pthread_mutex_unlock(&j->mu);
    if (cfg->crash_at == AVA1_CRASH_AFTER_SYNC) {
        ava1_apply_crash(j);
        goto out;
    }

    /* 2. journal */
    if (n_small) {
        /* Sorted ids, with each logged file's record location kept beside its id: sorting `ids` alone left
         * `ploc` in arrival order, so the sweep queue and the per-segment journal ranges paired ids with other
         * files' records (the sweep's re-make used to read the wrong record and fail). */
        idloc_t *pr = ploc && logmode ? malloc((size_t)n_small * sizeof *pr) : NULL;
        if (pr) {
            for (i = 0; i < n_small; i++) {
                pr[i].id = ids[i];
                pr[i].loc = ploc[i];
            }
            qsort(pr, n_small, sizeof *pr, idloc_cmp);
            for (i = 0; i < n_small; i++) {
                ids[i] = pr[i].id;
                ploc[i] = pr[i].loc;
            }
            free(pr);
        } else if (ploc && logmode) {
            ava1_apply_fail(j, AVA1_ERR_IO, "out of memory in a sync batch", ENOMEM, 0);
            goto out;
        } else {
            qsort(ids, n_small, sizeof *ids, u32cmp);
        }
    }
    for (i = 0; i < n_small; i++) {
        if (nr && runs[nr - 1].first + runs[nr - 1].count == ids[i]) runs[nr - 1].count++;
        else if (!nr || runs[nr - 1].first + runs[nr - 1].count < ids[i]) {
            runs[nr].first = ids[i];
            runs[nr].count = 1;
            nr++;
        }
    }
    if (!logmode) {
        if ((rc = append_batch(j, runs, nr, rg, ng, roots, nroots, 0, 0, 0)) != 0) {
            ava1_apply_fail(j, AVA1_ERR_IO, "journal append failed", rc, 0);
            goto out;
        }
    } else {
        /* One JnlBatch per pack segment the batch's records sit in (one, unless a segment rolled):
         * the files of the group as runs plus the byte range of their records. The first also carries
         * the large files' ranges and roots. The pack was fsynced above, so these records are the
         * proof for I1 (SPEC.md §15.7). */
        uint32_t g0 = 0, first = 1;
        int room;
        pthread_mutex_lock(&j->mu); /* before the journal calls them done: only this thread adds to the queue */
        room = usw_reserve_locked(j, n_small);
        pthread_mutex_unlock(&j->mu);
        if (room != 0) {
            ava1_apply_fail(j, AVA1_ERR_IO, "out of memory in a sync batch", ENOMEM, 0);
            goto out;
        }
        ava1_file_run_t *gr = malloc(((size_t)n_small + 1u) * sizeof *gr);
        uint32_t *gids = malloc(((size_t)n_small + 1u) * sizeof *gids);
        if (!gr || !gids) {
            free(gr);
            free(gids);
            ava1_apply_fail(j, AVA1_ERR_IO, "out of memory in a sync batch", ENOMEM, 0);
            goto out;
        }
        for (i = 0; i < n_small; i++) {
            lg[i].seg = ploc[i].seg;
            lg[i].off = ploc[i].off;
            lg[i].len = ploc[i].len;
            lg[i].id = ids[i];
        }
        qsort(lg, n_small, sizeof *lg, lent_cmp);
        while (g0 < n_small) {
            uint32_t g1 = g0, ngr = 0, ng_ids = 0;
            uint64_t lo = lg[g0].off, hi = 0;
            int e;
            while (g1 < n_small && lg[g1].seg == lg[g0].seg) {
                gids[ng_ids++] = lg[g1].id;
                if (lg[g1].off + lg[g1].len > hi) hi = lg[g1].off + lg[g1].len;
                g1++;
            }
            qsort(gids, ng_ids, sizeof *gids, u32cmp);
            for (i = 0; i < ng_ids; i++) {
                if (ngr && gr[ngr - 1].first + gr[ngr - 1].count == gids[i]) gr[ngr - 1].count++;
                else {
                    gr[ngr].first = gids[i];
                    gr[ngr].count = 1;
                    ngr++;
                }
            }
            e = append_batch(j, gr, ngr, first ? rg : NULL, first ? ng : 0, first ? roots : NULL, first ? nroots : 0,
                             lg[g0].seg, lo, hi - lo);
            first = 0;
            if (e != 0) {
                free(gr);
                free(gids);
                ava1_apply_fail(j, AVA1_ERR_IO, "journal append failed", e, 0);
                goto out;
            }
            g0 = g1;
        }
        free(gr);
        free(gids);
    }
    HOOK(j, AVA1_HOOK_BATCH_JOURNALED, UINT32_MAX);
    if (cfg->crash_at == AVA1_CRASH_AFTER_JOURNAL) {
        ava1_apply_crash(j);
        goto out;
    }

    /* 3. state, then Durable */
    pthread_mutex_lock(&j->mu);
    for (i = 0; i < n_small; i++) {
        if (!ava1_bits_get(&j->done, ids[i])) {
            ava1_bits_set(&j->done, ids[i]);
            j->files_done++;
            name_settled_locked(j, 0);
            j->bytes_durable += j->m.e[ids[i]].size;
        }
        if (logmode) { /* done, but only durable through the log until the sweep reaches it */
            ava1_usw_t u;
            u.id = ids[i];
            u.seg = ploc[i].seg;
            u.off = ploc[i].off;
            u.len = ploc[i].len;
            u.ino = ploc[i].ino;
            u.ct_s = ploc[i].ct_s;
            u.ct_ns = ploc[i].ct_ns;
            u.mt_s = ploc[i].mt_s;
            u.t_ms = ava1_mono_ms();
            j->usw[j->usw_head + j->usw_n++] = u; /* its room was reserved before the journal */
            j->unswept_n++;
        }
    }
    for (i = 0; i < ng; i++) {
        ava1_lfile_t *lf = j->lf[rg[i].file_id];
        if (!lf) continue;
        /* Durable before and written again: a duplicate whose write was recorded while the batch that first
         * made these bytes durable was still running (write_chunk saw nothing durable there yet, so it voided
         * nothing). What was read back of them since read the duplicate's bytes before this batch synced
         * them: it counts for nothing, nor does a read-back of the file in flight (see "read-back"). */
        if (ava1_rset_overlaps(&lf->durable, rg[i].offset, rg[i].offset + rg[i].len)) {
            if (ava1_rset_remove(&lf->rb_done, rg[i].offset, rg[i].offset + rg[i].len) < 0) ava1_rset_clear(&lf->rb_done);
            lf->rb_gen++;
        }
        j->bytes_durable -= ava1_rset_covered(&lf->durable); /* a duplicate's bytes are counted already */
        if (ava1_rset_add(&lf->durable, rg[i].offset, rg[i].offset + rg[i].len) != 0 && !j->finished && !j->final_status) {
            j->final_status = AVA1_ERR_IO; /* the journal has it: a resume goes on from there */
            snprintf(j->message, sizeof j->message, "out of memory");
        }
        j->bytes_durable += ava1_rset_covered(&lf->durable);
        /* JF_READBACK: durable now, so the live read-back may take them (out of memory: the commit does). */
        if (j->readback && groups_of(j->m.e[rg[i].file_id].size) >= 2 && !lf->committed && !lf->committing &&
            ava1_rset_add(&lf->rb_todo, rg[i].offset, rg[i].offset + rg[i].len) == 0)
            __atomic_add_fetch(&j->rb_todo_ranges, 1, __ATOMIC_RELAXED);
    }
    for (i = 0; i < nroots; i++)
        if (j->lf[roots[i].file_id] && memcmp(j->lf[roots[i].file_id]->root, roots[i].root, 32) == 0)
            j->lf[roots[i].file_id]->root_journaled = 1;
    pthread_mutex_unlock(&j->mu);
    for (i = 0; i < n_small; i++)
        if (sfds[i] >= 0) close(sfds[i]);
    ava1_pend_release(held);
    held = 0;
    nfd = 0;
    n_small = 0;
    if (nr || ng) emit_durable(j, runs, nr, rg, ng);
    {
        uint64_t u4 = mono_us();
        j->st_batches++;
        j->st_files += nfiles;
        j->st_scan_us += u1 - u0;
        j->st_data_us += u2 - u1;
        j->st_dirs_us += u3 - u2;
        j->st_jnl_us += u4 - u3;
        j->tot_batches++;
        j->tot_files += nfiles;
        j->tot_scan_us += u1 - u0;
        j->tot_data_us += u2 - u1;
        j->tot_dirs_us += u3 - u2;
        j->tot_jnl_us += u4 - u3;
    }
    if (ava1_jnl_len(&j->jnl) > ava1_jnl_limit(&j->jnl)) {
        uint64_t c0 = mono_us();
        /* It is not made while a sweep runs, and tried again after the next batch. Past twice the limit it waits for
         * them: they are running, all of them. Never for commits, which may still be in the queue behind files that
         * wait for this thread's next batch, or read a file back for minutes: with the many files that make a journal
         * that long, the job stood still for good. */
        if (ava1_jnl_len(&j->jnl) > 2u * ava1_jnl_limit(&j->jnl)) {
            pthread_mutex_lock(&j->mu);
            while (j->sweeps_inflight && !j->stopping) pthread_cond_wait(&j->cv, &j->mu);
            pthread_mutex_unlock(&j->mu);
        }
        (void)ava1_apply_compact(j);
        j->st_compact_us += mono_us() - c0;
        j->st_compacts++;
    }
    pthread_mutex_lock(&j->mu);
    j->rate_bytes0 = j->bytes_received;
    pthread_mutex_unlock(&j->mu);
    j->last_batch_end_ms = ava1_mono_ms();
    {
        uint64_t dt = ava1_mono_ms() - t0;
        if (dt > 1500 && j->batch_max > 16) j->batch_max /= 2;
        /* past AVA1_PEND_MAX the count trigger could never fire: pend_add caps there */
        else if (dt < 500 && j->batch_max < AVA1_PEND_MAX) j->batch_max *= 2;
    }
out:
    pthread_mutex_lock(&j->mu);
    j->syncing = 0;
    for (k = 0; k < nchk; k++)
        if (j->lf[chk[k].id]) ava1_rset_clear(&j->lf[chk[k].id]->batching);
    free(j->batch_ids); /* done by now, or the job ended or is stopping */
    j->batch_ids = NULL;
    j->batch_n = 0;
    pthread_mutex_unlock(&j->mu);
    for (i = 0; i < n_small; i++)
        if (sfds[i] >= 0) close(sfds[i]);
    ava1_pend_release(held); /* an early `goto out` leaves nfd at 0 with the reservations still taken */
    free(ploc);
    free(fids);
    free(froots);
    free(lg);
    free(snap);
    free(ids);
    free(sfds);
    free(sroots);
    free(retried);
    free(chk);
    free(l.fds);
    free(rg);
    free(roots);
    free(runs);
    free(newlf);
}

int ava1_apply_compact(ava1_job_t *j) {
    ava1_jnl_open_t o;
    ava1_jnl_snapshot_t s;
    ava1_w_t ow, fw, rw, tw, sw;
    size_t nr = 0, cap;
    uint32_t *snap, nsnap, k, *uids;
    uint8_t ob[1200], *fb, *rb, *tb, *sb, *ub, *sg;
    size_t extra;
    int rc = -1;
    memset(&o, 0, sizeof o);
    memcpy(o.job_id, j->id, 16);
    memcpy(o.manifest_hash, j->manifest_hash, 32);
    o.kind = j->kind;
    o.flags = j->flags;
    o.staged = (uint8_t)((j->staged ? 1 : 0) | (j->dest_held ? AVA1_STAGED_HELD : 0));
    o.root = (const uint8_t *)j->root;
    o.root_len = (uint16_t)strlen(j->root);
    {
        /* The opener's key goes along (job.parked, SPEC.md §7.1.2): the session's, or for a job recovery
         * reopened under the all-zero key, the one its journal named. */
        static const uint8_t zero[32];
        if (memcmp(j->owner, zero, 32) != 0) {
            pthread_mutex_lock(&j->mu); /* job.parked looks at it meanwhile */
            memcpy(j->jnl_owner, j->owner, 32);
            j->has_jnl_owner = 1;
            pthread_mutex_unlock(&j->mu);
        }
        if (j->has_jnl_owner) {
            o.has_owner = 1;
            memcpy(o.owner, j->jnl_owner, 32);
        }
    }
    ava1_w_init(&ow, ob, sizeof ob);
    if (ava1_jnl_open_encode(&o, &ow) != 0) return -1;
    pthread_mutex_lock(&j->jnl_mu); /* no append races the rewrite; lock order jnl_mu, mu */
    pthread_mutex_lock(&j->mu);
    if (j->sweeps_inflight) { /* the files a sweep took are in no list: try again after the batch. (A commit's or a
                               * reset's record and the state it stands for are one step under jnl_mu.) */
        pthread_mutex_unlock(&j->mu);
        pthread_mutex_unlock(&j->jnl_mu);
        return -1;
    }
    snap = lfl_snapshot(j, &nsnap);
    if (nsnap == UINT32_MAX) { /* out of memory: keep the longer journal, it is still whole */
        pthread_mutex_unlock(&j->mu);
        pthread_mutex_unlock(&j->jnl_mu);
        return -1;
    }
    for (k = 0; k < nsnap; k++) nr += j->lf[snap[k]]->durable.n + 1;
    cap = 16u * (size_t)j->m.n + 8;
    fb = malloc(cap);
    rb = malloc(32u * nr + 8);
    tb = malloc(48u * (size_t)j->m.n + 8);
    extra = 24u * (size_t)j->usw_n + 64u * (size_t)j->npsegs + 64u;
    sb = malloc(cap + 32u * nr + 48u * (size_t)j->m.n + 64 + extra);
    ub = malloc(24u * (size_t)j->usw_n + 16u);
    sg = malloc(64u * (size_t)j->npsegs + 16u);
    uids = ava1_apply_fault && ava1_apply_fault(j, AVA1_HOOK_LOG_ALLOC, AVA1_LOG_ALLOC_COMPACT)
               ? NULL
               : malloc(((size_t)j->usw_n + 1u) * sizeof *uids);
    /* All of it or nothing: a snapshot without the files only the log holds would lose them. */
    if (fb && rb && tb && sb && ub && sg && uids) {
        ava1_w_init(&fw, fb, cap);
        ava1_w_init(&rw, rb, 32u * nr + 8);
        ava1_w_init(&tw, tb, 48u * (size_t)j->m.n + 8);
        (void)ava1_bits_append_runs(&j->done, &fw);
        for (k = 0; k < nsnap; k++) {
            uint32_t i = snap[k];
            ava1_lfile_t *lf = j->lf[i];
            size_t r;
            if (ava1_bits_get(&j->done, i)) continue;
            for (r = 0; r < lf->durable.n; r++) {
                ava1_file_range_t g;
                g.file_id = i;
                g.offset = lf->durable.v[2 * r];
                g.len = lf->durable.v[2 * r + 1] - g.offset;
                (void)ava1_file_range_append(&rw, &g);
            }
            if (lf->has_root && lf->root_journaled) {
                ava1_root_item_t r;
                r.file_id = i;
                memcpy(r.root, lf->root, 32);
                (void)ava1_root_item_append(&tw, &r);
            }
        }
        /* the files done but not yet swept, and where their records are (SPEC.md §15.7) */
        memset(&s, 0, sizeof s);
        if (j->usw_n) {
            ava1_w_t uw, pw;
            uint32_t n, nrun = 0, sidx;
            ava1_file_run_t run = { 0, 0 };
            for (n = 0; n < j->usw_n; n++) uids[n] = j->usw[j->usw_head + n].id;
            qsort(uids, j->usw_n, sizeof *uids, u32cmp);
            ava1_w_init(&uw, ub, 24u * (size_t)j->usw_n + 16u);
            for (n = 0; n < j->usw_n; n++) {
                if (nrun && run.first + run.count == uids[n]) {
                    run.count++;
                    continue;
                }
                if (nrun) (void)ava1_file_run_append(&uw, &run);
                run.first = uids[n];
                run.count = 1;
                nrun++;
            }
            if (nrun) (void)ava1_file_run_append(&uw, &run);
            s.has_unswept = 1;
            s.unswept = ub;
            s.unswept_len = (uint32_t)uw.len;
            ava1_w_init(&pw, sg, 64u * (size_t)j->npsegs + 16u);
            for (sidx = 0; sidx < j->npsegs; sidx++) { /* one ref per segment: the span of its unswept records */
                ava1_pack_ref_t ref;
                int any = 0;
                memset(&ref, 0, sizeof ref);
                for (n = 0; n < j->usw_n; n++) {
                    const ava1_usw_t *u = &j->usw[j->usw_head + n];
                    uint32_t last;
                    if (u->seg != sidx) continue;
                    if (!any) {
                        ref.segment = sidx;
                        ref.offset = u->off;
                        ref.len = u->off + u->len;
                        ref.first_file = last = u->id;
                        ref.count = 1;
                        any = 1;
                        (void)last;
                    } else {
                        uint64_t end = ref.len, uend = u->off + u->len;
                        uint32_t hi = ref.first_file + ref.count - 1;
                        if (u->off < ref.offset) ref.offset = u->off;
                        if (uend > end) end = uend;
                        ref.len = end;
                        if (u->id < ref.first_file) {
                            ref.count += ref.first_file - u->id;
                            ref.first_file = u->id;
                        } else if (u->id > hi) {
                            ref.count += u->id - hi;
                        }
                    }
                }
                if (any) {
                    ref.len -= ref.offset; /* len held the end until here */
                    (void)ava1_pack_ref_append(&pw, &ref);
                }
            }
            s.has_segments = 1;
            s.segments = sg;
            s.segments_len = (uint32_t)pw.len;
        }
        s.done = fb;
        s.done_len = (uint32_t)fw.len;
        s.ranges = rb;
        s.ranges_len = (uint32_t)rw.len;
        s.roots = tb;
        s.roots_len = (uint32_t)tw.len;
        ava1_w_init(&sw, sb, cap + 32u * nr + 48u * (size_t)j->m.n + 64 + extra);
        if (ava1_jnl_snapshot_encode(&s, &sw) == 0 && ava1_jnl_compact(&j->jnl, ob, ow.len, sb, sw.len, NULL, 0) == 0) rc = 0;
    }
    pthread_mutex_unlock(&j->mu);
    pthread_mutex_unlock(&j->jnl_mu);
    free(snap);
    free(fb);
    free(rb);
    free(tb);
    free(sb);
    free(ub);
    free(sg);
    free(uids);
    return rc;
}

/* ---- commit ------------------------------------------------------------------------ */

void ava1_apply_reset(ava1_job_t *j, uint32_t id, uint16_t reason) {
    ava1_jnl_reset_t r;
    uint8_t b[16];
    ava1_w_t w;
    ava1_lfile_t *lf = j->lf[id];
    int ob;
    r.file_id = id;
    ava1_w_init(&w, b, sizeof b);
    pthread_mutex_lock(&j->jnl_mu); /* one step for a compaction, as a commit's record */
    if (ava1_jnl_reset_encode(&r, &w) == 0) (void)ava1_jnl_append(&j->jnl, AVA1_JNL_RESET, b, w.len);
    pthread_mutex_lock(&j->mu);
    j->bytes_durable -= ava1_rset_covered(&lf->durable);
    ava1_rset_clear(&lf->written);
    ava1_rset_clear(&lf->durable);
    ava1_rset_clear(&lf->rb_todo);
    ava1_rset_clear(&lf->rb_done);
    __atomic_store_n(&lf->rb_cread, 0, __ATOMIC_RELAXED);
    lf->rb_found = 0;
    lf->rb_found_g = 0;
    lf->rb_gen++; /* a live read-back of the old bytes in flight counts for nothing */
    lf->has_root = lf->root_journaled = 0;
    lf->dir_synced = 0; /* its part file may be a new one from here on */
    lf->asked = 0;
    lf->root_wait_ms = 0;
    ava1_tally_drop(&j->bad_blocks, id, 0, UINT64_MAX);
    lf->committing = 0; /* a commit that found its bytes wrong starts the file over */
    /* Our own descriptor, taken under the lock: from here lf is evictable, and a worker in lf_slots
     * may close its descriptors and reuse the number for another file's part file. */
    ob = lf->ob_fd >= 0 ? dup(lf->ob_fd) : -1;
    pthread_mutex_unlock(&j->mu);
    pthread_mutex_unlock(&j->jnl_mu);
    if (ob >= 0) {
        uint64_t n = groups_of(j->m.e[id].size) * 32u;
        /* Best effort: the outboard is rewritten with the file's next bytes either way. */
        if (ftruncate(ob, 0) != 0 || ftruncate(ob, (off_t)n) != 0) {
        }
        close(ob);
    }
    if (reason) {
        __atomic_add_fetch(&j->files_restarted, 1, __ATOMIC_RELAXED);
        emit_retry(j, id, reason);
    }
}

/* Every byte of the file is here and its hash is not its sender's: it starts over, or, once that has happened
 * AVA1_FILE_TRIES times, the job ends (the file still starts over when it is taken up again). `committing` is set:
 * nothing else touches the file. */
static void root_mismatch(ava1_job_t *j, uint32_t id) {
    char detail[64];
    uint32_t tries;
    pthread_mutex_lock(&j->mu);
    tries = ava1_tally_add(&j->bad_files, id, 0);
    pthread_mutex_unlock(&j->mu);
    if (j->kind != AVA1_JOB_COPY) {
        snprintf(detail, sizeof detail, "try=%u of %u", tries, AVA1_FILE_TRIES);
        ava1_apply_log_file(j, id, "root-mismatch", detail);
    }
    if (tries < AVA1_FILE_TRIES) {
        ava1_apply_reset(j, id, AVA1_RETRY_VERIFY);
        return;
    }
    ava1_apply_reset(j, id, 0);
    give_up(j, id, "damaged on the way every time (memory or network):");
}

uint32_t ava1_apply_root_wait_ms = AVA1_ROOT_WAIT_MS;
uint32_t ava1_apply_test_commit_ms;

/* Job thread: the files whose next root (see ava1_lfile_t.root_wait_ms) did not come in time. */
static void expire_root_waits(ava1_job_t *j, uint64_t now) {
    uint32_t *snap, n, k;
    uint64_t next = 0;
    int away;
    uint64_t gen = session_gen(j, &away);
    if (away) return; /* a sender that comes back sends the root anew */
    pthread_mutex_lock(&j->mu);
    if (!j->root_wait_ms || now < j->root_wait_ms) {
        pthread_mutex_unlock(&j->mu);
        return;
    }
    snap = lfl_snapshot(j, &n);
    pthread_mutex_unlock(&j->mu);
    if (n == UINT32_MAX) return; /* out of memory: the next tick asks again */
    for (k = 0; k < n; k++) {
        ava1_lfile_t *lf;
        int due;
        pthread_mutex_lock(&j->mu);
        lf = j->lf[snap[k]];
        if (lf && lf->root_wait_gen != gen) lf->root_wait_ms = 0; /* an earlier session's */
        due = lf && lf->root_wait_ms && !lf->committed;
        if (due && (now < lf->root_wait_ms || lf->has_root || lf->committing || lf->opening || lf->writers)) {
            /* Not yet, or busy (its newer root may be the one being compared): looked at again. */
            uint64_t at = now < lf->root_wait_ms ? lf->root_wait_ms : now + 100;
            if (!next || at < next) next = at;
            due = 0;
        }
        if (due) lf->committing = 1;
        pthread_mutex_unlock(&j->mu);
        if (due) root_mismatch(j, snap[k]);
    }
    free(snap);
    pthread_mutex_lock(&j->mu);
    if (j->root_wait_ms <= now) j->root_wait_ms = next; /* else a wait began meanwhile: it is the later one */
    else if (next && next < j->root_wait_ms) j->root_wait_ms = next;
    pthread_mutex_unlock(&j->mu);
}

static int read_root(ava1_job_t *j, uint32_t id, uint8_t root[32]) {
    ava1_lfile_t *lf = j->lf[id];
    uint64_t size = j->m.e[id].size, n = groups_of(size);
    uint8_t *buf;
    ssize_t k;
    if (n >= 2) {
        buf = malloc((size_t)n * 32u);
        if (!buf) return -ENOMEM;
        k = pread(lf->ob_fd, buf, (size_t)n * 32u, 0);
        if (k == (ssize_t)(n * 32u)) ava1_b3_root_from_cvs((const uint8_t (*)[32])buf, n, root);
    } else {
        buf = malloc(size ? (size_t)size : 1);
        if (!buf) return -ENOMEM;
        k = pread(lf->fd, buf, (size_t)size, 0);
        if (k == (ssize_t)size) ava1_b3_hash(buf, (size_t)size, root);
        else k = -1;
        if (k >= 0) k = (ssize_t)(n * 32u);
    }
    free(buf);
    return k == (ssize_t)(n * 32u) ? 0 : -EIO;
}

/* JF_READBACK (SPEC.md §13.5). Every check before the commit hashes the bytes as they arrived; this reads
 * the part file back from the drive and compares each group's CV with the outboard's, so a write that
 * landed wrong (a short or misplaced write, a filesystem or drive fault, another process writing the
 * file) is found before the file counts as done.
 *
 * It runs in two parts, so that it costs the job little more than the tail of its last file:
 *
 * - While a file arrives (the live read-back). Each sync batch hands the large-file ranges it has just
 *   made durable (fsynced, outboard included, and journaled) to lf->rb_todo and wakes the job's read-back
 *   threads (AVA1_READBACK_THREADS). They take whole groups from there in large pieces (rb_live_piece: at
 *   least rb_min bytes in a row, at least rb_lagb behind the file's write front, all that is left once the
 *   front has reached the file's end), read them back READBACK_GROUPS at a time and record them in
 *   lf->rb_done. Beside the writes, a few large reads cost a drive far less than many small ones: with a
 *   read of each ~3 MiB range as its batch handed it over, six threads slowed a PS5's SSD writes by a
 *   tenth and more (ps5upload issue #986). The first thread reads whenever a piece is ready; the second
 *   only while the read-back is more than half its pacing lag behind (rb_pace_hi). They are threads of
 *   their own, not the workers', so a steady stream of chunks never keeps them from reading; while chunks
 *   wait for a worker (the receive path is behind) the second holds back, so they share the drive with one
 *   read in flight at most. They can never read more than the batches have written; what a stalled writer
 *   leaves behind them waits for the next batch or the commit. Lanes write out of order:
 *   rb_todo is a range set, so any order is fine. A write over durable bytes (a late duplicate) takes its
 *   range out of rb_todo and rb_done and bumps lf->rb_gen, which voids any read-back of the file in flight:
 *   those bytes are read again once their own batch has made them durable (a batch that makes bytes
 *   durable a second time voids the same, for the duplicate recorded while their first batch ran). A
 *   reset does the same. A
 *   mismatch is not acted on there (an old sender does not expect a FileRetry for a file it is still
 *   sending): it is recorded (rb_found) and the commit acts on it as on its own.
 *
 *   What a file held durable before this process took the job up (a resume from the journal) is handed
 *   over the same way when the job is prepared (ava1_apply_readback_resumed), so it is read while the rest
 *   of the file arrives.
 *
 * - At the commit, every group the live part did not read (the last rb_lagb or so of the file, those it had
 *   no time for) is read back as before, in stripes on a few threads of its own: the last file of a job has
 *   nothing left to overlap with, and a drive reads alone fast.
 *
 * So every group is read back once after it was last made durable, and a byte that changes on the drive
 * before its group is read back is found. One that changes after its group was read back (while the rest
 * of the file still arrives) is not: the read-back proves what the drive held after the write, not that
 * nothing touches the file later, which no check before the rename could promise either. */
#define READBACK_GROUPS 8u                 /* groups per read (8 MiB) */
#define READBACK_STRIPES 8u                /* buffers (and threads) per job: 64 MiB at most, live reads included */
/* What is left below two of these is read by the commit's worker alone. 64 MiB: the ~256 MiB the live
 * read-back leaves behind a file's last byte (rb_lagb) is read in four stripes. */
#define READBACK_STRIPE_MIN (64ull << 20)
static int pread_full(int fd, uint8_t *p, size_t len, uint64_t off, size_t *have) {
    *have = 0;
    while (*have < len) {
        ssize_t k = pread(fd, p + *have, len - *have, (off_t)(off + *have));
        if (k < 0 && errno == EINTR) continue;
        if (k < 0) return -errno;
        if (k == 0) break; /* end of file */
        *have += (size_t)k;
    }
    return 0;
}

void (*ava1_apply_rb_hook)(ava1_job_t *j, uint32_t id, uint64_t off, uint64_t len, int fd, int live);

static int rb_ending(ava1_job_t *j) {
    return is_stopping(j) || j->finished || j->final_status;
}

/* ---- reading from the drive ----
 * Read right after its batch, a range is still in the page cache, and a read answered from there proves
 * nothing about the drive (on a console the live reads ran at ~1 GiB/s, the drive's are ~30 MiB/s a
 * thread). So before each read its pages are dropped from the cache (ava1_platform_drop_cache: they are
 * clean, the batch synced them), and the read goes through a descriptor of its own opened with O_DIRECT
 * where the OS has one. Either may be refused (an OS without the call, a filesystem without direct I/O,
 * a piece O_DIRECT cannot align): the read then goes through the cache as before, and the job's one
 * "read-back ..." line says which. */
#define RB_ALIGN 4096u /* O_DIRECT: buffer, offset and length in multiples of this */

/* A read-only descriptor of file `id`'s part file with O_DIRECT, or -1 (the errno is kept for the job's
 * line: none on this OS, or not on this filesystem). */
static int rb_open_direct(ava1_job_t *j, uint32_t id) {
    char p[PATH_CAP];
    uint64_t t0 = mono_us();
    int fd;
    ava1_apply_path(j, id, 1, p, sizeof p);
    if (!p[0]) return -1;
    if ((fd = ava1_platform_open_direct(p)) < 0) __atomic_store_n(&j->rb_direct_err, errno ? errno : EINVAL, __ATOMIC_RELAXED);
    __atomic_add_fetch(&j->rb_open_us, mono_us() - t0, __ATOMIC_RELAXED);
    return fd;
}

/* An 8 MiB read-back buffer, aligned for O_DIRECT. */
static uint8_t *rb_buf_alloc(void) {
    void *p = NULL;
    return posix_memalign(&p, RB_ALIGN, READBACK_GROUPS * (size_t)AVA1_GROUP_LEN) == 0 ? p : NULL;
}

/* The job's one line on how its read-back reaches the drive, from its first read. */
static void rb_say_how(ava1_job_t *j, int drop, const char *how, int direct) {
    char line[256];
    const char *nodirect = strerror(__atomic_load_n(&j->rb_direct_err, __ATOMIC_RELAXED));
    if (__atomic_exchange_n(&j->rb_how_logged, 1, __ATOMIC_RELAXED)) return;
    if (direct && !drop)
        snprintf(line, sizeof line, "read-back from the drive: O_DIRECT reads + %s", how);
    else if (direct)
        snprintf(line, sizeof line, "read-back from the drive: O_DIRECT reads (%s failed: %s)", how, strerror(drop));
    else if (!drop)
        snprintf(line, sizeof line, "read-back from the drive: %s (no O_DIRECT: %s)", how, nodirect);
    else
        snprintf(line, sizeof line, "read-back may read cached pages: %s: %s, and no O_DIRECT: %s", how, strerror(drop),
                 nodirect);
    fprintf(stderr, "[ava1] job %02x%02x%02x%02x: %s\n", j->id[0], j->id[1], j->id[2], j->id[3], line);
}

/* Reads groups [from, to) of file `id` (bytes: `from` group-aligned, `to` too or the file's size) back
 * and compares each group's CV with the outboard's, READBACK_GROUPS at a time into `buf` (rb_buf_alloc).
 * `rfd` reads (O_DIRECT, or `pfd` itself); `pfd` is the part file's ordinary descriptor: the cache is
 * dropped through it, and it reads what O_DIRECT will not. 0 = they match; 1 = they do not (*bad = the
 * first group that differs; a file shorter than its size counts as wrong); -errno = they could not be
 * read; -EINTR = the job is ending, or `*quit` was set (another stripe already has the answer). */
static int rb_check(ava1_job_t *j, uint32_t id, int rfd, int pfd, int ob_fd, uint64_t from, uint64_t to, uint8_t *buf,
                    const int *quit, int live, uint64_t *bad, uint64_t *count) {
    uint8_t cvs[READBACK_GROUPS][32];
    uint64_t off = from;
    while (off < to) {
        uint64_t g0 = off / AVA1_GROUP_LEN, t_read, t_hash;
        size_t len = to - off < READBACK_GROUPS * AVA1_GROUP_LEN ? (size_t)(to - off) : READBACK_GROUPS * (size_t)AVA1_GROUP_LEN;
        size_t ng = (size_t)groups_of(len), have = 0, ob_have = 0, at;
        const char *how = "";
        int rc, drop;
        if ((quit && __atomic_load_n(quit, __ATOMIC_RELAXED)) || rb_ending(j)) return -EINTR;
        if ((rc = pread_full(ob_fd, &cvs[0][0], ng * 32u, g0 * 32u, &ob_have)) != 0) return rc;
        if (ob_have != ng * 32u) return -EIO; /* the outboard is preallocated to every group's CV */
        if (ava1_apply_rb_hook) ava1_apply_rb_hook(j, id, off, len, pfd, live);
        t_read = mono_us();
        /* A drive that never lets go of a page (the PS5's, EBUSY every time) is not asked for ever. */
        if (j->disk.drop_tries && !__atomic_load_n(&j->rb_drops_ok, __ATOMIC_RELAXED) &&
            __atomic_load_n(&j->rb_drops, __ATOMIC_RELAXED) >= j->disk.drop_tries && rfd != pfd) {
            /* read with direct I/O alone */
        } else {
            drop = ava1_platform_drop_cache(pfd, off, len, &how);
            __atomic_add_fetch(&j->rb_drops, 1, __ATOMIC_RELAXED);
            if (!drop) __atomic_add_fetch(&j->rb_drops_ok, 1, __ATOMIC_RELAXED);
            rb_say_how(j, drop, how, rfd != pfd);
            __atomic_add_fetch(&j->rb_drop_us, mono_us() - t_read, __ATOMIC_RELAXED);
        }
        rc = -EINVAL;
        if (rfd != pfd) { /* whole aligned blocks: the file ends inside the last one, so it reads short */
            size_t alen = (len + RB_ALIGN - 1) / RB_ALIGN * RB_ALIGN;
            rc = pread_full(rfd, buf, alen, off, &have);
            if (rc == 0) {
                if (have > len) have = len;
                __atomic_add_fetch(&j->rb_direct_reads, 1, __ATOMIC_RELAXED);
            }
        }
        if (rc == -EINVAL && (rc = pread_full(pfd, buf, len, off, &have)) != 0) return rc; /* no O_DIRECT for this one */
        if (rc) return rc;
        t_hash = mono_us();
        __atomic_add_fetch(&j->rb_read_us, t_hash - t_read, __ATOMIC_RELAXED);
        for (at = 0; at < len; at += AVA1_GROUP_LEN) {
            size_t glen = len - at < AVA1_GROUP_LEN ? len - at : (size_t)AVA1_GROUP_LEN;
            uint8_t cv[32];
            if (at + glen > have) { /* shorter than its size: the groups past here cannot match */
                *bad = g0 + at / AVA1_GROUP_LEN;
                rc = 1;
                break;
            }
            ava1_b3_group_cv(buf + at, glen, g0 + at / AVA1_GROUP_LEN, cv);
            if (memcmp(cv, cvs[at / AVA1_GROUP_LEN], 32) != 0) {
                *bad = g0 + at / AVA1_GROUP_LEN;
                rc = 1;
                break;
            }
        }
        __atomic_add_fetch(&j->rb_hash_us, mono_us() - t_hash, __ATOMIC_RELAXED);
        if (rc) return rc;
        if (count) __atomic_add_fetch(count, len, __ATOMIC_RELAXED); /* the commit's progress, for Status */
        off += len;
    }
    return 0;
}

/* ---- the live read-back ---- */

/* Caller holds j->mu. Live read-backs may run: the job takes data, asked for the read-back, and is not
 * being re-prepared (a changed manifest renumbers the files: ava1_apply_quiesce waits for the live reads
 * in flight, and no new one starts while the feed is held). */
static int rb_live_on(const ava1_job_t *j) {
    return j->readback && j->disk.rb_defer < 2 && j->prepared && !j->feed_hold && !j->finished && !j->final_status && !j->stopping;
}

/* Caller holds j->mu. A file the live read-back may take groups of now. */
static int rb_live_file(const ava1_job_t *j, uint32_t id) {
    const ava1_lfile_t *lf = id < j->m.n ? j->lf[id] : NULL;
    return lf && !lf->rb_defer && lf->rb_todo.n && !lf->rb_found && !lf->committed && !lf->committing && lf->fd >= 0 && lf->ob_fd >= 0 &&
           !ava1_bits_get(&j->done, id);
}

/* Caller holds j->mu. The first file with groups to read back live, or UINT32_MAX. */
static uint32_t rb_live_next(const ava1_job_t *j) {
    uint32_t k;
    if (j->lfl_all) {
        for (k = 0; k < j->m.n; k++)
            if (rb_live_file(j, k)) return k;
    } else {
        for (k = 0; k < j->lfl_n; k++)
            if (rb_live_file(j, j->lfl[k])) return j->lfl[k];
    }
    return UINT32_MAX;
}

/* Caller holds j->mu. 1 when chunks (or other work) wait in the queue and the free workers cannot take all
 * of it at once: the receive path is behind, so the live read-back keeps to one read in flight. */
static int rb_live_crowded(const ava1_job_t *j) {
    uint32_t idle = j->want_workers > j->busy ? j->want_workers - j->busy : 0;
    return j->q_len > idle;
}

/* The live read-back's piece sizes for a job (ava1_apply.h): an environment variable (decimal MiB) wins
 * over the variable. Read when the job's read-back threads start. */
static uint64_t rb_knob(const char *env, const uint64_t *var) {
    const char *v = getenv(env);
    char *e = NULL;
    if (v && *v) {
        unsigned long long m = strtoull(v, &e, 10);
        if (e && !*e && m <= (1ull << 24)) return (uint64_t)m << 20;
    }
    return __atomic_load_n(var, __ATOMIC_RELAXED);
}

/* The most one live read takes: twice the smallest, AVA1_READBACK_PIECE_MAX at least, whole groups. */
static uint64_t rb_piece_max(const ava1_job_t *j) {
    uint64_t m = j->rb_min > AVA1_READBACK_PIECE_MAX / 2 ? 2 * j->rb_min : AVA1_READBACK_PIECE_MAX;
    return m / AVA1_GROUP_LEN * AVA1_GROUP_LEN;
}

/* Caller holds j->mu. The end of what file `id` holds written or durable (its write front), and where the
 * live read-back may read up to: rb_lagb behind the front, or the file's end once the front is there (no
 * more bytes come after it: what is left is read now, not by the commit alone). `pace`: rb_lagb behind the
 * front even then, for the lag that counts (rb_lag_all): what the read-back left behind it on purpose does
 * not hold the data back at a file's end. */
static uint64_t rb_cutoff(const ava1_job_t *j, uint32_t id, int pace) {
    const ava1_lfile_t *lf = j->lf[id];
    uint64_t size = j->m.e[id].size, front = 0;
    if (lf->written.n) front = lf->written.v[2 * lf->written.n - 1];
    if (lf->durable.n && lf->durable.v[2 * lf->durable.n - 1] > front) front = lf->durable.v[2 * lf->durable.n - 1];
    if (front >= size && !pace) return size;
    return front > j->rb_lagb ? front - j->rb_lagb : 0;
}

/* Caller holds j->mu. The piece of file `id` the live read-back may take now: [*from, *to) of whole groups,
 * out of rb_todo's range starting at *a (what is before *from of it, part of a group, is left to the commit,
 * as are pieces too small to hold a whole group). A piece is taken when it holds at least rb_min bytes (at
 * most rb_piece_max), when it lies wholly behind the cutoff (a hole follows it: a lane behind the others),
 * or when the write front has reached the file's end. 1 = one, 0 = none yet (the next batch moves the front
 * and wakes the threads; a writer that stalls leaves the rest to the commit). */
static int rb_live_piece(ava1_job_t *j, uint32_t id, uint64_t *a, uint64_t *from, uint64_t *to) {
    ava1_lfile_t *lf = j->lf[id];
    uint64_t size = j->m.e[id].size, cut = rb_cutoff(j, id, 0), max = rb_piece_max(j);
    size_t r = 0;
    while (r < lf->rb_todo.n) {
        uint64_t s = lf->rb_todo.v[2 * r], b = lf->rb_todo.v[2 * r + 1], e = b < cut ? b : cut, f, t;
        if (s >= cut) break; /* sorted: nothing after it is behind the cutoff either */
        /* Whole groups only (a range's start is a chunk's, so group-aligned; its end is too, or the
         * file's). */
        f = (s + AVA1_GROUP_LEN - 1) / AVA1_GROUP_LEN * AVA1_GROUP_LEN;
        t = e >= size ? size : e / AVA1_GROUP_LEN * AVA1_GROUP_LEN;
        if (f >= t) {
            if (b <= cut) { /* not a whole group in it, and it can grow no more here: the commit's */
                if (ava1_rset_remove(&lf->rb_todo, s, b) < 0) {
                    ava1_rset_clear(&lf->rb_todo);
                    return 0;
                }
                continue;
            }
            r++;
            continue;
        }
        if (t - f > max) t = f + max;
        if (t - f >= j->rb_min || b < cut || cut >= size) {
            *a = s;
            *from = f;
            *to = t;
            return 1;
        }
        r++;
    }
    return 0;
}

/* Caller holds j->mu. Bytes of rb_todo more than rb_lagb behind their file's write front (what the
 * read-back has fallen behind, beyond what it leaves there on purpose), and in *all every byte rb_todo
 * holds; the reads in flight count in both. */
static uint64_t rb_lag_all(const ava1_job_t *j, uint64_t *all) {
    uint64_t lag = j->rb_live_inflight, tot = j->rb_live_inflight;
    uint32_t k, n = j->lfl_all ? j->m.n : j->lfl_n;
    for (k = 0; k < n; k++) {
        uint32_t id = j->lfl_all ? k : j->lfl[k];
        const ava1_rset_t *r;
        uint64_t cut;
        size_t i;
        if (!rb_live_file(j, id)) continue;
        r = &j->lf[id]->rb_todo;
        cut = rb_cutoff(j, id, 1);
        for (i = 0; i < r->n; i++) {
            uint64_t s = r->v[2 * i], e = r->v[2 * i + 1];
            tot += e - s;
            if (s < cut) lag += (e < cut ? e : cut) - s;
        }
    }
    if (all) *all = tot;
    return lag;
}

/* Caller holds j->mu, held again on return (released for the read). One live read: a piece (rb_live_piece)
 * of the first file with one, read back and recorded. 0 = nothing to take now, 1 = one read done (whatever
 * it found). */
static int rb_live_one(ava1_job_t *j, int crowded) {
    uint32_t id = UINT32_MAX, gen, k, n = j->lfl_all ? j->m.n : j->lfl_n;
    uint64_t a = 0, from = 0, to = 0, bad = 0;
    int fd = -1, ob = -1, rfd, rc;
    uint8_t *buf;
    ava1_lfile_t *lf;
    if (!rb_live_on(j) || j->rb_bufs >= READBACK_STRIPES) return 0;
    for (k = 0; k < n && id == UINT32_MAX; k++) {
        uint32_t c = j->lfl_all ? k : j->lfl[k];
        if (rb_live_file(j, c) && rb_live_piece(j, c, &a, &from, &to)) id = c;
    }
    if (id == UINT32_MAX) return 0;
    lf = j->lf[id];
    if (ava1_rset_remove(&lf->rb_todo, a, to) < 0) ava1_rset_clear(&lf->rb_todo);
    fd = dup(lf->fd);
    ob = dup(lf->ob_fd);
    if (fd < 0 || ob < 0) { /* no descriptor to spare: the commit reads these groups */
        if (fd >= 0) close(fd);
        if (ob >= 0) close(ob);
        return 0;
    }
    gen = lf->rb_gen;
    lf->rb_busy++;
    j->rb_bufs++;
    j->rb_live_run++;
    j->rb_live_inflight += to - from;
    pthread_mutex_unlock(&j->mu);
    if ((rfd = rb_open_direct(j, id)) < 0) rfd = fd;
    if (!(buf = rb_buf_alloc())) rc = -ENOMEM;
    else rc = rb_check(j, id, rfd, fd, ob, from, to, buf, NULL, 1, &bad, NULL);
    free(buf);
    if (rfd != fd) close(rfd);
    close(fd);
    close(ob);
    __atomic_add_fetch(&j->rb_live_reads, 1, __ATOMIC_RELAXED);
    if (crowded) __atomic_add_fetch(&j->rb_live_crowded, 1, __ATOMIC_RELAXED);
    pthread_mutex_lock(&j->mu);
    lf->rb_busy--;
    j->rb_bufs--;
    j->rb_live_run--;
    j->rb_live_inflight -= to - from;
    /* lf is still j->lf[id]: a file's lf is freed or moved only with no live read in flight (quiesce waits
     * for rb_live_run, teardown joins these threads first). */
    if (lf->rb_gen == gen) { /* else: reset or written over since: what was read says nothing */
        if (rc == 0) {
            (void)ava1_rset_add(&lf->rb_done, from, to); /* out of memory: the commit reads them again */
            __atomic_add_fetch(&j->rb_live_bytes, to - from, __ATOMIC_RELAXED);
        } else if (rc == 1 && (!lf->rb_found || bad < lf->rb_found_g)) {
            lf->rb_found = 1;
            lf->rb_found_g = bad;
        }
        /* -errno: left to the commit, which reads them again and reports a failure that lasts */
    }
    pthread_cond_broadcast(&j->cv); /* a commit or a quiesce may wait for this read */
    return 1;
}

typedef struct {
    ava1_job_t *j;
    uint32_t idx;
} rb_thr_t;

static uint64_t rb_pace_hi(void);

/* One live read-back thread. The first reads whenever a piece is ready (rb_live_piece); the others only
 * while the read-back is more than half the pacing lag behind (so before the data is held back for it),
 * and not while chunks wait for a worker (one read in flight then); they never take a worker. Idle, they
 * wait for the next batch. */
static void *rb_live_main(void *arg) {
    rb_thr_t *t = arg;
    ava1_job_t *j = t->j;
    uint32_t idx = t->idx;
    free(t);
    pthread_mutex_lock(&j->mu);
    while (!j->stopping && !j->finished) { /* an ended job reads nothing more: its threads go */
        int crowded;
        if (!rb_live_on(j) || rb_live_next(j) == UINT32_MAX || (idx > 0 && rb_lag_all(j, NULL) <= rb_pace_hi() / 2)) {
            pthread_cond_wait(&j->rb_cv, &j->mu); /* the next batch, the job's end or its stop wakes us */
            continue;
        }
        crowded = rb_live_crowded(j);
        if (crowded && idx > 0) { /* the receive path is behind: leave the drive to it but for one read */
            pthread_mutex_unlock(&j->mu);
            ava1_platform_sleep_ms(20);
            pthread_mutex_lock(&j->mu);
            continue;
        }
        if (!rb_live_one(j, crowded) && !j->stopping && !j->finished) pthread_cond_wait(&j->rb_cv, &j->mu);
    }
    pthread_mutex_unlock(&j->mu);
    return NULL;
}

/* Job thread, after each batch: wakes the live read-back threads, starting them the first time there is
 * durable work for them. */
static void rb_live_kick(ava1_job_t *j) {
    uint32_t k, n = 0;
    int start;
    pthread_mutex_lock(&j->mu);
    start = !j->rb_th_n && rb_live_on(j) && rb_live_next(j) != UINT32_MAX;
    if (!start) {
        if (j->rb_th_n) pthread_cond_broadcast(&j->rb_cv);
        pthread_mutex_unlock(&j->mu);
        return;
    }
    j->rb_min = rb_knob("AVA1_READBACK_MIN_MIB", &ava1_readback_min_bytes);
    j->rb_lagb = rb_knob("AVA1_READBACK_LAG_MIB", &ava1_readback_lag_bytes);
    pthread_mutex_unlock(&j->mu);
    for (k = 0; k < AVA1_READBACK_THREADS; k++) {
        rb_thr_t *t = malloc(sizeof *t);
        if (!t) break;
        t->j = j;
        t->idx = n;
        if (ava1_thread_start(rb_live_main, t, &j->rb_th[n]) != 0) {
            free(t);
            break;
        }
        n++;
    }
    pthread_mutex_lock(&j->mu);
    j->rb_th_n = n; /* written by the job thread only; job_destroy reads it after joining that thread */
    pthread_cond_broadcast(&j->rb_cv);
    pthread_mutex_unlock(&j->mu);
    fprintf(stderr,
            "[ava1] job %02x%02x%02x%02x: read-back: %u threads read large files back as they arrive (the second when "
            "%llu MiB behind), in pieces of %llu-%llu MiB at least %llu MiB behind the writes\n",
            j->id[0], j->id[1], j->id[2], j->id[3], n, (unsigned long long)(rb_pace_hi() / 2 >> 20),
            (unsigned long long)(j->rb_min >> 20), (unsigned long long)(rb_piece_max(j) >> 20),
            (unsigned long long)(j->rb_lagb >> 20));
}

/* ---- pacing ----
 * The live read-back shares the drive with the writes. Where the drive cannot do both at the data's rate
 * (a PS5 M.2 took ~357 MB/s of writes and read back ~166 MB/s beside them, ~520 MB/s together, but read
 * alone at ~250 MB/s), the read-back falls behind, and what it has not read when the last byte arrives is
 * read after it, with nothing left to overlap: a 64 GB file read back 31 GB in 126 s after its last byte.
 * Reading that alone was slower than the drive is with both at once, so the job took longer than it would
 * have with the writes slowed to the pace of the reads.
 *
 * So once the read-back is more than ava1_apply_rb_pace_bytes behind what the batches have made durable
 * (its lag: what rb_todo holds of the files it may read now, behind their cutoffs: rb_lag_all; the
 * summary's "behind the writes" counts all of rb_todo), the job holds back the credit it frees until
 * the lag is down to half that. The sender then sends no more than its window (the bytes in flight still
 * land) and the read-back catches up; the job ends at about the time its slower half (the writes or the
 * reads) would, with at most about the lag left to read after its last byte. Nothing about what is read
 * back, or when a group counts as read back, changes: this decides only when the sender may send more.
 *
 * It never holds a job up for long: a hold during which no read-back read finishes for
 * ava1_apply_rb_pace_stuck_ms is let go and not taken again for twice that (the commit reads whatever the
 * live read-back does not, as before), and no hold lasts past AVA1_READBACK_PACE_MAX_MS: the credit is then
 * returned at once, far inside a sender's credit-stall limits. A local copy's reader waits while the job is
 * paced (ava1_apply_paced), as a sender waits for credit. */

static uint64_t rb_pace_hi(void) {
    uint64_t b = __atomic_load_n(&ava1_apply_rb_pace_bytes, __ATOMIC_RELAXED);
    return b ? b : AVA1_READBACK_PACE_BYTES;
}

/* Moves with every read-back read that finishes, live or at a commit. */
static uint64_t rb_reads_done(const ava1_job_t *j) {
    return __atomic_load_n(&j->rb_read_us, __ATOMIC_RELAXED) + __atomic_load_n(&j->rb_live_reads, __ATOMIC_RELAXED);
}

static void rb_pace_end(ava1_job_t *j, uint64_t now) {
    __atomic_add_fetch(&j->rb_pace_ms, now - j->rb_pace_since_ms, __ATOMIC_RELAXED);
    j->rb_pacing = 0;
}

/* Job thread, j->mu held: the drive cannot read back at the rate it is written (disk.rb_defer). The files arriving
 * now are read live no more, nor are the job's later ones (ava1_lfile_get): the writes have the drive to
 * themselves, and each commit then reads what is left of its file in one go. Nothing waits, and every group is still
 * read back once, later after its write than a live read would. */
static void rb_defer_files(ava1_job_t *j) {
    uint32_t k, n = j->lfl_all ? j->m.n : j->lfl_n;
    for (k = 0; k < n; k++) {
        uint32_t id = j->lfl_all ? k : j->lfl[k];
        ava1_lfile_t *lf = id < j->m.n ? j->lf[id] : NULL;
        if (lf && !lf->rb_defer && !lf->committed && !lf->committing) {
            lf->rb_defer = 1;
            j->rb_deferred_files++;
        }
    }
    if (j->rb_deferred) return;
    j->rb_deferred = 1;
    fprintf(stderr,
            "[ava1] job %02x%02x%02x%02x: read-back: %llu MiB behind the writes; large files are read back after their "
            "last byte from now on\n",
            j->id[0], j->id[1], j->id[2], j->id[3], (unsigned long long)(j->rb_lag_max >> 20));
}

/* Job thread, j->mu held, every tick: takes or lets go of the hold. */
static void rb_pace(ava1_job_t *j, uint64_t now) {
    uint64_t hi = rb_pace_hi(), lag, all = 0;
    uint32_t stuck = __atomic_load_n(&ava1_apply_rb_pace_stuck_ms, __ATOMIC_RELAXED);
    if (!stuck) stuck = AVA1_READBACK_PACE_STUCK_MS;
    if (!j->readback || !j->rb_th_n || !j->lf || !rb_live_on(j)) {
        if (j->rb_pacing) rb_pace_end(j, now);
        return;
    }
    lag = rb_lag_all(j, &all); /* what it holds back on purpose (rb_lagb) does not count */
    if (all > j->rb_lag_max) __atomic_store_n(&j->rb_lag_max, all, __ATOMIC_RELAXED);
    if (j->disk.rb_defer) {
        if (lag > hi) rb_defer_files(j);
        return;
    }
    if (!j->rb_pacing) {
        if (lag > hi && now >= j->rb_pace_off_until_ms) {
            __atomic_add_fetch(&ava1_apply_rb_pace_holds_all, 1, __ATOMIC_RELAXED);
            if (__atomic_add_fetch(&j->rb_pace_holds, 1, __ATOMIC_RELAXED) == 1)
                fprintf(stderr,
                        "[ava1] job %02x%02x%02x%02x: read-back: %llu MiB behind the writes, so the data waits for it "
                        "(down to %llu MiB)\n",
                        j->id[0], j->id[1], j->id[2], j->id[3], (unsigned long long)(lag >> 20),
                        (unsigned long long)(hi / 2 >> 20));
            j->rb_pacing = 1;
            j->rb_pace_since_ms = j->rb_pace_check_ms = now;
            j->rb_pace_check_read = rb_reads_done(j);
        }
        return;
    }
    if (lag <= hi / 2 || now - j->rb_pace_since_ms >= AVA1_READBACK_PACE_MAX_MS) {
        rb_pace_end(j, now);
        return;
    }
    if (now - j->rb_pace_check_ms >= stuck) {
        uint64_t r = rb_reads_done(j);
        if (r == j->rb_pace_check_read) { /* no read finished: the data goes on, the commit reads the rest */
            if (__atomic_add_fetch(&j->rb_pace_letgo, 1, __ATOMIC_RELAXED) == 1)
                fprintf(stderr,
                        "[ava1] job %02x%02x%02x%02x: read-back: no read finished in %u ms while the data waited for "
                        "it; the data goes on\n",
                        j->id[0], j->id[1], j->id[2], j->id[3], stuck);
            rb_pace_end(j, now);
            j->rb_pace_off_until_ms = now + 2ull * stuck;
            return;
        }
        j->rb_pace_check_read = r;
        j->rb_pace_check_ms = now;
    }
}

int ava1_apply_paced(ava1_job_t *j) {
    int p;
    pthread_mutex_lock(&j->mu);
    p = j->rb_pacing;
    pthread_mutex_unlock(&j->mu);
    return p;
}

/* ---- what was read back, kept for a later run of the same job in this process ----
 * A job taken up again from its journal (a Stop then a resume, a failure the sender resumes, a job parked past
 * its age) used to start from nothing read back: all its files held durable was read back again, and on a
 * drive that cannot read back as fast as the data arrives, most of it after the last byte. The journal records
 * what is durable, not what was read back, so the process keeps that itself: when a job is destroyed, each
 * unfinished large file's rb_done moves here with the identity of its part file and outboard (device, inode,
 * size, modify and change times), and when the job is taken up again in this process, what of it is still
 * durable by the journal, of files that are still the same, counts as read back. Everything else is read
 * again: a file reset or written since (its ranges or its times changed), one whose read-back found it wrong
 * before, a job taken up after a restart (nothing is kept across one: ava1_data_stop forgets it all). As within
 * one run (SPEC.md §13.5), a byte that changes on the drive after its group was read back, without its file
 * being written, is not found. */
#define RB_KEEP_MAX 16u

typedef struct {
    uint64_t dev, ino, size;
    int64_t mt_s, mt_ns, ct_s, ct_ns;
} rb_ident_t;

typedef struct {
    uint8_t job[16];
    uint32_t file_id;
    uint64_t size; /* the manifest entry's */
    rb_ident_t part, ob;
    ava1_rset_t done;
    uint64_t seq; /* the oldest goes first when the table is full */
} rb_keep_t;

static pthread_mutex_t rb_keep_mu = PTHREAD_MUTEX_INITIALIZER;
static rb_keep_t rb_keep[RB_KEEP_MAX];
static uint32_t rb_keep_n;
static uint64_t rb_keep_seq;

static void rb_ident_of(const struct stat *st, rb_ident_t *o) {
    memset(o, 0, sizeof *o);
    o->dev = (uint64_t)st->st_dev;
    o->ino = (uint64_t)st->st_ino;
    o->size = (uint64_t)st->st_size;
#if defined(__APPLE__)
    o->mt_s = (int64_t)st->st_mtimespec.tv_sec;
    o->mt_ns = (int64_t)st->st_mtimespec.tv_nsec;
    o->ct_s = (int64_t)st->st_ctimespec.tv_sec;
    o->ct_ns = (int64_t)st->st_ctimespec.tv_nsec;
#else
    o->mt_s = (int64_t)st->st_mtim.tv_sec;
    o->mt_ns = (int64_t)st->st_mtim.tv_nsec;
    o->ct_s = (int64_t)st->st_ctim.tv_sec;
    o->ct_ns = (int64_t)st->st_ctim.tv_nsec;
#endif
}

/* The identity of file `id`'s part file and outboard, as they are on the drive now. 0, or -1. */
static int rb_idents(const ava1_job_t *j, uint32_t id, rb_ident_t *part, rb_ident_t *ob) {
    char p[PATH_CAP], o[600];
    struct stat st;
    ava1_apply_path(j, id, 1, p, sizeof p);
    snprintf(o, sizeof o, "%s/%u.ob", j->dir, id);
    if (!p[0] || stat(p, &st) != 0) return -1;
    rb_ident_of(&st, part);
    if (stat(o, &st) != 0) return -1;
    rb_ident_of(&st, ob);
    return 0;
}

/* Caller holds rb_keep_mu. Takes entry k out of the table; *out gets it (or it is freed when NULL). */
static void rb_keep_remove_locked(uint32_t k, rb_keep_t *out) {
    if (out) *out = rb_keep[k];
    else ava1_rset_clear(&rb_keep[k].done);
    rb_keep[k] = rb_keep[--rb_keep_n];
    memset(&rb_keep[rb_keep_n], 0, sizeof rb_keep[rb_keep_n]);
}

/* Caller holds rb_keep_mu. The entry of (job, file `id`), or UINT32_MAX. */
static uint32_t rb_keep_find_locked(const uint8_t job[16], uint32_t id) {
    uint32_t k;
    for (k = 0; k < rb_keep_n; k++)
        if (rb_keep[k].file_id == id && memcmp(rb_keep[k].job, job, 16) == 0) return k;
    return UINT32_MAX;
}

/* job_destroy, every thread of the job joined: what each unfinished large file has read back moves to the
 * table (see above). */
void ava1_apply_rb_keep_save(ava1_job_t *j) {
    uint32_t id;
    if (!j->lf || j->discard_parts) return;
    for (id = 0; id < j->m.n; id++) {
        ava1_lfile_t *lf = j->lf[id];
        rb_keep_t e;
        uint32_t k;
        /* Found wrong, and no commit came to act on it: the journal must not call it durable. */
        if (lf && lf->rb_found && !lf->committed && !ava1_bits_get(&j->done, id)) ava1_apply_reset(j, id, 0);
        if (!lf || !lf->rb_done.n || lf->committed || lf->rb_bad || lf->rb_found || ava1_bits_get(&j->done, id) ||
            groups_of(j->m.e[id].size) < 2)
            continue;
        memset(&e, 0, sizeof e);
        if (rb_idents(j, id, &e.part, &e.ob) != 0) continue;
        memcpy(e.job, j->id, 16);
        e.file_id = id;
        e.size = j->m.e[id].size;
        e.done = lf->rb_done; /* moved: the job is going */
        memset(&lf->rb_done, 0, sizeof lf->rb_done);
        pthread_mutex_lock(&rb_keep_mu);
        if ((k = rb_keep_find_locked(j->id, id)) != UINT32_MAX) rb_keep_remove_locked(k, NULL); /* this run is newer */
        if (rb_keep_n == RB_KEEP_MAX) {
            uint32_t old = 0;
            for (k = 1; k < rb_keep_n; k++)
                if (rb_keep[k].seq < rb_keep[old].seq) old = k;
            rb_keep_remove_locked(old, NULL);
        }
        e.seq = ++rb_keep_seq;
        rb_keep[rb_keep_n++] = e;
        pthread_mutex_unlock(&rb_keep_mu);
    }
}

void ava1_apply_rb_keep_clear(void) {
    pthread_mutex_lock(&rb_keep_mu);
    while (rb_keep_n) rb_keep_remove_locked(rb_keep_n - 1, NULL);
    pthread_mutex_unlock(&rb_keep_mu);
}

/* Caller holds j->mu; job thread, when the job's map is answered (only the first time does anything): what
 * this process kept of the job's files (see above) and is still theirs counts as read back. Returns those
 * bytes. */
static uint64_t rb_keep_restore(ava1_job_t *j) {
    uint64_t bytes = 0;
    uint32_t k, n;
    if (j->rb_keep_looked || !j->lf) return 0;
    j->rb_keep_looked = 1;
    n = j->lfl_all ? j->m.n : j->lfl_n;
    for (k = 0; k < n; k++) {
        uint32_t id = j->lfl_all ? k : j->lfl[k], at;
        ava1_lfile_t *lf = j->lf[id];
        uint64_t size = j->m.e[id].size;
        rb_ident_t part, ob;
        rb_keep_t e;
        size_t a = 0, b = 0;
        pthread_mutex_lock(&rb_keep_mu);
        at = rb_keep_find_locked(j->id, id);
        if (at != UINT32_MAX) rb_keep_remove_locked(at, &e);
        pthread_mutex_unlock(&rb_keep_mu);
        if (at == UINT32_MAX) continue;
        if (!lf || e.size != size || lf->rb_done.n || lf->committed || lf->committing || lf->rb_busy ||
            ava1_bits_get(&j->done, id) || rb_idents(j, id, &part, &ob) != 0 || memcmp(&part, &e.part, sizeof part) != 0 ||
            memcmp(&ob, &e.ob, sizeof ob) != 0) {
            ava1_rset_clear(&e.done);
            continue;
        }
        /* rb_done = kept ∩ durable, in whole groups (the last one may end at the file's end) */
        while (a < e.done.n && b < lf->durable.n) {
            uint64_t ea = e.done.v[2 * a], eb = e.done.v[2 * a + 1], da = lf->durable.v[2 * b], db = lf->durable.v[2 * b + 1];
            uint64_t lo = ea > da ? ea : da, hi = eb < db ? eb : db;
            lo = (lo + AVA1_GROUP_LEN - 1) / AVA1_GROUP_LEN * AVA1_GROUP_LEN;
            if (hi > size) hi = size;
            if (hi < size) hi = hi / AVA1_GROUP_LEN * AVA1_GROUP_LEN;
            if (lo < hi && ava1_rset_add(&lf->rb_done, lo, hi) == 0) bytes += hi - lo; /* out of memory: read again */
            if (eb < db) a++;
            else b++;
        }
        ava1_rset_clear(&e.done);
    }
    return bytes;
}

/* Caller holds j->mu. JF_READBACK: bytes of the job's unfinished large files not yet read back (live, kept
 * from an earlier run, or by the commit's read-back so far): Status `readback_left` (SPEC.md §13.5). A file of
 * one group is not read back; a file no chunk has reached yet is not counted. */
static uint64_t rb_bytes_left(const ava1_job_t *j) {
    uint64_t left = 0;
    uint32_t k, n;
    if (!j->lf || !j->prepared) return 0;
    n = j->lfl_all ? j->m.n : j->lfl_n;
    for (k = 0; k < n; k++) {
        uint32_t id = j->lfl_all ? k : j->lfl[k];
        const ava1_lfile_t *lf = j->lf[id];
        uint64_t size = j->m.e[id].size, have;
        if (!lf || lf->committed || ava1_bits_get(&j->done, id) || groups_of(size) < 2) continue;
        have = ava1_rset_covered(&lf->rb_done) + __atomic_load_n(&lf->rb_cread, __ATOMIC_RELAXED);
        if (have < size) left += size - have;
    }
    return left;
}

/* Caller holds j->mu. Hands what file `id` holds durable and nobody has read back (nor is to: rb_todo) to the
 * live read-back; returns those bytes. */
static uint64_t rb_hand_over(ava1_job_t *j, uint32_t id) {
    ava1_lfile_t *lf = id < j->m.n ? j->lf[id] : NULL;
    uint64_t bytes = 0;
    size_t r, d = 0;
    /* rb_busy: a read of this file is in flight, its groups in neither set. They would be handed over a
     * second time, so the file is left as it is (whatever is not read live, the commit reads). */
    if (!lf || !lf->durable.n || lf->rb_busy || lf->committed || lf->committing || ava1_bits_get(&j->done, id) ||
        groups_of(j->m.e[id].size) < 2)
        return 0;
    for (r = 0; r < lf->durable.n; r++) {
        uint64_t a = lf->durable.v[2 * r], b = lf->durable.v[2 * r + 1];
        while (a < b) { /* the pieces of [a, b) that are not in rb_done (sorted and disjoint, as durable is) */
            uint64_t e = b;
            while (d < lf->rb_done.n && lf->rb_done.v[2 * d + 1] <= a) d++;
            if (d < lf->rb_done.n && lf->rb_done.v[2 * d] <= a) {
                a = lf->rb_done.v[2 * d + 1];
                continue;
            }
            if (d < lf->rb_done.n && lf->rb_done.v[2 * d] < b) e = lf->rb_done.v[2 * d];
            /* out of memory: the commit reads them */
            if (!ava1_rset_covers(&lf->rb_todo, a, e) && ava1_rset_add(&lf->rb_todo, a, e) == 0) {
                __atomic_add_fetch(&j->rb_todo_ranges, 1, __ATOMIC_RELAXED);
                bytes += e - a;
            }
            a = e;
        }
    }
    return bytes;
}

/* JF_READBACK, job thread, each time the job's map is answered. What a large file holds durable without
 * having been read back by this process is handed to the live read-back:
 *
 * - A job taken up again from its journal (a Stop then a resume, a node that was restarted, a job parked past
 *   its age): its durable bytes were written by an earlier run. Left to the commit, all of them were read
 *   after the file's last byte, while the sender had nothing left to send (a 60 GiB file resumed at half:
 *   30 GiB read back with the upload showing as finished). Now they are read while the rest of the file
 *   arrives, like the bytes of this run.
 * - A job still in memory whose new JobOpen turns the read-back on: the bytes it made durable without it.
 *
 * It only queues: the reads start with the file's next batch (rb_live_kick), once a chunk has opened its
 * part file, they stop with the job as any live read does, and a mismatch is acted on at the commit as any
 * found live is. Nothing is reported to the sender (no Durable goes out for these ranges). It may run any
 * number of times: a range read back, waiting to be, or being read is not handed over again. A job taken up
 * a second time starts from nothing read back (the journal records what is durable, not what was read). */
void ava1_apply_readback_resumed(ava1_job_t *j) {
    uint64_t bytes = 0, kept = 0;
    uint32_t k, files = 0;
    pthread_mutex_lock(&j->mu);
    if (j->readback && j->lf && j->prepared && !j->finished && !j->final_status && !j->stopping) {
        uint32_t n = j->lfl_all ? j->m.n : j->lfl_n;
        kept = rb_keep_restore(j);
        for (k = 0; k < n; k++) {
            uint64_t got = rb_hand_over(j, j->lfl_all ? k : j->lfl[k]);
            bytes += got;
            if (got) files++;
        }
    }
    pthread_mutex_unlock(&j->mu);
    if (kept)
        fprintf(stderr, "[ava1] job %02x%02x%02x%02x: read-back: %llu MiB read back by an earlier run are not read again\n",
                j->id[0], j->id[1], j->id[2], j->id[3], (unsigned long long)(kept >> 20));
    if (bytes)
        fprintf(stderr,
                "[ava1] job %02x%02x%02x%02x: read-back: %llu MiB of %u files, durable before, are read back while the rest "
                "arrives\n",
                j->id[0], j->id[1], j->id[2], j->id[3], (unsigned long long)(bytes >> 20), files);
}

/* ---- the commit's read-back ---- */

typedef struct {
    uint64_t g0, g1; /* groups [g0, g1) */
} rb_span_t;

typedef struct {
    ava1_job_t *j;
    uint32_t id;
    const rb_span_t *sp; /* the groups to read, in order */
    uint32_t nsp;
    uint64_t total;      /* groups in them all */
    uint64_t window;     /* a reader takes this many at a time, the next ones nobody took */
    uint64_t *next;      /* shared: the first group not taken yet */
    uint64_t size;
    int fd, rfd, ob_fd;  /* rfd: what reads (O_DIRECT, or fd); see rb_check */
    int *quit;           /* shared: set when a stripe has the answer (a mismatch or an error) */
    uint64_t *count;     /* shared: bytes read and found right (the file's rb_cread) */
    uint64_t bad;
    uint8_t *buf;
    int rc;
} rb_stripe_t;

/* rb_check over the from-th to the to-th group of the spans. */
static int readback_share(rb_stripe_t *s, uint64_t from, uint64_t to, uint8_t *buf) {
    uint64_t at = 0; /* groups of the spans before sp[k] */
    uint32_t k;
    int rc = 0;
    for (k = 0; !rc && k < s->nsp && at < to; k++) {
        uint64_t n = s->sp[k].g1 - s->sp[k].g0, lo = from > at ? from - at : 0, hi = to - at < n ? to - at : n;
        if (lo < hi) {
            uint64_t b0 = (s->sp[k].g0 + lo) * AVA1_GROUP_LEN, b1 = (s->sp[k].g0 + hi) * AVA1_GROUP_LEN;
            rc = rb_check(s->j, s->id, s->rfd, s->fd, s->ob_fd, b0, b1 < s->size ? b1 : s->size, buf, s->quit, 0, &s->bad,
                          s->count);
        }
        at += n;
    }
    return rc;
}

/* One reader: windows in turn from the shared cursor until none is left. The readers' reads so stay within
 * readers x window of each other, which a drive serves several times faster than far-apart ones. */
static int readback_stripe(rb_stripe_t *s) {
    uint8_t *buf = s->buf;
    int rc = 0;
    while (!rc) {
        uint64_t from = __atomic_fetch_add(s->next, s->window, __ATOMIC_RELAXED);
        if (from >= s->total) break;
        rc = readback_share(s, from, s->total - from < s->window ? s->total : from + s->window, buf);
    }
    if (rc && rc != -EINTR) __atomic_store_n(s->quit, 1, __ATOMIC_RELAXED);
    return rc;
}

static void *readback_stripe_main(void *arg) {
    rb_stripe_t *s = arg;
    s->rc = readback_stripe(s);
    return NULL;
}

/* Reads back the groups in `sp` (`total` of them), in stripes when they are many. 0 = the drive holds
 * what was sent; 1 = it does not (*bad = the first group found wrong); -errno = it could not be read;
 * -EINTR = the job is ending. */
static int readback_large(ava1_job_t *j, uint32_t id, int fd, int rfd, int ob_fd, const rb_span_t *sp, uint32_t nsp, uint64_t total,
                          uint64_t *count, uint64_t *bad) {
    uint64_t size = j->m.e[id].size, next = 0, window = (uint64_t)j->disk.rb_window * 1048576u / AVA1_GROUP_LEN;
    rb_stripe_t s[READBACK_STRIPES];
    pthread_t th[READBACK_STRIPES];
    int started[READBACK_STRIPES] = { 0 }, quit = 0, rc = 0;
    uint32_t n = 1, k;
    *bad = 0;
    if (!total) return 0;
    if (j->disk.rb_readers) {
        if (total > window) n = (total + window - 1) / window < j->disk.rb_readers ? (uint32_t)((total + window - 1) / window) : j->disk.rb_readers;
    } else if (total * AVA1_GROUP_LEN >= 2 * READBACK_STRIPE_MIN) {
        n = (uint32_t)(total * AVA1_GROUP_LEN / READBACK_STRIPE_MIN < READBACK_STRIPES ? total * AVA1_GROUP_LEN / READBACK_STRIPE_MIN
                                                                                         : READBACK_STRIPES);
    }
    /* A buffer per stripe, shared with the live read-backs and other commits: as many as are free, one at
     * least (waited for: whoever holds them is reading, and gives them back within one read). */
    pthread_mutex_lock(&j->mu);
    while (j->rb_bufs >= READBACK_STRIPES && !j->stopping) pthread_cond_wait(&j->cv, &j->mu);
    if (j->stopping) {
        pthread_mutex_unlock(&j->mu);
        return -EINTR;
    }
    if (n > READBACK_STRIPES - j->rb_bufs) n = READBACK_STRIPES - j->rb_bufs;
    j->rb_bufs += n;
    pthread_mutex_unlock(&j->mu);
    for (k = 0; k < n && (s[k].buf = rb_buf_alloc()) != NULL; k++) {}
    if (k < n) { /* fewer readers than wanted are no failure */
        pthread_mutex_lock(&j->mu);
        j->rb_bufs -= n - k;
        pthread_cond_broadcast(&j->cv);
        pthread_mutex_unlock(&j->mu);
        if (!(n = k)) return -ENOMEM;
    }
    if (!j->disk.rb_readers) window = (total + n - 1) / n; /* a share each */
    for (k = 0; k < n; k++) {
        s[k].j = j;
        s[k].id = id;
        s[k].sp = sp;
        s[k].nsp = nsp;
        s[k].total = total;
        s[k].window = window;
        s[k].next = &next;
        s[k].size = size;
        s[k].fd = fd;
        s[k].rfd = rfd;
        s[k].ob_fd = ob_fd;
        s[k].quit = &quit;
        s[k].count = count;
        s[k].bad = 0;
        s[k].rc = 0;
    }
    for (k = 1; k < n; k++) started[k] = ava1_thread_start(readback_stripe_main, &s[k], &th[k]) == 0;
    s[0].rc = readback_stripe(&s[0]);
    for (k = 1; k < n; k++) {
        if (started[k]) pthread_join(th[k], NULL);
        else s[k].rc = readback_stripe(&s[k]); /* no thread: this worker reads that stripe too */
    }
    for (k = 0; k < n; k++) free(s[k].buf);
    pthread_mutex_lock(&j->mu);
    j->rb_bufs -= n;
    pthread_cond_broadcast(&j->cv);
    pthread_mutex_unlock(&j->mu);
    /* A real answer wins over the -EINTR of the stripes it stopped; of mismatches, the lowest group. */
    for (k = 0; k < n; k++) {
        if (s[k].rc < 0 && s[k].rc != -EINTR && rc == 0) rc = s[k].rc;
        if (s[k].rc == 1 && (rc != 1 || s[k].bad < *bad)) {
            rc = 1;
            *bad = s[k].bad;
        }
    }
    if (!rc)
        for (k = 0; k < n; k++)
            if (s[k].rc == -EINTR) rc = -EINTR;
    return rc;
}

/* Caller holds j->mu. The groups of file `id` not read back while it arrived, as spans (malloc'd; NULL
 * with *nsp = UINT32_MAX when out of memory); *total = how many groups they hold, *bytes = their bytes. */
static rb_span_t *rb_left(const ava1_job_t *j, uint32_t id, uint32_t *nsp, uint64_t *total, uint64_t *bytes) {
    const ava1_lfile_t *lf = j->lf[id];
    uint64_t size = j->m.e[id].size, groups = groups_of(size), g = 0;
    rb_span_t *sp = malloc((lf->rb_done.n + 1) * sizeof *sp);
    size_t r;
    *nsp = 0;
    *total = *bytes = 0;
    if (!sp) {
        *nsp = UINT32_MAX;
        return NULL;
    }
    for (r = 0; r <= lf->rb_done.n; r++) {
        /* rb_done holds whole groups (its last one may end at the file's end): [d0, d1) in groups */
        uint64_t d0 = r < lf->rb_done.n ? lf->rb_done.v[2 * r] / AVA1_GROUP_LEN : groups;
        uint64_t d1 = r < lf->rb_done.n ? (lf->rb_done.v[2 * r + 1] >= size ? groups : lf->rb_done.v[2 * r + 1] / AVA1_GROUP_LEN)
                                        : groups;
        if (d0 > groups) d0 = groups;
        if (d0 > g) {
            sp[*nsp].g0 = g;
            sp[*nsp].g1 = d0;
            *total += d0 - g;
            *bytes += (d0 * AVA1_GROUP_LEN < size ? d0 * AVA1_GROUP_LEN : size) - g * AVA1_GROUP_LEN;
            (*nsp)++;
        }
        if (d1 > g) g = d1;
    }
    return sp;
}

/* A commit runs on a worker, and workers never end the job themselves (see worker_fail): the
 * failure is recorded and the job thread ends it, journaling Done when `journal_done`. */
static void commit_fail(ava1_job_t *j, uint16_t status, const char *what, int err, int journal_done) {
    pthread_mutex_lock(&j->mu);
    if (!j->finished && !j->final_status) {
        j->final_status = status;
        j->fail_journal = journal_done;
        snprintf(j->message, sizeof j->message, "%s%s%s", what, err ? ": " : "", err ? strerror(err) : "");
    }
    pthread_mutex_unlock(&j->mu);
}

static void commit_large(ava1_job_t *j, uint32_t id) {
    const ava1_data_cfg_t *cfg = ava1_data_cfg();
    ava1_lfile_t *lf = j->lf[id];
    const ava1_ment_t *e = &j->m.e[id];
    char part[PATH_CAP], fin[PATH_CAP], parent[PATH_CAP], ob[600];
    uint8_t root[32], want[32];
    int err = 0, found;
    pthread_mutex_lock(&j->mu);
    if (j->finished || j->final_status) { /* the job already ended or a sibling failed: do nothing more */
        lf->committing = 0;
        pthread_mutex_unlock(&j->mu);
        return;
    }
    if (cfg->crash_at == AVA1_CRASH_BEFORE_COMMIT) {
        pthread_mutex_unlock(&j->mu);
        ava1_apply_crash(j);
        return;
    }
    if (lf->fd < 0 && !lfile_open(j, id, &err, 0)) {
        pthread_mutex_unlock(&j->mu);
        if (err == ENOENT && ava1_apply_drive_gone(j)) err = ENODEV;
        if (err == ENOENT) { /* its bytes are gone: start the file over */
            ava1_apply_log_file(j, id, "part-file-gone", "it starts over");
            ava1_apply_reset(j, id, AVA1_RETRY_IO);
            return;
        }
        commit_fail(j, AVA1_ERR_IO, "reopen for commit failed", err, 0);
        return;
    }
    memcpy(want, lf->root, 32); /* ava1_apply_root may replace it from another thread */
    pthread_mutex_unlock(&j->mu);
    if ((err = (int)__atomic_load_n(&ava1_apply_test_commit_ms, __ATOMIC_RELAXED)) != 0) ava1_platform_sleep_ms((uint32_t)err);
    if (read_root(j, id, root) != 0) {
        commit_fail(j, AVA1_ERR_IO, "reading the outboard failed", EIO, 0);
        return;
    }
    if (memcmp(root, want, 32) != 0) {
        uint64_t now = ava1_mono_ms(), gen = session_gen(j, NULL);
        pthread_mutex_lock(&j->mu);
        if (lf->root_gen != gen && memcmp(lf->root, want, 32) == 0) {
            /* An earlier session's (or the journal's): this one sends its own, when it has read the file, and only
             * that one starts the file over. */
            lf->has_root = lf->root_journaled = 0;
            lf->committing = 0;
            pthread_mutex_unlock(&j->mu);
            return;
        }
        if (lf->root_wait_gen != gen) lf->root_wait_ms = 0;
        if (lf->asked && (!lf->root_wait_ms || now < lf->root_wait_ms)) {
            /* A range of it was read again since: the sender sends the root of what it read then. */
            if (!lf->root_wait_ms) {
                lf->root_wait_gen = gen;
                lf->root_wait_ms = (now + __atomic_load_n(&ava1_apply_root_wait_ms, __ATOMIC_RELAXED)) | 1u;
                if (!j->root_wait_ms || lf->root_wait_ms < j->root_wait_ms) j->root_wait_ms = lf->root_wait_ms;
            }
            if (memcmp(lf->root, want, 32) == 0) lf->has_root = lf->root_journaled = 0;
            else j->commit_again = 1; /* the newer one came meanwhile; its batch passed this file by */
            lf->committing = 0;
            pthread_mutex_unlock(&j->mu);
            return;
        }
        pthread_mutex_unlock(&j->mu);
        root_mismatch(j, id);
        return;
    }
    ava1_apply_path(j, id, 1, part, sizeof part);
    ava1_apply_path(j, id, 0, fin, sizeof fin);
    if (!part[0] || !fin[0]) {
        commit_fail(j, AVA1_ERR_IO, "path too long", ENAMETOOLONG, 0);
        return;
    }
    /* A file of one group was just hashed from the drive by read_root; a larger one is read back here: the
     * groups the live read-back has not (or the mismatch it found, which is acted on even if a resume has
     * since turned the read-back off: the drive is known to hold something else). */
    pthread_mutex_lock(&j->mu);
    found = lf->rb_found;
    pthread_mutex_unlock(&j->mu);
    if ((__atomic_load_n(&j->readback, __ATOMIC_RELAXED) || found) && groups_of(e->size) >= 2) {
        uint64_t bad = 0, t0, total = 0, bytes = 0;
        uint32_t nsp = 0;
        rb_span_t *sp = NULL;
        int rb = 0;
        HOOK(j, AVA1_HOOK_READBACK, id);
        t0 = mono_us();
        pthread_mutex_lock(&j->mu);
        /* Its live read-backs in flight end first (no new one starts: `committing` is set). */
        while (lf->rb_busy && !j->stopping) pthread_cond_wait(&j->cv, &j->mu);
        __atomic_store_n(&lf->rb_cread, 0, __ATOMIC_RELAXED);
        found = lf->rb_found;
        bad = lf->rb_found_g;
        if (j->stopping) rb = -EINTR;
        else if (!found && !(sp = rb_left(j, id, &nsp, &total, &bytes)) && nsp == UINT32_MAX) rb = -ENOMEM;
        j->commits_reading++;
        pthread_cond_broadcast(&j->cv);
        pthread_mutex_unlock(&j->mu);
        if (found) rb = 1;
        else if (!rb && total) {
            int rfd = rb_open_direct(j, id); /* one for every stripe: pread shares it */
            rb = readback_large(j, id, lf->fd, rfd >= 0 ? rfd : lf->fd, lf->ob_fd, sp, nsp, total, &lf->rb_cread, &bad);
            if (rfd >= 0) close(rfd);
        }
        pthread_mutex_lock(&j->mu);
        j->commits_reading--;
        pthread_mutex_unlock(&j->mu);
        free(sp);
        __atomic_add_fetch(&j->rb_us, mono_us() - t0, __ATOMIC_RELAXED);
        if (!found && (rb == 0 || rb == 1)) __atomic_add_fetch(&j->rb_after_bytes, bytes, __ATOMIC_RELAXED);
        if (rb == -EINTR) { /* the job is ending: a resume commits (and reads back) the file again */
            pthread_mutex_lock(&j->mu);
            lf->committing = 0;
            __atomic_store_n(&lf->rb_cread, 0, __ATOMIC_RELAXED);
            pthread_mutex_unlock(&j->mu);
            return;
        }
        if (rb < 0) {
            commit_fail(j, AVA1_ERR_IO, "reading the file back failed", -rb, 0);
            return;
        }
        __atomic_add_fetch(&j->rb_files, 1, __ATOMIC_RELAXED);
        __atomic_add_fetch(&j->rb_bytes, e->size, __ATOMIC_RELAXED);
        if (rb == 1) {
            char line[AVA1_EVENTS_LINE_MAX];
            unsigned tries;
            pthread_mutex_lock(&j->mu);
            tries = ++lf->rb_bad;
            pthread_mutex_unlock(&j->mu);
            __atomic_add_fetch(&j->rb_mismatches, 1, __ATOMIC_RELAXED);
            /* The path is the line's last field and may be cut short: say how much room it has (GCC
             * checks a bare %s against the buffer and rejects a possible truncation). */
            int head = snprintf(line, sizeof line,
                                "readback-mismatch job=%02x%02x%02x%02x file=%u size=%llu group=%llu (bytes %llu..) try=%u of %u: ",
                                j->id[0], j->id[1], j->id[2], j->id[3], id, (unsigned long long)e->size,
                                (unsigned long long)bad, (unsigned long long)(bad * AVA1_GROUP_LEN), tries,
                                (unsigned)AVA1_READBACK_TRIES);
            if (head > 0 && (size_t)head < sizeof line)
                snprintf(line + head, sizeof line - (size_t)head, "%.*s", (int)(sizeof line - (size_t)head - 1), fin);
            fprintf(stderr, "[ava1] %s\n", line);
            ava1_log_event(line);
            if (tries >= AVA1_READBACK_TRIES) {
                ava1_apply_reset(j, id, 0); /* a later run must not take these bytes for good */
                commit_fail(j, AVA1_ERR_VERIFY, "a file reads back from the drive different from what was sent, every try", 0,
                            0);
                return;
            }
            ava1_apply_reset(j, id, AVA1_RETRY_VERIFY); /* the sender sends the whole file again */
            return;
        }
    }
    HOOK(j, AVA1_HOOK_COMMIT_VERIFIED, id);
    /* From here on a late duplicate chunk is dropped (write_chunk checks `committed`), and
     * one that slipped in before this point is forgotten: the fd is about to close. */
    pthread_mutex_lock(&j->mu);
    lf->committed = 1;
    ava1_rset_clear(&lf->written);
    ava1_rset_clear(&lf->rb_todo);
    ava1_rset_clear(&lf->rb_done);
    pthread_mutex_unlock(&j->mu);
    /* Truncate (preallocate may have reserved more) before the mtime: on Linux ftruncate
     * itself sets the mtime. The fsync makes all three durable. */
    (void)fchmod(lf->fd, AVA1_CONSOLE_FILE_MODE);
    if (ftruncate(lf->fd, (off_t)e->size) != 0) {
        commit_fail(j, AVA1_ERR_IO, "final truncate failed", errno, 0);
        return;
    }
    ava1_platform_set_mtime(lf->fd, part, e->mtime);
    if ((err = ava1_fsync_retry(lf->fd, stopping_cb, j, NULL)) != 0) {
        commit_fail(j, AVA1_ERR_IO, "final sync failed", err, 0);
        return;
    }
    pthread_mutex_lock(&j->mu);
    ava1_lf_close_fds(j, id, lf); /* closes both and gives the slots back */
    pthread_cond_broadcast(&j->cv);
    pthread_mutex_unlock(&j->mu);
    if (strcmp(part, fin) != 0) {
        parent_of(fin, parent, sizeof parent);
        /* Same directory by construction; checked anyway (SPEC.md §12.6, the kernel panic). */
        {
            /* Fail closed: only a definite 1 may reach rename(). -1 (a stat failed) is not "same";
             * a false refusal costs a retry, a false allow costs a kernel panic. */
            int sd = cfg->same_device ? cfg->same_device(part, parent) : -1; /* no hook = unknown */
            if (sd == 0) {
                commit_fail(j, AVA1_ERR_CROSS_DEVICE, "the destination is on another drive", 0, 1);
                return;
            }
            if (sd != 1) {
                commit_fail(j, AVA1_ERR_IO, "could not verify the destination drive", errno, 1);
                return;
            }
        }
        if (!name_taken(j)) return; /* cancelled: its part file goes */
        if ((err = ava1_apply_fault ? ava1_apply_fault(j, AVA1_HOOK_RENAMED, id) : 0) != 0 || rename(part, fin) != 0) {
            int e = err ? err : errno;
            if (in_the_way(e)) commit_fail(j, AVA1_ERR_EXISTS, "something is already where the file goes", e, 1);
            else commit_fail(j, AVA1_ERR_IO, "rename into place failed", e, 1);
            return;
        }
        HOOK(j, AVA1_HOOK_RENAMED, id);
        if ((err = sync_dir(parent)) != 0) {
            commit_fail(j, AVA1_ERR_IO, "syncing the folder failed", err, 1);
            return;
        }
        HOOK(j, AVA1_HOOK_DIR_SYNCED, id);
        if (cfg->crash_at == AVA1_CRASH_COMMIT_RENAMED) {
            ava1_apply_crash(j);
            return;
        }
    } else {
        /* In a staged tree the file is written under its own name, so no rename fails when it was deleted
         * meanwhile: its descriptor took every byte, and the job would end well without it. Only a definite
         * "not there" counts. A resume finds its ranges gone and asks for the file again. */
        struct stat st;
        if (lstat(fin, &st) != 0 && (errno == ENOENT || errno == ENOTDIR)) {
            commit_fail(j, AVA1_ERR_IO, "a file was deleted while it was written", errno, 0);
            return;
        }
    }
    {
        ava1_jnl_batch_t b;
        ava1_file_run_t r = { id, 1 };
        uint8_t rb[32], body[64];
        ava1_w_t rw, w;
        ava1_w_init(&rw, rb, sizeof rb);
        (void)ava1_file_run_append(&rw, &r);
        memset(&b, 0, sizeof b);
        b.files = rb;
        b.files_len = (uint32_t)rw.len;
        ava1_w_init(&w, body, sizeof body);
        /* The record and `done` in one step: a compaction between them (it holds jnl_mu) would drop the record. */
        pthread_mutex_lock(&j->jnl_mu);
        err = ava1_jnl_batch_encode(&b, &w) != 0 ? -EIO : ava1_jnl_append(&j->jnl, AVA1_JNL_BATCH, body, w.len);
        if (!err) {
            pthread_mutex_lock(&j->mu);
            ava1_bits_set(&j->done, id);
            mark_proven(j, id, root);
            j->files_done++;
            name_settled_locked(j, 0);
            pthread_mutex_unlock(&j->mu);
        }
        pthread_mutex_unlock(&j->jnl_mu);
        if (err) {
            commit_fail(j, AVA1_ERR_IO, "journal append failed", err < 0 && err > -200 ? -err : EIO, 0);
            return;
        }
        HOOK(j, AVA1_HOOK_JOURNALED, id);
        /* only once the commit is journaled: until then a replay may still need the CVs */
        ob_path(j, id, ob, sizeof ob);
        (void)unlink(ob);
        HOOK(j, AVA1_HOOK_OB_UNLINKED, id);
        emit_durable(j, &r, 1, NULL, 0);
    }
}

/* Runs on a worker (or inline when the queue item could not be allocated). */
static void run_commit(ava1_job_t *j, uint32_t id) {
    uint64_t t0 = mono_us();
    commit_large(j, id);
    __atomic_add_fetch(&j->st_commit_us, mono_us() - t0, __ATOMIC_RELAXED);
    __atomic_add_fetch(&j->tot_commit_us, mono_us() - t0, __ATOMIC_RELAXED);
    pthread_mutex_lock(&j->mu);
    j->commits_inflight--;
    pthread_cond_broadcast(&j->cv);
    pthread_mutex_unlock(&j->mu);
}

int ava1_apply_too_late(const ava1_job_t *j) {
    return j->kind == AVA1_JOB_COPY && j->final_status == AVA1_STATUS_OK && (j->copy_late || j->finished);
}

/* Asked right before a copy puts the last of its work in place. 0 when it was cancelled before: nothing is put
 * there. Else no cancel stops it any more. Other jobs: always 1. */
static int copy_may_land(ava1_job_t *j) {
    int ok = 1;
    if (j->kind != AVA1_JOB_COPY) return 1;
    pthread_mutex_lock(&j->mu);
    if (j->stopping && !j->copy_late) ok = 0;
    else j->copy_late = 1;
    pthread_mutex_unlock(&j->mu);
    return ok;
}

/* commit_large on a worker: queued here, run by run_work. The queue item names the file;
 * `committing` (set under mu when it is queued) keeps the next scan from queueing it again. */
void ava1_apply_commit_ready(ava1_job_t *j) {
    uint32_t *snap, n, k;
    pthread_mutex_lock(&j->mu);
    snap = lfl_snapshot(j, &n);
    pthread_mutex_unlock(&j->mu);
    if (n == UINT32_MAX) return; /* out of memory: the next batch asks again */
    for (k = 0; k < n && !j->finished; k++) {
        uint32_t i = snap[k];
        ava1_lfile_t *lf;
        int ready;
        ava1_work_t *w;
        pthread_mutex_lock(&j->mu);
        lf = j->lf[i]; /* the same lf the snapshot saw: only a commit or a reset frees one, never this scan */
        /* Not while a worker opens it (a late duplicate chunk): that worker may be waiting in lf_slots,
         * which runs queued commits itself, and this commit's own open would wait on that `opening`. */
        ready = lf && !lf->committed && !lf->committing && !lf->opening && !ava1_bits_get(&j->done, i) && lf->has_root &&
                lf->root_journaled && !lf->written.n &&
                !lf->writers && /* a late duplicate still being written: its batch asks again */
                (j->m.e[i].size == 0 || ava1_rset_covers(&lf->durable, 0, j->m.e[i].size));
        /* One worker at least does not read back: chunks, batches (the job thread waits for a worker) and with
         * them everything else would stand still for as long as the drive takes to read those files. */
        if (ready && j->readback && groups_of(j->m.e[i].size) >= 2 && j->commits_inflight && j->commits_inflight + 1 >= j->nworkers) {
            j->commit_again = 1;
            ready = 0;
        }
        if (ready) {
            lf->committing = 1;
            j->commits_inflight++;
        }
        pthread_mutex_unlock(&j->mu);
        if (!ready) continue;
        w = calloc(1, sizeof *w);
        if (!w) { /* run it here rather than lose it */
            run_commit(j, i);
            continue;
        }
        w->kind = AVA1_W_COMMIT;
        w->file_id = i;
        enqueue(j, w, 0);
    }
    free(snap);
}

/* ---- finishing --------------------------------------------------------------------- */

/* File `i` is in `tree` (the job's <root> or its .ava-part). Whatever it holds: a file that was finished is
 * its owner's to change. Only a path that does not exist is a no; any other failure to look is not. */
int ava1_apply_file_there(ava1_job_t *j, const char *tree, uint32_t i) {
    const char *rel = (j->flags & AVA1_JF_SINGLE_FILE) ? "" : ava1_mstore_path(&j->m, i);
    char p[PATH_CAP];
    struct stat st;
    int k;
    if (!rel) return 1;
    for (k = ava1_mstore_held(&j->m, rel); k >= 0; k--) { /* a held file: not yet released, or under its own name */
        if (snprintf(p, sizeof p, "%s%s%s%s", tree, *rel ? "/" : "", rel, k ? ".ava-hold" : "") >= (int)sizeof p) return 1;
        if (lstat(p, &st) != 0) {
            if (errno != ENOENT && errno != ENOTDIR) return 1;
            continue;
        }
        /* In a folder that was there, the file by its own name is the one from before, until the job's end puts the new one in
         * its place. Unless it is the new one: an earlier run got that far. */
        if (!k && ava1_mstore_held(&j->m, rel) && !ava1_own_tree(j) && !j->finished && !j->replay_done)
            return (uint64_t)st.st_size == j->m.e[i].size && ava1_has_time(j, &st, j->m.e[i].mtime);
        return 1;
    }
    return 0;
}

typedef struct {
    uint32_t stripes;
    const char *tree;
    ava1_bits_t *lost;
    pthread_mutex_t mu;
} missing_t;

static void missing_stripe(ava1_job_t *j, void *arg, uint32_t s) {
    missing_t *a = arg;
    uint32_t i;
    for (i = s; i < j->m.n && !j->stopping; i += a->stripes) {
        if (j->m.e[i].kind != AVA1_ENTRY_FILE || !ava1_bits_get(&j->done, i)) continue;
        ava1_job_worked(j);
        if (ava1_apply_file_there(j, a->tree, i)) continue;
        pthread_mutex_lock(&a->mu);
        ava1_bits_set(a->lost, i);
        pthread_mutex_unlock(&a->mu);
    }
}

int ava1_apply_missing(ava1_job_t *j, const char *tree, ava1_bits_t *lost) {
    missing_t a;
    int rc;
    memset(&a, 0, sizeof a);
    a.stripes = j->want_workers ? j->want_workers : 1;
    a.tree = tree;
    a.lost = lost;
    pthread_mutex_init(&a.mu, NULL);
    rc = ava1_apply_parallel(j, missing_stripe, &a, a.stripes);
    pthread_mutex_destroy(&a.mu);
    return j->stopping ? -1 : rc; /* not every file was looked at */
}

/* A staged tree is whole before it takes its place (SPEC.md 15.5): a finished file that somebody deleted ends
 * the job with an error. The journal stays open, so a resume finds the file missing and asks for it again
 * (13.4). 0 when the rename may go on. */
static int tree_not_whole(ava1_job_t *j) {
    ava1_bits_t lost;
    char msg[128]; /* as long as j->message */
    uint32_t i, n;
    if (ava1_bits_init(&lost, j->m.n) != 0) {
        ava1_apply_fail(j, AVA1_ERR_INTERNAL, "out of memory", 0, 0);
        return 1;
    }
    if (ava1_apply_missing(j, j->base, &lost) != 0) { /* stopping: nothing was decided */
        ava1_bits_free(&lost);
        return 1;
    }
    n = ava1_bits_count(&lost);
    for (i = 0; n && i < j->m.n && !ava1_bits_get(&lost, i); i++) {}
    if (n) {
        snprintf(msg, sizeof msg, "files deleted from .ava-part (%u, %.50s first)%s", (unsigned)n, ava1_mstore_path(&j->m, i),
                 j->kind == AVA1_JOB_COPY ? "" : "; a resume sends them again");
        ava1_text_clean(msg); /* a name cut to fit may end inside a character */
        ava1_apply_fail(j, AVA1_ERR_IO, msg, 0, 0);
    }
    ava1_bits_free(&lost);
    return n != 0;
}

static void finish(ava1_job_t *j) {
    const ava1_data_cfg_t *cfg = ava1_data_cfg();
    char parent[PATH_CAP];
    struct stat st;
    int e;
    /* A console copy or move: a move deletes its source once the job ends (SPEC.md §15.5), and what was
     * copied must be durable in place by then, not only in the log. */
    if (j->kind == AVA1_JOB_COPY && (e = ava1_pack_drain(j)) != 0) {
        /* EINTR: the job is stopping. Nothing was decided: journaling a terminal failure now would make a
         * resume see a failed job. */
        if (e != EINTR) ava1_apply_fail(j, AVA1_ERR_IO, "making the copied files durable failed", e, 1);
        return;
    }
    if (j->staged && !(j->flags & AVA1_JF_SINGLE_FILE)) {
        /* The sweep addresses files by path and the rename below moves them: settle first (the one
         * place the tail of a staged upload waits; merges and single files settle behind JobDone). */
        if ((e = ava1_pack_drain(j)) != 0) {
            if (e != EINTR) ava1_apply_fail(j, AVA1_ERR_IO, "making the last files durable failed", e, 1);
            return; /* EINTR: stopping, so no Done is journaled (the resume finishes the job) */
        }
        if (tree_not_whole(j)) return;
        parent_of(j->root, parent, sizeof parent);
        /* A held root is our own empty lock folder (SPEC.md §11.6): the rename below
         * replaces it only while it is still empty. */
        if (!j->dest_held && stat(j->root, &st) == 0) {
            ava1_apply_fail(j, AVA1_ERR_EXISTS,
                            j->kind == AVA1_JOB_COPY ? "the destination appeared during the copy"
                                                     : "the destination appeared during the upload; the files are in .ava-part", 0, 1);
            return;
        }
        {
            int sd = cfg->same_device ? cfg->same_device(j->base, parent) : -1; /* no hook = unknown */ /* only a definite 1 may rename */
            if (sd == 0) {
                ava1_apply_fail(j, AVA1_ERR_CROSS_DEVICE, "the destination is on another drive", 0, 1);
                return;
            }
            if (sd != 1) {
                ava1_apply_fail(j, AVA1_ERR_IO, "could not verify the destination drive", errno, 1);
                return;
            }
        }
        if (!copy_may_land(j)) return; /* cancelled: the job's end clears it */
        if (rename(j->base, j->root) != 0) {
            e = errno;
            if (in_the_way(e))
                ava1_apply_fail(j, AVA1_ERR_EXISTS,
                                j->kind == AVA1_JOB_COPY ? "the destination is not empty"
                                                         : "the destination is not empty; the files are in .ava-part", e, 1);
            else ava1_apply_fail(j, AVA1_ERR_IO, "renaming the finished folder failed", e, 1);
            return;
        }
        j->landed = 1;
        HOOK(j, AVA1_HOOK_RENAMED, UINT32_MAX);
        e = ava1_apply_fault ? ava1_apply_fault(j, AVA1_HOOK_DIR_SYNCED, UINT32_MAX) : 0;
        if (!e) e = sync_dir(parent);
        if (e) {
            int held = release_held(j, j->root); /* the game's metadata too, or the finished game is never seen */
            if (held) {
                ava1_apply_fail(j, AVA1_ERR_IO, "placing the game's param file failed", held, 1);
                return;
            }
            /* The tree is in place and complete; only the rename's own durability is in
             * doubt. Reporting ERR_IO would make the sender resend a finished tree. */
            ava1_apply_fail(j, j->kind == AVA1_JOB_COPY ? AVA1_ERR_IO : AVA1_STATUS_OK,
                            "the folder is in place; syncing its parent failed", e, 1);
            return;
        }
        HOOK(j, AVA1_HOOK_DIR_SYNCED, UINT32_MAX);
        if (cfg->crash_at == AVA1_CRASH_STAGED_RENAMED) {
            ava1_apply_crash(j);
            return;
        }
    }
    /* The sweep knows a held file by its .ava-hold name: a merge that has one settles before the rename, or
     * the sweep would make the file again under that name and never sync the one in place. */
    if (!j->staged && has_held(j) && (e = ava1_pack_drain(j)) != 0) {
        if (e != EINTR) ava1_apply_fail(j, AVA1_ERR_IO, "making the last files durable failed", e, 1);
        return;
    }
    if (!copy_may_land(j)) return;
    /* Last, with every other file in place: the game's metadata (see ava1_mstore_held). A staged
     * tree has just been renamed to the root; a merge wrote into it all along. */
    if ((e = release_held(j, j->staged ? j->root : j->base)) != 0) {
        ava1_apply_fail(j, AVA1_ERR_IO, "placing the game's param file failed", e, 1);
        return;
    }
    ava1_apply_fail(j, AVA1_STATUS_OK, "", 0, 1); /* the success path: see ava1_apply_fail */
}

void ava1_apply_finish_landed(ava1_job_t *j) {
    char parent[PATH_CAP];
    int err;
    j->landed = 1;
    (void)copy_may_land(j);
    parent_of(j->root, parent, sizeof parent);
    err = release_held(j, j->root); /* stopped after the staging rename, before the release */
    if (err) {
        ava1_apply_fail(j, AVA1_ERR_IO, "placing the game's param file failed", err, 1);
        return;
    }
    err = sync_dir(parent);
    if (err) ava1_apply_fail(j, AVA1_ERR_IO, "syncing the landed folder failed", err, 1);
    else ava1_apply_fail(j, AVA1_STATUS_OK, "", 0, 1);
}

/* Forgets every range written and not yet synced: it is in no map, so it is sent again. Caller holds j->mu. */
static void drop_written_locked(ava1_job_t *j) {
    uint32_t *snap, n, k, i;
    if (!j->lf) return;
    snap = lfl_snapshot(j, &n);
    if (n == UINT32_MAX) { /* out of memory: clear them all, as before the index */
        for (i = 0; i < j->m.n; i++)
            if (j->lf[i]) ava1_rset_clear(&j->lf[i]->written);
    } else {
        for (k = 0; k < n; k++) ava1_rset_clear(&j->lf[snap[k]]->written);
    }
    free(snap);
}

int ava1_apply_quiesce(ava1_job_t *j) {
    uint32_t i;
    int pend, ok, drain, rc = 0;
    pthread_mutex_lock(&j->mu);
    while ((j->q_len || j->busy || j->rb_live_run) && !j->stopping) { /* live reads too: the ids may move */
        /* A worker may be waiting in pend_add for room: make it, or nobody ever will. */
        int can = j->prepared && !j->finished && !j->final_status;
        /* In pend_add, or in lf_slots, where files with ranges not yet synced hold every descriptor. */
        int sync = j->pend_n != 0 || (j->lf_wait && (j->unsynced_bytes || j->roots_new));
        if (!can && j->lf_wait) drop_written_locked(j);
        if (sync && !can) {
            for (i = 0; i < j->pend_n; i++) {
                if (j->pend_fd[i] >= 0) close(j->pend_fd[i]); /* unsynced: sent again */
                else pack_unref_locked(j, j->pend_loc[i].seg, j->pend_loc[i].len);
            }
            ava1_pend_release(j->pend_n_fd);
            j->pend_n = j->pend_n_fd = 0;
            pthread_cond_broadcast(&j->cv);
        }
        pthread_mutex_unlock(&j->mu);
        if (sync && can) sync_batch(j);
        else ava1_platform_sleep_ms(2);
        pthread_mutex_lock(&j->mu);
    }
    pend = j->pend_n || j->unsynced_bytes || j->roots_new;
    ok = j->prepared && !j->finished && !j->final_status && !j->stopping;
    pthread_mutex_unlock(&j->mu);
    if (pend && ok) sync_batch(j);
    /* A changed manifest renumbers files: nothing may stay unswept, or the queue would name other files. That
     * holds for a job that failed meanwhile too (a worker's write): it keeps its old manifest. */
    pthread_mutex_lock(&j->mu);
    drain = ok || j->unswept_n;
    pthread_mutex_unlock(&j->mu);
    if (drain) rc = ava1_pack_drain(j);
    pthread_mutex_lock(&j->mu);
    if (!rc && j->stopping) rc = EINTR;
    if (!rc && j->final_status && !j->finished) rc = EIO;
    pthread_mutex_unlock(&j->mu);
    /* Whatever could not be made durable is dropped: it is not in the map, so it is sent again. */
    pthread_mutex_lock(&j->mu);
    for (i = 0; i < j->pend_n; i++) {
        if (j->pend_fd[i] >= 0) close(j->pend_fd[i]);
        else pack_unref_locked(j, j->pend_loc[i].seg, j->pend_loc[i].len);
    }
    ava1_pend_release(j->pend_n_fd);
    j->pend_n = j->pend_n_fd = 0;
    drop_written_locked(j);
    j->unsynced_bytes = 0;
    pthread_mutex_unlock(&j->mu);
    return rc;
}

static int all_done(ava1_job_t *j) {
    int d;
    pthread_mutex_lock(&j->mu);
    d = j->prepared && !j->finished && !j->final_status && j->files_done >= j->m.files && j->pend_n == 0 && j->q_len == 0 && j->busy == 0;
    pthread_mutex_unlock(&j->mu);
    return d;
}

static void tune_workers(ava1_job_t *j, uint64_t now) {
    uint8_t want;
    double secs = (double)(now - j->tune_ms) / 1000.0;
    pthread_mutex_lock(&j->mu);
    want = ava1_wtune_step(&j->tune, secs > 0 ? j->applied_since_tune / secs : 0,
                           j->tune_ticks && j->tune_busy * 2 >= j->tune_ticks);
    j->applied_since_tune = 0;
    j->tune_ticks = j->tune_busy = 0;
    pthread_mutex_unlock(&j->mu);
    j->tune_ms = now;
    if (want > j->nworkers) (void)add_workers(j, want);
    pthread_mutex_lock(&j->mu);
    j->want_workers = want <= j->nworkers ? want : j->nworkers;
    pthread_cond_broadcast(&j->cv);
    pthread_mutex_unlock(&j->mu);
}

/* Issue #1049: a console-local copy says how fast it writes as it goes, so a copy that slows down
 * shows when and how much in the log. Every minute for the first hour, then every ten minutes. */
#define PROGRESS_MS 60000u
#define PROGRESS_LATE_MS 600000u
#define PROGRESS_FAST_LINES 60u
static void log_copy_progress(ava1_job_t *j, uint64_t now) {
    uint64_t got, ms = now - j->prog_ms, all_ms = (mono_us() - j->start_us) / 1000u;
    pthread_mutex_lock(&j->mu);
    got = j->bytes_received;
    pthread_mutex_unlock(&j->mu);
    fprintf(stderr,
            "[ava1] job %02x%02x%02x%02x: copy: %llu of %llu MiB written, %.0f MB/s over the last %llu s, %.0f MB/s "
            "since the start\n",
            j->id[0], j->id[1], j->id[2], j->id[3], (unsigned long long)(got >> 20), (unsigned long long)(j->m.bytes >> 20),
            ms ? (double)(got - j->prog_bytes) / 1000.0 / (double)ms : 0.0, (unsigned long long)(ms / 1000u),
            all_ms ? (double)got / 1000.0 / (double)all_ms : 0.0);
    j->prog_ms = now;
    j->prog_bytes = got;
    j->prog_lines++;
}

/* One line of stderr.log per ten seconds of batches: where this job's time goes. */
static void log_stats(ava1_job_t *j, uint64_t now) {
    double b = (double)j->st_batches;
    j->st_log_ms = now;
    fprintf(stderr,
            "[ava1] job %02x%02x%02x%02x: %u/%u files, %llu batches (%.0f files each), per batch ms: "
            "scan %.2f data %.1f dirs %.1f journal %.1f commit %.1f; %llu compactions %.1f ms total; "
            "%u large in flight\n",
            j->id[0], j->id[1], j->id[2], j->id[3], j->files_done, j->m.files,
            (unsigned long long)j->st_batches, (double)j->st_files / b, (double)j->st_scan_us / b / 1000.0,
            (double)j->st_data_us / b / 1000.0, (double)j->st_dirs_us / b / 1000.0,
            (double)j->st_jnl_us / b / 1000.0, (double)j->st_commit_us / b / 1000.0,
            (unsigned long long)j->st_compacts, (double)j->st_compact_us / 1000.0, j->lfl_n);
    j->st_batches = j->st_files = j->st_data_us = j->st_dirs_us = j->st_jnl_us = j->st_scan_us = 0;
    j->st_commit_us = j->st_compact_us = j->st_compacts = 0;
}

/* Durable-by-log (§3.3): queues a sweep when a logged file is old enough (every one once the job has
 * ended: nothing more is coming), and removes the pack segments when the last file is swept. */
static void maybe_sweep(ava1_job_t *j, uint64_t now) {
    const ava1_data_cfg_t *cfg = ava1_data_cfg();
    int want = 0, settle = 0;
    ava1_work_t *w;
    pthread_mutex_lock(&j->mu);
    if (!j->stopping && j->usw_n && !j->sweep_queued && now >= j->sweep_retry_ms &&
        (j->finished || j->final_status || now - j->usw[j->usw_head].t_ms >= cfg->sweep_age_ms)) {
        j->sweep_queued++;
        want = 1;
    }
    /* `busy`: a worker that saw the job still running may be appending a record (pack_append); a later one sees `finished`. */
    if (j->finished && !j->busy && !j->usw_n && !j->unswept_n && !j->sweeps_inflight && !j->settled && j->npsegs) settle = 1;
    pthread_mutex_unlock(&j->mu);
    if (settle) {
        pack_forget_all(j);
        pthread_mutex_lock(&j->mu);
        j->settled = 1;
        pthread_mutex_unlock(&j->mu);
        ava1_apply_status(j); /* the last one: unswept is gone, a waiting sender may report */
    }
    if (!want) return;
    w = calloc(1, sizeof *w);
    if (!w) {
        pthread_mutex_lock(&j->mu);
        j->sweep_queued--;
        pthread_mutex_unlock(&j->mu);
        return;
    }
    w->kind = AVA1_W_SWEEP;
    enqueue(j, w, 0);
}

#define OTHERS_FRAMES 16u /* so many of other jobs in a row: two for each of eight lanes */

/* Review 006 #2: 1 when a receiving job has made no progress for its deadline although its sender is
 * attached and owes bytes. A Ping is a byte, so the connection's liveness cannot see a sender whose data
 * pump is wedged (a source read stuck on a network share); this can. The clock only runs while we are
 * waiting on the sender alone: nothing queued, applying or waiting for a sync batch (a slow drive is
 * never a stall), and restarts on every frame, root, write or batch (the signature below). A resumed job (decided once, see `resumed`) gets the long limit: its sender may hash what it will not resend for a
 * long time without producing a frame. */
static int progress_stalled(ava1_job_t *j, uint64_t now) {
    const ava1_data_cfg_t *cfg = ava1_data_cfg();
    uint64_t sig, frames, gen;
    int owed, ready, attached, no_list;
    pthread_mutex_lock(&j->cmu);
    frames = j->frames_in;
    ready = j->ready;
    attached = j->attached;
    gen = j->att_gen;
    no_list = attached && j->answer_gen != gen && !j->in_head; /* it opened the job, and its file list is not all here */
    pthread_mutex_unlock(&j->cmu);
    pthread_mutex_lock(&j->mu);
    /* Once per attach, not per re-arm: a reattached job that already holds durable work is a resume. */
    if (gen != j->prog_gen) {
        j->prog_gen = gen;
        j->prog_armed = 0; /* another session, which counts from zero */
        if (j->bytes_durable || j->files_done) j->resumed = 1;
    }
    owed = j->kind == AVA1_JOB_UPLOAD && !j->role && j->prepared && !j->finished && !j->final_status &&
           !j->stopping && j->files_done + j->pend_n < j->m.files && !j->q_len && !j->busy && !j->pend_n &&
           !j->unsynced_bytes && !j->roots_new;
    sig = frames + j->bytes_received + j->bytes_durable + j->files_done;
    no_list = no_list && j->kind == AVA1_JOB_UPLOAD && !j->role && !j->finished && !j->final_status && !j->stopping &&
              !j->ev_end && !j->ev_resume;
    pthread_mutex_unlock(&j->mu);
    if (no_list != j->prog_list) { /* another thing is waited for now: its time begins */
        j->prog_list = no_list;
        j->prog_armed = 0;
    }
    if (!no_list && (!owed || !ready || !attached)) {
        j->prog_armed = 0;
        return 0;
    }
    if (!j->prog_armed || sig != j->prog_sig) {
        if (!j->prog_armed) {
            uint32_t fresh = cfg->progress_ms ? cfg->progress_ms : AVA1_PROGRESS_MS;
            uint32_t resume = cfg->resume_progress_ms ? cfg->resume_progress_ms : AVA1_RESUME_PROGRESS_MS;
            pthread_mutex_lock(&j->mu);
            /* The list itself is ready when the job is opened: it keeps coming, or it never will. */
            j->prog_limit_ms = j->resumed && !no_list ? resume : fresh;
            pthread_mutex_unlock(&j->mu);
        }
        j->prog_armed = 1;
        j->prog_sig = sig;
        j->prog_at_ms = now;
        (void)ava1_data_arriving(j, &j->prog_frames);
        return 0;
    }
    /* On a slow link one frame can take longer to arrive than the whole limit. Whose it is shows only at its end: it may be another
     * job's, and is no sign of life any more when one frame after the other was. */
    if (now - j->prog_look_ms >= 500u) {
        uint64_t frames, rx = ava1_data_arriving(j, &frames);
        j->prog_look_ms = now;
        if (rx != j->prog_rx) {
            j->prog_rx = rx;
            if (frames - j->prog_frames < OTHERS_FRAMES) j->prog_at_ms = now;
        }
    }
    return now - j->prog_at_ms >= j->prog_limit_ms;
}

/* Caller holds j->mu. Every byte of the job is written: the next batch has nothing more to wait for, and a job of one small file
 * need not take a quarter of a second. (Wrong now and then, it costs a batch too many.) */
static int all_here(const ava1_job_t *j) {
    uint32_t k, left, whole = 0;
    if (j->q_len || j->busy) return 0;
    if (j->files_done + j->pend_n >= j->m.files) return 1;
    left = j->m.files - j->files_done - j->pend_n; /* large ones: those written to their end, whose roots are here */
    if (j->lfl_all || j->lfl_n > 16 || left > j->lfl_n) return 0;
    for (k = 0; k < j->lfl_n; k++) {
        const ava1_lfile_t *lf = j->lf[j->lfl[k]];
        whole += lf && lf->has_root && !lf->writers && ava1_rset_covered(&lf->written) + ava1_rset_covered(&lf->durable) >= j->m.e[j->lfl[k]].size;
    }
    return whole >= left;
}

static void *job_main(void *arg) {
    ava1_job_t *j = arg;
    for (;;) {
        uint64_t now;
        int ev, batch, failed, again, fail_journal = 0;
        uint16_t fail_status = 0;
        char fail_msg[sizeof j->message];
        ava1_platform_sleep_ms(TICK_MS);
        now = ava1_mono_ms();
        pthread_mutex_lock(&j->mu);
        if (j->stopping) {
            pthread_mutex_unlock(&j->mu);
            break;
        }
        j->ticks++;
        j->tune_ticks++;
        if (j->q_len) {
            j->q_busy_ticks++;
            j->tune_busy++;
        }
        ev = j->ev_end || j->ev_resume;
        rb_pace(j, now);
        failed = !j->finished && j->final_status != 0; /* a worker's failure (worker_fail) */
        if (failed) {
            fail_status = j->final_status;
            fail_journal = j->fail_journal;
            memcpy(fail_msg, j->message, sizeof fail_msg);
        }
        again = j->commit_again;
        j->commit_again = 0;
        batch = j->prepared && !j->finished && !failed && !__atomic_load_n(&ava1_apply_hold_batches, __ATOMIC_SEQ_CST) &&
                ((j->pend_n && (j->pend_n >= j->batch_max || ava1_pend_full())) || j->unsynced_bytes >= BATCH_BYTES ||
                 (j->lf_wait && (j->unsynced_bytes || j->roots_new)) || /* workers wait for a descriptor slot */
                 ((j->pend_n || j->unsynced_bytes || j->roots_new) && (now - j->last_batch_ms >= BATCH_MS || all_here(j))));
        pthread_mutex_unlock(&j->mu);
        if (failed) ava1_apply_fail(j, fail_status, fail_msg, 0, fail_journal);
        else if (progress_stalled(j, now)) {
            fprintf(stderr, "[ava1] job %02x%02x%02x%02x: no progress for %u s while the sender is connected\n",
                    j->id[0], j->id[1], j->id[2], j->id[3], j->prog_limit_ms / 1000u);
            /* The journal stays open: the sender resumes it. */
            ava1_apply_fail(j, AVA1_ERR_STALLED,
                            j->prog_list ? "progress stalled: the sender's file list did not come"
                                         : "progress stalled: the sender sent no data", 0, 0);
        }
        ava1_data_give_credit(j, 1);
        if (ev && j->on_events) j->on_events(j);
        if (j->on_tick) j->on_tick(j);
        if (j->stopping) continue; /* it may have ended the job (a copy that failed) */
        maybe_sweep(j, now);
        if (batch) {
            sync_batch(j);
            j->last_batch_ms = now;
            if (!j->stopping) ava1_apply_commit_ready(j);
            if (!j->stopping) rb_live_kick(j); /* after the commits: a file about to commit is read back there */
        } else if (again && !failed && !j->finished && !j->stopping) {
            ava1_apply_commit_ready(j);
        }
        if (j->timing && j->st_batches && now - j->st_log_ms >= 10000) log_stats(j, now);
        if (all_done(j)) finish(j);
        if (now - __atomic_load_n(&j->status_ms, __ATOMIC_RELAXED) >= 250) {
            __atomic_store_n(&j->status_ms, now, __ATOMIC_RELAXED);
            /* while files settle behind JobDone the sender still reads Status (its `unswept`) */
            if (!j->finished || j->unswept_n) ava1_apply_status(j);
        }
        if (j->prepared && !j->finished && !j->stopping) expire_root_waits(j, now);
        if (now - j->tune_ms >= 2000 && j->prepared && !j->finished) tune_workers(j, now);
        if (j->kind == AVA1_JOB_COPY && j->prepared && !j->finished &&
            now - j->prog_ms >= (j->prog_lines < PROGRESS_FAST_LINES ? PROGRESS_MS : PROGRESS_LATE_MS))
            log_copy_progress(j, now);
    }
    return NULL;
}

int ava1_apply_start(ava1_job_t *j) {
    const ava1_data_cfg_t *cfg = ava1_data_cfg();
    ava1_wtune_init(&j->tune, cfg->workers_start, cfg->workers_min, cfg->workers_max);
    j->batch_max = 256;
    j->start_us = mono_us();
    j->timing = ava1_send_timing_enabled();
    j->tune_ms = j->last_batch_ms = j->last_batch_end_ms = j->prog_ms = ava1_mono_ms();
    __atomic_store_n(&j->status_ms, j->tune_ms, __ATOMIC_RELAXED); /* the heartbeat looks at it from now on */
    if (add_workers(j, cfg->workers_start) != 0 && j->nworkers == 0) return -1;
    j->want_workers = j->nworkers;
    if (ava1_thread_start(job_main, j, &j->thread) != 0) return -1;
    j->thread_started = 1;
    return 0;
}
