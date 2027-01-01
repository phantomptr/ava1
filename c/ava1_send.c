#include "ava1_send.h"

#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#include "ava1_apply.h"
#include "ava1_b3.h"
#include "ava1_events.h"
#include "ava1_internal.h"
#include "ava1_data.h"
#include "ava1_platform.h"
#include "ava1_server.h"
#include "ava1_thread.h"

#define READ_AHEAD (32u << 20)
/* The most window the sender uses, whatever the receiver grants: frames in flight stay in memory
 * until their Received, so the window is what bounds them. A version 1 receiver grants 64 MiB
 * (SPEC.md §12.4); credit past this is left unused, never refused. */
#define WINDOW_MAX (64ull << 20)
#define CHUNK_MAX (4u << 20)
#define BUNDLE (1u << 20)
#define SMALL_FIRST 8u /* chunks of one group at the start of a session */
#define BUNDLE_WAIT_US 250000u /* a bundle that is not full goes out when its first file has waited this long */

/* The settings of ava1_data_cfg_t, 0 = the default. */
static uint32_t cfg_chunk(void) {
    uint32_t c = ava1_data_cfg()->send_chunk & ~(uint32_t)(AVA1_GROUP_LEN - 1);
    if (!ava1_data_cfg()->send_chunk || c > CHUNK_MAX) return CHUNK_MAX;
    return c ? c : AVA1_GROUP_LEN; /* whole verification groups */
}

static uint64_t cfg_window(void) {
    uint64_t v = ava1_data_cfg()->send_window, frame = cfg_chunk();
    if (!v || v > WINDOW_MAX) return WINDOW_MAX;
    /* A frame larger than the window would never go out. */
    if (frame < BUNDLE) frame = BUNDLE;
    if (frame < ava1_data_cfg()->cutoff) frame = ava1_data_cfg()->cutoff;
    frame += 64u << 10; /* its header, and a bundle's last record's path */
    return v < frame ? frame : v;
}

static uint64_t cfg_ahead(void) { return ava1_data_cfg()->send_ahead ? ava1_data_cfg()->send_ahead : READ_AHEAD; }

static uint64_t now_us(void) {
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (uint64_t)t.tv_sec * 1000000u + (uint64_t)t.tv_nsec / 1000u;
}

uint32_t ava1_send_test_fail_sends;
uint32_t ava1_send_test_fail_writer_starts;
uint32_t ava1_send_test_retry_gap_ms;
uint32_t ava1_send_test_walk_gap_ms;
uint64_t ava1_send_test_chunk_bytes;

/* ---- the reader --------------------------------------------------------------------- */

static int src_path(const ava1_reader_t *r, uint32_t id, char *out, size_t cap) {
    if (r->single) return snprintf(out, cap, "%s", r->src_root) >= (int)cap ? -1 : 0;
    return snprintf(out, cap, "%s/%s", r->src_root, ava1_mstore_path(&r->j->m, id)) >= (int)cap ? -1 : 0;
}

int ava1_pread_all(int fd, uint8_t *p, size_t n, uint64_t off) {
    while (n) {
        ssize_t k = pread(fd, p, n, (off_t)off);
        if (k < 0 && errno == EINTR) continue;
        if (k <= 0) return k == 0 ? -EIO : -errno;
        p += k;
        n -= (size_t)k;
        off += (uint64_t)k;
    }
    return 0;
}

void ava1_read_failed(const ava1_reader_t *r, char *out, size_t cap) {
    const char *p = r->at && !r->single ? ava1_mstore_path(&r->j->m, r->at - 1) : NULL;
    const size_t l = p ? strlen(p) : 0;
    if (!l) snprintf(out, cap, "reading the source failed");
    else if (l > 56) snprintf(out, cap, "reading the source failed at ...%s", p + l - 56);
    else snprintf(out, cap, "reading the source failed at %s", p);
}

typedef ava1_stamp_t stamp_t;

static int stamp_of(int fd, stamp_t *s) {
    struct stat st;
    memset(&st, 0, sizeof st); /* a platform may leave out what it does not know */
    if (fstat(fd, &st) != 0) return -1;
    s->size = (int64_t)st.st_size;
    s->dev = (uint64_t)st.st_dev;
    s->ino = (uint64_t)st.st_ino;
#ifdef __APPLE__
    s->csec = (int64_t)st.st_ctimespec.tv_sec;
    s->cnsec = (int64_t)st.st_ctimespec.tv_nsec;
#else
    s->csec = (int64_t)st.st_ctim.tv_sec;
    s->cnsec = (int64_t)st.st_ctim.tv_nsec;
#endif
#ifdef __APPLE__
    s->sec = (int64_t)st.st_mtimespec.tv_sec;
    s->nsec = (int64_t)st.st_mtimespec.tv_nsec;
#else
    s->sec = (int64_t)st.st_mtim.tv_sec;
    s->nsec = (int64_t)st.st_mtim.tv_nsec;
#endif
    return 0;
}

/* Whether the file is still the one `was` was taken of; a file that cannot be asked counts as unchanged. */
static int stamp_same(int fd, const stamp_t *was) {
    stamp_t now;
    return stamp_of(fd, &now) != 0 || (now.size == was->size && now.sec == was->sec && now.nsec == was->nsec);
}

uint32_t ava1_send_test_read_gap_ms;
uint32_t ava1_send_test_small_reads;

static void test_read_gap(void) {
    uint32_t ms = __atomic_load_n(&ava1_send_test_read_gap_ms, __ATOMIC_SEQ_CST);
    if (ms) ava1_platform_sleep_ms(ms);
}

/* Reads a small file whole. One that is written to meanwhile is read again, so that what is sent is one
 * version of it; *changed is set when it never held still. */
#define SMALL_TRIES 4
static int read_small(int fd, uint8_t *buf, size_t size, int *changed) {
    stamp_t was = { .size = 0 };
    int i, rc;
    *changed = 0;
    for (i = 0; i < SMALL_TRIES; i++) {
        int known = stamp_of(fd, &was) == 0;
        if ((rc = ava1_pread_all(fd, buf, size, 0)) != 0) return rc;
        __atomic_add_fetch(&ava1_send_test_small_reads, 1, __ATOMIC_SEQ_CST);
        test_read_gap();
        if (!known || stamp_same(fd, &was)) return 0;
    }
    *changed = 1;
    return 0;
}

/* Flushes the bundle being built: encodes Bundle{job, records} and hands it over. */
static int flush_bundle(ava1_reader_t *r, ava1_w_t *recs) {
    ava1_bundle_t b;
    ava1_w_t w;
    size_t cap = recs->len + 64;
    uint8_t *msg;
    if (recs->len == 0) return 0;
    msg = malloc(cap);
    if (!msg) return -ENOMEM;
    memset(&b, 0, sizeof b);
    memcpy(b.job_id, r->j->id, 16);
    b.records = recs->buf;
    b.records_len = (uint32_t)recs->len;
    ava1_w_init(&w, msg, cap);
    if (ava1_bundle_encode(&b, &w) != 0) {
        free(msg);
        return -EIO;
    }
    recs->len = 0;
    return r->put(r->ctx, AVA1_TYPE_BUNDLE, msg, w.len);
}

void (*ava1_send_test_damage)(uint32_t id, uint64_t off, uint8_t *data, size_t len);

/* An encoded Chunk, malloc'd; `cvs`: what its groups hash to, NULL to say nothing. 0 or -errno. */
static int chunk_msg(const ava1_job_t *j, uint32_t id, uint64_t off, const uint8_t *data, size_t len, const uint8_t *cvs,
                     uint8_t **out, size_t *out_len) {
    ava1_chunk_t c;
    ava1_w_t w;
    size_t n = cvs ? (len + AVA1_GROUP_LEN - 1) / AVA1_GROUP_LEN * 32u : 0, cap = len + n + 64;
    uint8_t *msg = malloc(cap);
    if (!msg) return -ENOMEM;
    memset(&c, 0, sizeof c);
    memcpy(c.job_id, j->id, 16);
    c.file_id = id;
    c.offset = off;
    c.data = data;
    c.data_len = (uint32_t)len;
    c.has_cvs = cvs != NULL;
    c.cvs = cvs;
    c.cvs_len = (uint32_t)n;
    ava1_w_init(&w, msg, cap);
    if (ava1_chunk_encode(&c, &w) != 0) {
        free(msg);
        return -EIO;
    }
    if (cvs && ava1_send_test_damage) {
        ava1_chunk_t in; /* its data, where it lies in the message */
        if (ava1_chunk_decode(msg, w.len, &in) == 0) ava1_send_test_damage(id, off, msg + (in.data - msg), len);
    }
    *out = msg;
    *out_len = w.len;
    return 0;
}

static int send_chunk(ava1_reader_t *r, uint32_t id, uint64_t off, const uint8_t *data, size_t len, const uint8_t *cvs) {
    uint8_t *msg;
    size_t n;
    int rc = chunk_msg(r->j, id, off, data, len, r->cvs ? cvs : NULL, &msg, &n);
    return rc ? rc : r->put(r->ctx, AVA1_TYPE_CHUNK, msg, n);
}

/* What each group of `d`, bytes [off, off + len) of a file of `size` bytes, hashes to: its chaining value, or the
 * file's root when it has one group. */
static void hash_groups(uint64_t size, uint64_t off, const uint8_t *d, size_t len, uint8_t (*out)[32]) {
    size_t at;
    if (size <= AVA1_GROUP_LEN) {
        ava1_b3_hash(d, len, out[0]);
        return;
    }
    for (at = 0; at < len; at += AVA1_GROUP_LEN)
        ava1_b3_group_cv(d + at, len - at < AVA1_GROUP_LEN ? len - at : AVA1_GROUP_LEN, (off + at) / AVA1_GROUP_LEN,
                         out[at / AVA1_GROUP_LEN]);
}

static void root_of(uint8_t (*cvs)[32], uint64_t n, uint8_t root[32]) {
    if (n >= 2) ava1_b3_root_from_cvs((const uint8_t (*)[32])cvs, n, root);
    else memcpy(root, cvs[0], 32);
}

/* ---- hashes kept between sessions (SPEC.md §12.10) ----
 * A file's root needs the hash of every group, also of those an earlier session has sent. Read again on every
 * reconnect, a link that is cut more often than that takes would never send another byte. So the hashes of the
 * files read last are kept, each with the version of the file it was read of: what a file is, is told by its path
 * and stamp. Taken for a version it is not, it would hide that the file was replaced: what the receiver has of the old one
 * and these hashes agree. So the change time and the file's number count too, which no program sets back; and as some
 * drives have neither (exFAT), a few of the blocks are read again before the rest is believed (still_same). */
#define KEEP_FILES 8u
#define KEEP_BYTES (8u << 20) /* 32 bytes for each MiB of a file: 256 GiB of files */
#define KEEP_GROUPS_MIN 8u    /* a smaller file is read again sooner than looked up */

static struct {
    pthread_mutex_t mu;
    uint64_t clock;
    struct {
        char *path; /* NULL: free */
        stamp_t was;
        uint64_t n, used;
        uint32_t cut; /* check_due */
        uint8_t (*cvs)[32]; /* all zero: not known */
    } e[KEEP_FILES];
} K = { .mu = PTHREAD_MUTEX_INITIALIZER };

uint64_t ava1_send_test_read_bytes;

static void keep_drop_locked(uint32_t i) {
    free(K.e[i].path);
    free(K.e[i].cvs);
    memset(&K.e[i], 0, sizeof K.e[i]);
}

void ava1_send_forget_hashes(void) {
    uint32_t i;
    pthread_mutex_lock(&K.mu);
    for (i = 0; i < KEEP_FILES; i++) keep_drop_locked(i);
    pthread_mutex_unlock(&K.mu);
}

static void hashes_save(const char *path, const stamp_t *was, uint8_t (*cvs)[32], uint64_t n) {
    uint32_t i, at = 0, cut = 0;
    uint64_t sum;
    char *p;
    uint8_t(*c)[32];
    if (n < KEEP_GROUPS_MIN || n > KEEP_BYTES / 32u) return;
    p = strdup(path);
    c = malloc((size_t)n * 32u);
    if (!p || !c) {
        free(p);
        free(c);
        return;
    }
    memcpy(c, cvs, (size_t)n * 32u);
    pthread_mutex_lock(&K.mu);
    for (i = 0; i < KEEP_FILES; i++)
        if (K.e[i].path && strcmp(K.e[i].path, path) == 0) {
            cut = K.e[i].cut;
            keep_drop_locked(i);
        }
    for (;;) { /* the one used longest ago goes while there is no room */
        for (i = 0, at = 0, sum = 0; i < KEEP_FILES; i++) {
            sum += K.e[i].n * 32u;
            if (!K.e[i].path) continue;
            if (!K.e[at].path || K.e[i].used < K.e[at].used) at = i;
        }
        for (i = 0; i < KEEP_FILES && K.e[i].path; i++) {}
        if (i < KEEP_FILES && sum + n * 32u <= KEEP_BYTES) break;
        keep_drop_locked(at);
    }
    K.e[i].path = p;
    K.e[i].was = *was;
    K.e[i].n = n;
    K.e[i].cvs = c;
    K.e[i].cut = cut;
    K.e[i].used = ++K.clock;
    pthread_mutex_unlock(&K.mu);
}

/* Fills `cvs` with what is known of this version of the file. */
static void hashes_load(const char *path, const stamp_t *is, uint8_t (*cvs)[32], uint64_t n) {
    uint32_t i;
    pthread_mutex_lock(&K.mu);
    for (i = 0; i < KEEP_FILES; i++)
        if (K.e[i].path && K.e[i].n == n && K.e[i].was.size == is->size && K.e[i].was.sec == is->sec &&
            K.e[i].was.nsec == is->nsec && K.e[i].was.csec == is->csec && K.e[i].was.cnsec == is->cnsec &&
            K.e[i].was.ino == is->ino && K.e[i].was.dev == is->dev && strcmp(K.e[i].path, path) == 0) {
            memcpy(cvs, K.e[i].cvs, (size_t)n * 32u);
            K.e[i].used = ++K.clock;
        }
    pthread_mutex_unlock(&K.mu);
}

/* A file without a date (the saves of a Switch) does not tell its versions apart. Its hashes are kept all the same, or a link that
 * is cut more often than the file takes would never get it: more of it is looked at again, and check_believed reads the rest. */
static int dateless(const stamp_t *was) { return !was->sec && !was->nsec && !was->csec; }

/* Whether the file still has the bytes its kept hashes are of: `looks` of the known blocks, the first and the last among them. */
static int still_same(int fd, uint64_t size, const uint8_t (*cvs)[32], const uint8_t *had, uint64_t n, uint8_t *buf, uint32_t looks) {
    uint64_t g, known = 0, k = 0;
    uint32_t i = 0;
    for (g = 0; g < n; g++) known += had[g] != 0;
    if (looks > known) looks = (uint32_t)known;
    for (g = 0; g < n && i < looks; g++) {
        const uint64_t at = g * AVA1_GROUP_LEN, len = size - at < AVA1_GROUP_LEN ? size - at : AVA1_GROUP_LEN;
        uint8_t cv[1][32];
        if (!had[g] || k++ != (looks > 1 ? (known - 1) * i / (looks - 1) : 0)) continue;
        i++;
        if (ava1_pread_all(fd, buf, (size_t)len, at) != 0) return 0;
        hash_groups(size, at, buf, (size_t)len, cv);
        if (memcmp(cv[0], cvs[g], 32) != 0) return 0;
    }
    return 1;
}

#define CHECKS_CUT 2u /* a check that was cut off so often is not begun again */

/* Whether the whole check of a file without a date is to be made (1), which counts as cut off until `over`. */
static int check_due(const char *path, int over) {
    uint32_t i;
    int due = 1;
    pthread_mutex_lock(&K.mu);
    for (i = 0; i < KEEP_FILES; i++)
        if (K.e[i].path && strcmp(K.e[i].path, path) == 0) {
            if (over) K.e[i].cut = 0;
            else if ((due = K.e[i].cut < CHECKS_CUT)) K.e[i].cut++;
        }
    pthread_mutex_unlock(&K.mu);
    return due;
}

/* Where a pass over a large file stands: pieces of groups with the same "send" state (a durable range is not
 * sent again, but every group's CV is still computed so the root can be produced even for durable-only runs),
 * at most one chunk long each. What the receiver has and `had` marks is not read at all. */
typedef struct {
    const ava1_rset_t *dur;
    const uint8_t *had; /* per group: its hash is known; or NULL */
    uint32_t small;     /* so many more pieces to send have one group */
    uint64_t size, n, g; /* the file's bytes and groups; the next group */
    uint32_t chunk;
} plan_t;

/* The next piece: 1 with *off, *len and whether it is to be sent, 0 at the file's end. */
static int plan_next(plan_t *p, uint64_t *off, size_t *len, int *send) {
    uint64_t at, l = 0, most = p->chunk;
    while (p->g < p->n && p->had && p->had[p->g]) p->g++;
    at = p->g * AVA1_GROUP_LEN;
    if (p->g >= p->n) return 0;
    *send = !(p->dur && ava1_rset_covers(p->dur, at, at + (p->size - at < AVA1_GROUP_LEN ? p->size - at : AVA1_GROUP_LEN)));
    if (*send && p->small) {
        p->small--;
        most = AVA1_GROUP_LEN;
    }
    while (p->g < p->n && l < most) {
        uint64_t gs = p->g * AVA1_GROUP_LEN, gl = p->size - gs < AVA1_GROUP_LEN ? p->size - gs : AVA1_GROUP_LEN;
        int have = p->dur && ava1_rset_covers(p->dur, gs, gs + gl);
        if (have == *send || (p->had && p->had[p->g])) break; /* another state: the next piece's */
        l += gl;
        p->g++;
    }
    *off = at;
    *len = (size_t)l;
    return 1;
}

/* ---- reading ahead ----
 * One thread that reads a piece, hashes it, copies it into its message and waits for the drive again leaves the
 * drive idle most of the time. So a file of at least AHEAD_MIN is read by a thread of its own into a few buffers,
 * in order, while the caller hashes and sends the ones before. With no memory or thread for it the file is read
 * in turn. */
#define AHEAD_MIN (64ull << 20)
#define AHEAD_MAX 8u

typedef struct {
    uint64_t off;
    size_t len;
    int send, rc;
    uint8_t *buf;
} ahead_piece_t;

typedef struct {
    pthread_mutex_t mu;
    pthread_cond_t cv;
    pthread_t th;
    ahead_piece_t p[AHEAD_MAX];
    uint32_t cap, head, n; /* a ring; the caller holds p[head] while it uses it */
    int stop, done;
    plan_t plan;
    int fd;
} ahead_t;

static void *ahead_main(void *arg) {
    ahead_t *a = arg;
    uint64_t off;
    size_t len;
    int send, rc = 0;
    while (!rc && plan_next(&a->plan, &off, &len, &send)) {
        ahead_piece_t *p;
        pthread_mutex_lock(&a->mu);
        while (a->n == a->cap && !a->stop) pthread_cond_wait(&a->cv, &a->mu);
        if (a->stop) {
            pthread_mutex_unlock(&a->mu);
            break;
        }
        p = &a->p[(a->head + a->n) % a->cap];
        pthread_mutex_unlock(&a->mu);
        rc = ava1_pread_all(a->fd, p->buf, len, off);
        p->off = off;
        p->len = len;
        p->send = send;
        p->rc = rc;
        pthread_mutex_lock(&a->mu);
        a->n++;
        pthread_cond_broadcast(&a->cv);
        pthread_mutex_unlock(&a->mu);
    }
    pthread_mutex_lock(&a->mu);
    a->done = 1;
    pthread_cond_broadcast(&a->cv);
    pthread_mutex_unlock(&a->mu);
    return NULL;
}

uint64_t ava1_send_test_ahead_files;

static void ahead_free(ahead_t *a) {
    uint32_t i;
    for (i = 0; i < a->cap; i++) free(a->p[i].buf);
    pthread_cond_destroy(&a->cv);
    pthread_mutex_destroy(&a->mu);
    free(a);
}

/* The read-ahead of a file, started; NULL: read in turn. */
static ahead_t *ahead_start(const ava1_reader_t *r, int fd, const plan_t *plan) {
    uint32_t want = r->j->disk.copy_ahead;
    ahead_t *a;
    if (!want || plan->size < AHEAD_MIN || !(a = calloc(1, sizeof *a))) return NULL;
    pthread_mutex_init(&a->mu, NULL);
    pthread_cond_init(&a->cv, NULL);
    a->plan = *plan;
    a->fd = fd;
    if (want > AHEAD_MAX) want = AHEAD_MAX;
    while (a->cap < want) {
        uint8_t *b = malloc(plan->chunk);
        if (!b) break;
        a->p[a->cap++].buf = b;
    }
    if (!a->cap || ava1_thread_start(ahead_main, a, &a->th) != 0) {
        ahead_free(a);
        return NULL;
    }
    __atomic_add_fetch(&ava1_send_test_ahead_files, 1, __ATOMIC_RELAXED);
    return a;
}

/* The next piece, in order: 1 (the caller gives it back with ahead_give), 0 at the end. */
static int ahead_take(ahead_t *a, ahead_piece_t **p) {
    int got;
    pthread_mutex_lock(&a->mu);
    while (!a->n && !a->done) pthread_cond_wait(&a->cv, &a->mu);
    got = a->n != 0;
    if (got) *p = &a->p[a->head];
    pthread_mutex_unlock(&a->mu);
    return got;
}

static void ahead_give(ahead_t *a) {
    pthread_mutex_lock(&a->mu);
    a->head = (a->head + 1) % a->cap;
    a->n--;
    pthread_cond_broadcast(&a->cv);
    pthread_mutex_unlock(&a->mu);
}

static void ahead_end(ahead_t *a) {
    if (!a) return;
    pthread_mutex_lock(&a->mu);
    a->stop = 1;
    pthread_cond_broadcast(&a->cv);
    pthread_mutex_unlock(&a->mu);
    pthread_join(a->th, NULL);
    ahead_free(a);
}

/* Whether the start of the file that the receiver holds is of an older version: it was read when the file was
 * as the manifest has it. Asked by path, as the manifest's walk did: what an open file says of its time may
 * differ on some platforms. */
static int start_is_older(const ava1_reader_t *r, uint32_t id, const char *path) {
    const ava1_rset_t *dur = r->durable ? r->durable[id] : NULL;
    struct stat st;
    return dur && dur->n && stat(path, &st) == 0 && (uint64_t)st.st_mtime != r->j->m.e[id].mtime;
}

/* All of a file without a date has gone out, in part in earlier sessions: what was only believed since is read again, so that the
 * root says what the file is now. Else the receiver would have the beginning of one version and the end of another. 0 or -errno. */
static int check_believed(ava1_reader_t *r, int fd, const char *path, uint64_t size, uint8_t (*cvs)[32], const uint8_t *had, uint64_t n, uint8_t *buf) {
    uint64_t g;
    int rc = 0;
    for (g = 0; g < n && !had[g]; g++) {}
    if (g == n || !check_due(path, 0)) return 0;
    for (; g < n && rc == 0 && !*r->stop; g++) {
        const uint64_t at = g * AVA1_GROUP_LEN, len = size - at < AVA1_GROUP_LEN ? size - at : AVA1_GROUP_LEN;
        if (!had[g]) continue;
        if (r->again && (rc = r->again(r)) != 0) break;
        if ((rc = ava1_pread_all(fd, buf, (size_t)len, at)) != 0) break;
        hash_groups(size, at, buf, (size_t)len, cvs + g);
        if (r->skipped) r->skipped(r->ctx, len); /* a sign of life */
    }
    if (rc == 0 && !*r->stop) (void)check_due(path, 1);
    return rc;
}

/* Reads a large file: every group's CV, the pieces the receiver lacks sent, then the root. `changed`: it is
 * known to have changed already. */
static int read_large(ava1_reader_t *r, uint32_t id, int fd, const char *path, uint8_t *buf, int changed) {
    uint64_t size = r->j->m.e[id].size, n = (size + AVA1_GROUP_LEN - 1) / AVA1_GROUP_LEN, off;
    plan_t plan = { .dur = r->durable ? r->durable[id] : NULL, .size = size, .n = n, .g = 0, .chunk = r->chunk };
    uint8_t (*cvs)[32] = calloc((size_t)(n ? n : 1), 32u); /* all zero: not read yet */
    uint8_t root[32], *had = NULL;
    ahead_t *a;
    stamp_t was = { .size = 0 };
    uint64_t seen = 0; /* bytes whose hash is known */
    size_t len;
    int rc = 0, send, known = stamp_of(fd, &was) == 0;
    if (!cvs) return -ENOMEM;
    if (size == 0) ava1_b3_hash(buf, 0, cvs[0]);
    if (r->keep && known && plan.dur && plan.dur->n && (had = calloc((size_t)(n ? n : 1), 1)) != NULL) {
        static const uint8_t none[32];
        uint64_t g;
        hashes_load(path, &was, cvs, n);
        for (g = 0; g < n; g++) {
            uint64_t at = g * AVA1_GROUP_LEN, l = size - at < AVA1_GROUP_LEN ? size - at : AVA1_GROUP_LEN;
            had[g] = memcmp(cvs[g], none, 32) != 0 && ava1_rset_covers(plan.dur, at, at + l);
            if (had[g]) seen += l;
        }
        if (seen && !still_same(fd, size, (const uint8_t (*)[32])cvs, had, n, buf, dateless(&was) ? 8 : 3)) {
            memset(had, 0, (size_t)n);
            memset(cvs, 0, (size_t)n * 32u);
            seen = 0;
        }
        if (seen && r->skipped) r->skipped(r->ctx, seen);
        plan.had = had;
    }
    plan.small = r->small_first;
    a = ahead_start(r, fd, &plan);
    r->cur = id;
    r->cur_fd = fd;
    r->cur_cvs = cvs;
    while (rc == 0 && !*r->stop) {
        const uint8_t *d = buf;
        if (r->again && (rc = r->again(r)) != 0) break;
        if (a) {
            ahead_piece_t *p = NULL;
            if (!ahead_take(a, &p)) break;
            if ((rc = p->rc) != 0) break;
            d = p->buf;
            off = p->off;
            len = p->len;
            send = p->send;
        } else {
            if (!plan_next(&plan, &off, &len, &send)) break;
            if ((rc = ava1_pread_all(fd, buf, len, off)) != 0) break;
        }
        hash_groups(size, off, d, len, cvs + off / AVA1_GROUP_LEN);
        if (r->keep) __atomic_add_fetch(&ava1_send_test_read_bytes, len, __ATOMIC_RELAXED);
        if (send && r->small_first) r->small_first--;
        if (send) rc = send_chunk(r, id, off, d, len, cvs[off / AVA1_GROUP_LEN]);
        else if (r->skipped) r->skipped(r->ctx, len);
        seen += len;
        if (a) ahead_give(a);
        test_read_gap();
    }
    ahead_end(a);
    if (rc == 0 && !*r->stop && had && dateless(&was)) {
        hashes_save(path, &was, cvs, n); /* should this be cut off, too */
        rc = check_believed(r, fd, path, size, cvs, had, n, buf);
    }
    free(had);
    r->cur_cvs = NULL;
    if (known && !changed) changed = !stamp_same(fd, &was);
    if (r->keep && known && !changed) hashes_save(path, &was, cvs, n);
    if (known && (uint64_t)was.size > size) changed = 1; /* longer than it was listed: it arrives cut off */
    if (rc == 0 && !*r->stop) {
        if (seen != size) rc = -EIO; /* never a root over CVs that were not computed */
        else {
            root_of(cvs, n, root);
            if (changed && r->changed) r->changed(r->ctx, id);
            /* Kept before the root goes: a range asked for from here on is read by `again` without the rest. */
            if (changed) known = stamp_of(fd, &was) == 0;
            if (r->keep && r->keep(r->ctx, id, cvs, n, known ? &was : NULL)) cvs = NULL;
            r->root(r->ctx, id, root);
        }
    }
    free(cvs);
    return rc;
}

int ava1_read_files(ava1_reader_t *r, const uint32_t *ids, uint32_t count) {
    uint32_t i, total = ids ? count : r->j->m.n;
    size_t bcap = (size_t)r->bundle + AVA1_MAX_PATH + 128;
    uint8_t *buf = malloc(r->chunk > r->cutoff ? r->chunk : r->cutoff), *bundle = malloc(bcap);
    ava1_w_t recs;
    char path[AVA1_MAX_PATH + 600];
    uint64_t first_us = 0; /* when the first file of the bundle being built was read */
    int rc = 0;
    if (!buf || !bundle) {
        free(buf);
        free(bundle);
        return -ENOMEM;
    }
    ava1_w_init(&recs, bundle, bcap);
    for (i = 0; i < total && rc == 0 && !*r->stop; i++) {
        uint32_t id = ids ? ids[i] : i;
        const ava1_ment_t *e = &r->j->m.e[id];
        int fd;
        r->at = id + 1;
        /* A slow drive takes seconds to fill a bundle with tiny files: on a link that is cut sooner none would ever
         * go out (SPEC.md §12.10). (Only over the wire: a local copy has no link.) */
        if (r->again && recs.len && now_us() - first_us >= BUNDLE_WAIT_US && (rc = flush_bundle(r, &recs)) != 0) break;
        if (r->again && (rc = r->again(r)) != 0) break;
        if (e->kind != AVA1_ENTRY_FILE || (r->skip && ava1_bits_get(r->skip, id))) continue;
        if (src_path(r, id, path, sizeof path) != 0) {
            rc = -ENAMETOOLONG;
            break;
        }
        if (r->reads) r->reads(r->ctx, id, path);
        fd = ava1_open_read_safe(path, ava1_data_cfg()->refuse_link);
        if (fd < 0) {
            rc = fd;
            break;
        }
        if (e->size < r->cutoff) {
            ava1_bundle_record_t br;
            stamp_t is;
            int changed, longer = r->changed && stamp_of(fd, &is) == 0 && (uint64_t)is.size > e->size;
            if ((rc = read_small(fd, buf, (size_t)e->size, &changed)) == 0) {
                if ((changed || longer) && r->changed) r->changed(r->ctx, id);
                memset(&br, 0, sizeof br);
                br.file_id = id;
                ava1_b3_hash(buf, (size_t)e->size, br.root);
                if (ava1_send_test_damage) ava1_send_test_damage(id, 0, buf, (size_t)e->size);
                br.data = buf;
                br.data_len = (uint32_t)e->size;
                if (recs.len + e->size + 64 > r->bundle) rc = flush_bundle(r, &recs);
                if (rc == 0 && recs.len == 0) first_us = now_us();
                if (rc == 0) rc = ava1_bundle_record_append(&recs, &br);
            }
        } else {
            rc = flush_bundle(r, &recs); /* keep file order for ordered receivers */
            if (rc == 0) rc = read_large(r, id, fd, path, buf, r->changed && start_is_older(r, id, path));
        }
        close(fd);
    }
    if (rc == 0 && !*r->stop) rc = flush_bundle(r, &recs);
    free(buf);
    free(bundle);
    return rc;
}

/* ---- the network sender ------------------------------------------------------------ */

/* A lane frame. Window rule (SPEC.md §12.3): picking a frame charges the window; the
 * charge comes back with the receiver's Credit after its apply, or here only when the
 * frame provably never left — its send failed (a failed send writes nothing, or breaks
 * the connection mid-frame, so the receiver cannot have admitted it). A lane's death
 * requeues its frames for a re-send but keeps their charge: they may be on the wire. */
typedef struct sframe {
    struct sframe *next;
    uint8_t *msg;
    size_t len;
    uint8_t type;
    uint8_t sending; /* between the pick and the settle: the writer owns it */
    uint8_t acked;   /* a Received came while it was being sent: the writer frees it */
    uint32_t seq;
    uint32_t gen; /* its lane's generation at the pick */
    uint16_t lane;
} sframe_t;

/* A range of a large file its receiver found damaged (SPEC.md §13.6). */
typedef struct {
    uint32_t id;
    uint64_t off, len;
} again_t;
/* More of them waiting than a window could ever hold: not a receiver of ours. */
#define AGAIN_MAX 4096u

/* The hashes of a file read to its end and not yet finished at the receiver: a range read again gives a new root
 * without the rest of the file. */
typedef struct kept {
    struct kept *next;
    uint32_t id;
    uint64_t n;
    uint8_t (*cvs)[32];
    int known; /* `was` is the version of the file that was read */
    stamp_t was;
} kept_t;

/* The charge of a dead lane's frame that may have arrived (SPEC.md §12.3). */
typedef struct held {
    struct held *next;
    uint64_t len, since_ms;
    uint32_t seq;
    int returned; /* its bytes are back in the window; a Received after all takes them out again */
} held_t;

/* How long after its lane's death a frame without a Received counts as lost. A receiver sends Received the
 * moment it has a frame in memory, and by then its own liveness check (12 s) has ended the lane too. Should
 * one come later all the same, the window is only corrected. */
#define LOST_AFTER_MS 20000u

typedef struct {
    uint64_t credit, queued;
    held_t *held;
    uint64_t map_ids, map_ranges; /* what the map's pages named so far: bounded by the manifest */
    sframe_t *ready, *ready_tail, *inflight;
    uint32_t next_page;
    int pages_done, have_map, reading;
    _Atomic int stop, unsafe_read, single;
    ava1_bits_t skip;
    ava1_rset_t **durable;
    uint32_t *retry;
    uint32_t retry_n;
    ava1_bits_t retry_set; /* the ids in retry: a file is asked again at most once until re-read */
    again_t *again;        /* ranges asked again, in the order asked; one waits at most once */
    uint32_t again_n, again_cap;
    kept_t *kept;
    int unkept; /* no memory for some file's hashes: a range of a file without them is served as the whole file */
    pthread_t reader;
    ava1_reader_t *rd; /* that thread's own */
    int reader_started;
    pthread_t writer[AVA1_MAX_LANES + 1];
    int writer_up[AVA1_MAX_LANES + 1];      /* 0 down, 1 running, 2 start requested */
    int writer_started[AVA1_MAX_LANES + 1]; /* a joinable thread exists */
    uint32_t gen[AVA1_MAX_LANES + 1];       /* bumped by every death of the lane id */
    uint8_t wsid[AVA1_MAX_LANES + 1][16];   /* the session the lane belongs to */
    /* Stage timers (microseconds, CLOCK_MONOTONIC), printed once when the job is freed:
     * where a download's time goes. The sums are across the job's lanes. */
    pthread_mutex_t pump_mu; /* serialises the tick's and the map's thread starts and page emission */
    /* Under mu: every file was read once; nothing of it is on the way; the receiver has all files for good. */
    int first_pass, arrived, over;
    int in_order; /* JF_ORDERED */
    ava1_bits_t got; /* files the receiver has for good, and how many */
    uint32_t got_n;
    uint64_t t_open, walk_us, t_first_send, t_last_send, reader_end, reader_wait_us;
    uint64_t send_us, idle_us, sent_frames, sent_bytes;
    uint64_t skipped, skip_told_us; /* reader thread only: bytes read past, when that was last sent */
    uint32_t changed_n;             /* reader thread only: files that changed while they were read */
    uint64_t heard_ms;              /* when the receiver last said anything about the job (atomic) */
} snd_t;

/* SPEC.md §11.7: a receiver that says nothing about the job for so long does not run it any more, though its connection
 * lives: its application has dropped it. The job would hold its files and its place for as long as the session lasts. Before
 * its map it may be reading what it has, and versions up to 1.0.35 say nothing meanwhile. */
uint32_t ava1_send_silent_ms = 600000, ava1_send_silent_first_ms = 3600000;

static snd_t *S_(ava1_job_t *j) { return (snd_t *)j->role; }

/* Caller holds mu. Hands the reader the files asked again (they may be asked once more from
 * here on): 1 with *ids (the caller frees it) and *n, 0 when none are waiting. */
static int retry_take_locked(snd_t *s, uint32_t **ids, uint32_t *n) {
    uint32_t i;
    if (!s->retry_n) return 0;
    *ids = s->retry;
    *n = s->retry_n;
    for (i = 0; i < *n; i++) ava1_bits_clear(&s->retry_set, (*ids)[i]);
    s->retry = NULL;
    s->retry_n = 0;
    return 1;
}

/* Caller holds mu. A FileRetry for `id` (< j->m.n): 0, or 1 to close the session. A file
 * already waiting is not queued twice, so a peer repeating itself cannot grow the list past
 * one entry per file. */
static int retry_add_locked(ava1_job_t *j, snd_t *s, uint32_t id) {
    uint32_t *a;
    if (!s->retry_set.w && ava1_bits_init(&s->retry_set, j->m.n) != 0) return 0; /* no memory: as a lost frame */
    if (ava1_bits_get(&s->retry_set, id)) return 0;
    if (s->retry_n >= j->m.n) return 1;
    if (!(a = realloc(s->retry, (s->retry_n + 1) * sizeof *a))) return 0;
    s->retry = a;
    s->retry[s->retry_n++] = id;
    ava1_bits_set(&s->retry_set, id);
    return 0;
}

/* Caller holds mu. A FileRetry for a range the file has: 0, or 1 to close the session. */
static int again_add_locked(snd_t *s, uint32_t id, uint64_t off, uint64_t len) {
    uint32_t i;
    for (i = 0; i < s->again_n; i++)
        if (s->again[i].id == id && s->again[i].off == off && s->again[i].len == len) return 0;
    if (s->again_n >= AGAIN_MAX) return 1;
    if (s->again_n == s->again_cap) {
        uint32_t c = s->again_cap ? s->again_cap * 2u : 16u;
        again_t *a = realloc(s->again, c * sizeof *a);
        if (!a) return 1; /* the receiver waits for these bytes: a session that ends is taken up again */
        s->again = a;
        s->again_cap = c;
    }
    s->again[s->again_n].id = id;
    s->again[s->again_n].off = off;
    s->again[s->again_n++].len = len;
    return 0;
}

/* Caller holds mu: the file's hashes, taken off the list; NULL when it has none there. */
static kept_t *kept_take_locked(snd_t *s, uint32_t id) {
    kept_t **pp, *k;
    for (pp = &s->kept; (k = *pp) != NULL; pp = &k->next)
        if (k->id == id) {
            *pp = k->next;
            return k;
        }
    return NULL;
}

static void kept_free(kept_t *k) {
    if (k) free(k->cvs);
    free(k);
}

/* Caller holds mu. The file is done with, or read again as a whole. */
static void forget_locked(snd_t *s, uint32_t id) {
    uint32_t i, n = 0;
    kept_free(kept_take_locked(s, id));
    for (i = 0; i < s->again_n; i++)
        if (s->again[i].id != id) s->again[n++] = s->again[i];
    s->again_n = n;
}

static int keep_hashes(void *ctx, uint32_t id, uint8_t (*cvs)[32], uint64_t n, const ava1_stamp_t *was) {
    ava1_job_t *j = ctx;
    snd_t *s = S_(j);
    kept_t *k = malloc(sizeof *k);
    pthread_mutex_lock(&j->mu);
    if (k) {
        k->id = id;
        k->n = n;
        k->cvs = cvs;
        if ((k->known = was != NULL)) k->was = *was;
        k->next = s->kept;
        s->kept = k;
    } else {
        s->unkept = 1;
    }
    pthread_mutex_unlock(&j->mu);
    return k != NULL;
}

/* Back to the front of the ready list (caller holds mu): the next pick re-sends it. */
static void requeue_front(snd_t *s, sframe_t *f) {
    f->next = s->ready;
    s->ready = f;
    if (!s->ready_tail) s->ready_tail = f;
    s->queued += f->len;
}

/* `front`: before everything queued (an ordered receiver holds what comes after it). */
/* Caller holds mu. Something an ordered receiver asked for again waits to be read: a range, or a small file. */
static int again_waits_locked(const ava1_job_t *j, const snd_t *s) {
    uint32_t i;
    if (!s->rd || !(j->flags & AVA1_JF_ORDERED)) return 0;
    for (i = 0; i < s->retry_n && j->m.e[s->retry[i]].size >= s->rd->cutoff; i++) {}
    return s->again_n || i < s->retry_n;
}

static int read_again(ava1_reader_t *r);

static int put_frame_at(void *ctx, uint8_t type, uint8_t *msg, size_t len, int front) {
    ava1_job_t *j = ctx;
    snd_t *s = S_(j);
    sframe_t *f = calloc(1, sizeof *f);
    if (!f) {
        free(msg);
        return -ENOMEM;
    }
    f->msg = msg;
    f->len = len;
    f->type = type;
    pthread_mutex_lock(&j->mu);
    /* An ordered receiver holds all that comes after what it asked for again: the queue may not move before that has gone,
     * so it waits for no room, and this thread, which reads it, looks for it while it waits with something else. */
    const uint64_t most = cfg_ahead() + (front && (j->flags & AVA1_JF_ORDERED) ? cfg_window() : 0);
    if (s->queued >= most) {
        uint64_t w0 = now_us();
        while (s->queued >= most && !s->stop && !j->stopping && !j->finished) {
            int rc;
            if (front || !again_waits_locked(j, s)) {
                pthread_cond_wait(&j->cv, &j->mu);
                continue;
            }
            pthread_mutex_unlock(&j->mu);
            if ((rc = read_again(s->rd)) != 0) {
                free(msg);
                free(f);
                return rc;
            }
            pthread_mutex_lock(&j->mu);
        }
        s->reader_wait_us += now_us() - w0;
    }
    if (s->stop || j->stopping || j->finished) { /* the job is ending: the read-ahead bound holds to the end */
        pthread_mutex_unlock(&j->mu);
        free(msg);
        free(f);
        return -ECANCELED;
    }
    if (type == AVA1_TYPE_CHUNK) __atomic_add_fetch(&ava1_send_test_chunk_bytes, len, __ATOMIC_SEQ_CST);
    if (front) {
        requeue_front(s, f);
    } else {
        if (s->ready_tail) s->ready_tail->next = f;
        else s->ready = f;
        s->ready_tail = f;
        s->queued += len;
    }
    pthread_cond_broadcast(&j->cv);
    pthread_mutex_unlock(&j->mu);
    return 0;
}

static int put_frame(void *ctx, uint8_t type, uint8_t *msg, size_t len) { return put_frame_at(ctx, type, msg, len, 0); }

static void put_root(void *ctx, uint32_t id, const uint8_t root[32]) {
    ava1_job_t *j = ctx;
    ava1_file_root_t r;
    uint8_t b[96];
    ava1_w_t w;
    memset(&r, 0, sizeof r);
    memcpy(r.job_id, j->id, 16);
    r.file_id = id;
    memcpy(r.root, root, 32);
    ava1_w_init(&w, b, sizeof b);
    if (ava1_file_root_encode(&r, &w) == 0) ava1_job_emit(j, AVA1_TYPE_FILE_ROOT, 0, b, w.len);
}

/* One range read from the source again, never from memory, and sent with new hashes; `cvs` (the file's) take them.
 * 0 or -errno. */
static int send_again(ava1_job_t *j, const again_t *a, int fd, uint8_t (*cvs)[32]) {
    uint64_t size = j->m.e[a->id].size, at, end = a->off + a->len;
    size_t chunk = cfg_chunk(), len, n;
    uint8_t *buf = malloc(chunk < a->len ? chunk : (size_t)a->len), (*now)[32] = malloc((chunk / AVA1_GROUP_LEN + 1) * 32u), *msg;
    int rc = buf && now ? 0 : -ENOMEM;
    for (at = a->off; rc == 0 && at < end; at += len) {
        len = end - at < chunk ? (size_t)(end - at) : chunk;
        if ((rc = ava1_pread_all(fd, buf, len, at)) != 0) break;
        hash_groups(size, at, buf, len, now);
        n = (len + AVA1_GROUP_LEN - 1) / AVA1_GROUP_LEN * 32u;
        if (memcmp(cvs[at / AVA1_GROUP_LEN], now, n) != 0) {
            static const uint8_t unread[32];
            if (memcmp(cvs[at / AVA1_GROUP_LEN], unread, 32) != 0) {
                char detail[96];
                snprintf(detail, sizeof detail, "bytes=%llu..%llu read differently than the first time", (unsigned long long)at,
                         (unsigned long long)(at + len));
                ava1_apply_log_file(j, a->id, "source-differs", detail);
            }
            memcpy(cvs[at / AVA1_GROUP_LEN], now, n);
        }
        if ((rc = chunk_msg(j, a->id, at, buf, len, now[0], &msg, &n)) == 0) rc = put_frame_at(j, AVA1_TYPE_CHUNK, msg, n, 1);
    }
    free(buf);
    free(now);
    return rc;
}

/* Small files an ordered receiver asked for again, read now and sent before all that is queued: it holds everything
 * after them, and gives up when that gets too much. */
static int again_small(ava1_reader_t *r) {
    ava1_job_t *j = r->j;
    snd_t *s = S_(j);
    int rc = 0;
    const uint32_t at = r->at;
    if (!(j->flags & AVA1_JF_ORDERED)) return 0;
    while (rc == 0) {
        uint32_t i, id = 0;
        ava1_bundle_record_t br;
        ava1_bundle_t b;
        ava1_w_t recs, w;
        uint8_t *buf, *rb, *msg;
        size_t n;
        int fd, changed = 0;
        char path[AVA1_MAX_PATH + 600];
        pthread_mutex_lock(&j->mu);
        for (i = 0; i < s->retry_n && j->m.e[s->retry[i]].size >= r->cutoff; i++) {}
        if (i < s->retry_n) {
            id = s->retry[i];
            memmove(s->retry + i, s->retry + i + 1, (s->retry_n - i - 1) * sizeof *s->retry);
            ava1_bits_clear(&s->retry_set, id);
            if (!--s->retry_n) {
                free(s->retry);
                s->retry = NULL;
            }
        } else i = UINT32_MAX;
        pthread_mutex_unlock(&j->mu);
        if (i == UINT32_MAX) {
            r->at = at;
            return 0;
        }
        if (j->m.e[id].kind != AVA1_ENTRY_FILE) continue;
        r->at = id + 1;
        n = (size_t)j->m.e[id].size;
        if (src_path(r, id, path, sizeof path) != 0) return -ENAMETOOLONG;
        if ((fd = ava1_open_read_safe(path, ava1_data_cfg()->refuse_link)) < 0) return fd;
        buf = malloc(n ? n : 1);
        rb = malloc(n + 128);
        msg = malloc(n + 256);
        rc = buf && rb && msg ? read_small(fd, buf, n, &changed) : -ENOMEM;
        close(fd);
        if (rc == 0) {
            if (changed && r->changed) r->changed(r->ctx, id);
            memset(&br, 0, sizeof br);
            br.file_id = id;
            ava1_b3_hash(buf, n, br.root);
            br.data = buf;
            br.data_len = (uint32_t)n;
            ava1_w_init(&recs, rb, n + 128);
            memset(&b, 0, sizeof b);
            memcpy(b.job_id, j->id, 16);
            ava1_w_init(&w, msg, n + 256);
            if (ava1_bundle_record_append(&recs, &br) != 0) rc = -EIO;
            b.records = rb;
            b.records_len = (uint32_t)recs.len;
            if (rc == 0 && ava1_bundle_encode(&b, &w) != 0) rc = -EIO;
        }
        free(buf);
        free(rb);
        if (rc == 0) rc = put_frame_at(j, AVA1_TYPE_BUNDLE, msg, w.len, 1);
        else free(msg);
    }
    return rc;
}

/* The reader's `again`: the ranges asked for since. A file read to its end gets its root sent again (the source may
 * have been what gave other bytes the first time); the one being read sends its root when it is through. */
static int read_again(ava1_reader_t *r) {
    ava1_job_t *j = r->j;
    snd_t *s = S_(j);
    int rc = again_small(r);
    while (rc == 0) {
        again_t a;
        kept_t *k = NULL;
        int cur, fd;
        char path[AVA1_MAX_PATH + 600];
        uint8_t root[32];
        pthread_mutex_lock(&j->mu);
        if (!s->again_n || s->stop || j->stopping || j->finished) {
            pthread_mutex_unlock(&j->mu);
            return 0;
        }
        a = s->again[0];
        memmove(s->again, s->again + 1, --s->again_n * sizeof *s->again);
        cur = r->cur_cvs && r->cur == a.id;
        if (!cur && !(k = kept_take_locked(s, a.id)) && s->unkept) (void)retry_add_locked(j, s, a.id);
        pthread_mutex_unlock(&j->mu);
        if (cur) {
            rc = send_again(j, &a, r->cur_fd, r->cur_cvs);
            continue;
        }
        if (!k) continue; /* the receiver has finished the file, or it is still to be read as a whole */
        if (src_path(r, a.id, path, sizeof path) != 0) rc = -ENAMETOOLONG;
        else if ((fd = ava1_open_read_safe(path, ava1_data_cfg()->refuse_link)) < 0) rc = fd;
        else {
            rc = send_again(j, &a, fd, k->cvs);
            if (rc == 0 && k->known && !stamp_same(fd, &k->was)) { /* written to since the rest was read (SPEC.md §12.9) */
                k->known = stamp_of(fd, &k->was) == 0;
                if (r->changed) r->changed(r->ctx, a.id);
            }
            close(fd);
        }
        if (rc) {
            r->at = a.id + 1;
            kept_free(k);
            break;
        }
        root_of(k->cvs, k->n, root);
        pthread_mutex_lock(&j->mu);
        k->next = s->kept;
        s->kept = k;
        pthread_mutex_unlock(&j->mu);
        put_root(j, a.id, root);
    }
    return rc;
}

uint32_t ava1_send_skip_every_ms = 5000;

/* The reader passed data the receiver already holds: nothing goes out while it does, so the receiver hears of it
 * now and then, or it would take a long resume for a stalled sender (SPEC.md 12.8). */
static void skip_progress(void *ctx, uint64_t n) {
    ava1_job_t *j = ctx;
    snd_t *s = S_(j);
    ava1_skip_progress_t m;
    uint8_t b[64];
    ava1_w_t w;
    uint64_t now = now_us();
    s->skipped += n;
    if (now - s->skip_told_us < (uint64_t)ava1_send_skip_every_ms * 1000u) return;
    s->skip_told_us = now;
    memset(&m, 0, sizeof m);
    memcpy(m.job_id, j->id, 16);
    m.bytes_skipped = s->skipped;
    ava1_w_init(&w, b, sizeof b);
    if (ava1_skip_progress_encode(&m, &w) == 0) ava1_job_emit(j, AVA1_TYPE_SKIP_PROGRESS, 0, b, w.len);
}

#define CHANGED_LINES 20u /* a job's log names this many changed files */

/* A file was written to while it was read: the receiver is told, and the log. */
void ava1_send_note_changed(const ava1_job_t *j, uint32_t id, uint32_t nth) {
    char line[AVA1_EVENTS_LINE_MAX];
    int head;
    if (nth >= CHANGED_LINES) return;
    head = snprintf(line, sizeof line, "source-changed job=%02x%02x%02x%02x file=%u%s: ", j->id[0], j->id[1], j->id[2],
                    j->id[3], id, nth + 1 == CHANGED_LINES ? " (further ones are not logged)" : "");
    /* The path is the line's last field and may be cut short. */
    if (head > 0 && (size_t)head < sizeof line)
        snprintf(line + head, sizeof line - (size_t)head, "%.*s", (int)(sizeof line - (size_t)head - 1),
                 ava1_mstore_path(&j->m, id));
    fprintf(stderr, "[ava1] %s\n", line);
    ava1_log_event(line);
}

static void source_changed(void *ctx, uint32_t id) {
    ava1_job_t *j = ctx;
    ava1_source_changed_t m;
    uint8_t b[64];
    ava1_w_t w;
    memset(&m, 0, sizeof m);
    memcpy(m.job_id, j->id, 16);
    m.file_id = id;
    ava1_w_init(&w, b, sizeof b);
    if (ava1_source_changed_encode(&m, &w) == 0) ava1_job_emit(j, AVA1_TYPE_SOURCE_CHANGED, 0, b, w.len);
    ava1_send_note_changed(j, id, S_(j)->changed_n++);
}

/* Everything the receiver lacked was sent and has arrived in its memory. */
static void sent_all(ava1_job_t *j) {
    snd_t *s = S_(j);
    int all;
    pthread_mutex_lock(&j->mu);
    all = s->first_pass && !s->ready && !s->inflight && !s->arrived;
    if (all) s->arrived = 1;
    pthread_mutex_unlock(&j->mu);
    if (all) ava1_send_arrived(j->id);
}

/* Files the receiver has for good (caller holds mu); 1 when these were the last. Should its JobDone get lost with the
 * connection, the next session may as well be a new run: it lists the folder itself. */
static int got_locked(ava1_job_t *j, snd_t *s, uint32_t first, uint32_t count) {
    uint32_t f;
    for (f = first; f < j->m.n && f - first < count; f++)
        if (j->m.e[f].kind == AVA1_ENTRY_FILE && !ava1_bits_get(&s->got, f)) {
            ava1_bits_set(&s->got, f);
            s->got_n++;
        }
    if (s->over || s->got_n < j->m.files) return 0;
    s->over = 1;
    return 1;
}

static void *reader_main(void *arg) {
    char what[96];
    ava1_job_t *j = arg;
    snd_t *s = S_(j);
    const ava1_data_cfg_t *cfg = ava1_data_cfg();
    ava1_reader_t r;
    int rc;
    memset(&r, 0, sizeof r);
    r.j = j;
    r.src_root = j->src;
    r.single = s->single;
    r.cutoff = cfg->cutoff ? cfg->cutoff : (256u << 10); /* JobOpen carries no cutoff (C6) */
    r.chunk = cfg_chunk();
    r.small_first = SMALL_FIRST;
    r.bundle = BUNDLE;
    r.skip = &s->skip;
    r.durable = s->durable;
    r.put = put_frame;
    r.root = put_root;
    r.skipped = skip_progress;
    r.changed = source_changed;
    s->skip_told_us = now_us();
    r.ctx = j;
    r.stop = &s->stop;
    r.cvs = 1;
    r.again = read_again;
    r.keep = keep_hashes;
    s->rd = &r; /* only this thread looks at it */
    rc = ava1_read_files(&r, NULL, 0);
    s->reader_end = now_us();
    if (rc == 0 && !s->stop && !j->stopping) {
        pthread_mutex_lock(&j->mu);
        s->first_pass = 1;
        pthread_mutex_unlock(&j->mu);
        sent_all(j);
    }
    /* FileRetry: the engine asked for ranges or whole files again. */
    while (rc == 0) {
        uint32_t *ids = NULL, n = 0;
        int ended;
        if (ava1_send_test_retry_gap_ms) ava1_platform_sleep_ms(ava1_send_test_retry_gap_ms);
        pthread_mutex_lock(&j->mu);
        /* The end of the job is looked for under the lock, right before each wait: seen before it, one that comes in
         * between would wake nobody, and whoever joins this thread (role_free) would wait for good. */
        while (!s->stop && !j->stopping && !j->finished && !s->again_n && !retry_take_locked(s, &ids, &n)) pthread_cond_wait(&j->cv, &j->mu);
        ended = s->stop || j->stopping || j->finished;
        pthread_mutex_unlock(&j->mu);
        if (!ids) {
            if (ended) break;
            rc = read_again(&r);
            continue;
        }
        r.skip = NULL; /* a retry is a full re-read of the named files (C8) */
        r.durable = NULL;
        rc = ava1_read_files(&r, ids, n);
        free(ids);
    }
    if (rc != 0 && rc != -ECANCELED) {
        ava1_send_over(j->id); /* the source is not as it was listed */
        ava1_read_failed(&r, what, sizeof what);
        ava1_apply_fail(j, AVA1_ERR_IO, what, -rc, 0);
    }
    return NULL;
}

typedef struct {
    ava1_job_t *j;
    uint16_t lane;
    uint32_t gen;
    uint8_t sid[16];
} wctx2_t;

static uint64_t sat_add(uint64_t a, uint64_t b) { return a > UINT64_MAX - b ? UINT64_MAX : a + b; }
/* Adds to the window, at most cfg_window(): the bytes are peer-controlled (no wrap, no unbounded
 * read-ahead in flight). */
static uint64_t window_add(uint64_t a, uint64_t b) {
    uint64_t v = sat_add(a, b), max = cfg_window();
    return v > max ? max : v;
}

static void unlink_inflight(snd_t *s, sframe_t *f) {
    sframe_t **pp;
    for (pp = &s->inflight; *pp; pp = &(*pp)->next)
        if (*pp == f) {
            *pp = f->next;
            return;
        }
}

/* The writer's pick (caller holds mu): the first ready frame that fits the window — a
 * front frame that does not fit never blocks a smaller one behind it (the head-of-line
 * credit stall) — charged and recorded in flight on `lane`; NULL when nothing fits. */
/* Frame sequence numbers come from one counter for the whole process, never per run: a resumed
 * job reuses its job id on the same session, frames of the cancelled run still on the wire are
 * routed to the new run, and their Received echoes must not match the new run's frames (which
 * would mark an undelivered frame delivered, so it was never resent and the job never ended).
 * Never 0. */
static uint32_t g_frame_seq;
static uint32_t next_frame_seq(void) {
    uint32_t v;
    do v = __atomic_add_fetch(&g_frame_seq, 1, __ATOMIC_RELAXED);
    while (v == 0);
    return v;
}

static sframe_t *pick_locked(snd_t *s, uint16_t lane) {
    sframe_t **pp, *f = NULL, *prev = NULL;
    for (pp = &s->ready; *pp; prev = *pp, pp = &(*pp)->next) {
        if ((*pp)->len <= s->credit) {
            f = *pp;
            break;
        }
        if (s->in_order) break; /* what comes behind it would fill the window, and wait there for it */
    }
    if (!f) return NULL;
    *pp = f->next;
    if (s->ready_tail == f) s->ready_tail = prev;
    s->queued -= f->len;
    s->credit -= f->len;
    f->seq = next_frame_seq();
    f->lane = lane;
    f->gen = s->gen[lane];
    f->sending = 1;
    f->acked = 0;
    f->next = s->inflight;
    s->inflight = f;
    return f;
}

/* Frame `f` goes again and its charge stays: remembers it for received_locked and give_up_lost_locked (caller
 * holds mu; before the frame gets its next seq). Without memory it stays charged until the job ends. */
static void hold_charge(snd_t *s, const sframe_t *f) {
    held_t *h = malloc(sizeof *h);
    if (!h) return;
    h->len = f->len;
    h->since_ms = ava1_mono_ms();
    h->seq = f->seq;
    h->returned = 0;
    h->next = s->held;
    s->held = h;
}

/* Returns to the window what was lost with dead lanes: sent, and at `now_ms` still not Received LOST_AFTER_MS
 * after the lane's death. The receiver never counted it, so no Credit will come for it, and the window would stay
 * smaller by it for the rest of the job (caller holds mu). Returns how many bytes that is. */
static uint64_t give_up_lost_locked(snd_t *s, uint64_t now_ms) {
    held_t **pp = &s->held, *h;
    uint64_t lost = 0;
    while ((h = *pp) != NULL) {
        uint64_t age = now_ms > h->since_ms ? now_ms - h->since_ms : 0;
        if (!h->returned && age >= LOST_AFTER_MS) {
            h->returned = 1;
            lost += h->len;
        }
        if (age >= 3u * LOST_AFTER_MS) { /* remembered a while for a Received that comes after all */
            *pp = h->next;
            free(h);
        } else pp = &h->next;
    }
    if (lost) s->credit = window_add(s->credit, lost);
    return lost;
}

static void held_free(snd_t *s) {
    held_t *h;
    while ((h = s->held) != NULL) {
        s->held = h->next;
        free(h);
    }
}

/* The writer's resolution of one send that returned `rc` (caller holds mu). Returns 1
 * the writer goes on, 0 its lane generation is over (the lane died meanwhile), -1 the
 * frame can never be sent (the job cannot go on). */
static int settle_locked(snd_t *s, sframe_t *f, int rc) {
    int dead = s->gen[f->lane] != f->gen;
    f->sending = 0;
    if (f->acked) { /* the receiver has it; Received already took it off the in-flight list */
        free(f->msg);
        free(f);
        return dead ? 0 : 1;
    }
    if (rc != 0) {
        /* Never delivered: the charge comes back here, and the frame goes again. */
        unlink_inflight(s, f);
        s->credit = window_add(s->credit, f->len);
        requeue_front(s, f);
    } else if (dead) {
        /* Sent on a lane that died meanwhile (the sweep left it to us): it may be on the
         * wire, so it is re-sent with its charge held, like the sweep's frames. */
        unlink_inflight(s, f);
        hold_charge(s, f);
        requeue_front(s, f);
    }
    if (dead) return 0;
    return rc == AVA1_E_TOOLONG ? -1 : 1;
}

static int take_one(uint32_t *n) {
    uint32_t v = __atomic_load_n(n, __ATOMIC_SEQ_CST);
    while (v && !__atomic_compare_exchange_n(n, &v, v - 1, 0, __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST)) {
    }
    return v != 0;
}

static void *writer_main(void *arg) {
    wctx2_t c = *(wctx2_t *)arg;
    ava1_job_t *j = c.j;
    uint16_t lane = c.lane;
    snd_t *s = S_(j);
    free(arg);
    pthread_mutex_lock(&j->mu);
    for (;;) {
        sframe_t *f = NULL;
        int rc, k;
        uint64_t w0, t1;
        w0 = now_us();
        while (!s->stop && !j->stopping && !j->finished && s->writer_up[lane] == 1 && s->gen[lane] == c.gen &&
               !(f = pick_locked(s, lane)))
            pthread_cond_wait(&j->cv, &j->mu);
        s->idle_us += now_us() - w0;
        if (!f) break;
        pthread_cond_broadcast(&j->cv); /* the reader may continue */
        pthread_mutex_unlock(&j->mu);
        /* The copying send keeps f->msg as plaintext, so a requeued frame can go out again
         * on another lane under that lane's keys. */
        t1 = now_us();
        rc = take_one(&ava1_send_test_fail_sends) ? AVA1_E_IO
                                                   : ava1_server_send(c.sid, lane, f->type, 0, f->seq, f->msg, f->len);
        pthread_mutex_lock(&j->mu);
        {
            uint64_t t2 = now_us();
            s->send_us += t2 - t1;
            if (rc == 0) {
                if (!s->t_first_send) s->t_first_send = t1;
                s->t_last_send = t2;
                s->sent_frames++;
                s->sent_bytes += f->len;
            }
        }
        k = settle_locked(s, f, rc);
        pthread_cond_broadcast(&j->cv); /* a requeued frame or returned credit: any lane may go */
        if (k < 0) {
            pthread_mutex_unlock(&j->mu);
            ava1_apply_fail(j, AVA1_ERR_INTERNAL, "a lane frame is too large to send", 0, 0);
            return NULL;
        }
        if (k == 0) break;
        if (rc != 0) {
            /* A send error on a live lane: either the connection broke (its lane-change
             * follows and ends this writer) or it was transient (no memory). Either way
             * the frame is requeued; back off briefly instead of spinning on it. */
            pthread_mutex_unlock(&j->mu);
            ava1_platform_sleep_ms(10);
            pthread_mutex_lock(&j->mu);
        }
    }
    pthread_mutex_unlock(&j->mu);
    return NULL;
}

/* A lane died (caller holds mu): its writer's generation ends, and its frames are
 * requeued for a re-send with their charge held (they may be on the wire). A frame the
 * writer is still sending is left to it: the writer settles it by its send's result. */
static void lane_down_locked(snd_t *s, uint16_t lane) {
    sframe_t **pp = &s->inflight;
    s->writer_up[lane] = 0;
    s->gen[lane]++;
    while (*pp) {
        sframe_t *f = *pp;
        if (f->lane != lane || f->sending) {
            pp = &f->next;
            continue;
        }
        *pp = f->next;
        hold_charge(s, f);
        requeue_front(s, f);
    }
}

/* A lane of session `sid` is up (caller holds mu). A writer still marked for another
 * session's lane of the same id (a re-attached job whose old lanes never reported their
 * death to it) is retired first. */
static void lane_up_locked(snd_t *s, uint16_t lane, const uint8_t sid[16]) {
    if (s->writer_up[lane] && memcmp(s->wsid[lane], sid, 16) == 0) return;
    if (s->writer_up[lane]) lane_down_locked(s, lane);
    memcpy(s->wsid[lane], sid, 16);
    s->writer_up[lane] = 2; /* "start me": the job thread starts the writer (on_tick) */
}

static void lane_change(ava1_job_t *j, uint16_t lane, int up) {
    snd_t *s = S_(j);
    if (lane == 0 || lane > AVA1_MAX_LANES) return;
    /* Called under the job table lock (so j->sid is stable): only mark state and signal;
     * never join here. */
    pthread_mutex_lock(&j->mu);
    if (!up) lane_down_locked(s, lane);
    else lane_up_locked(s, lane, j->sid);
    pthread_cond_broadcast(&j->cv);
    pthread_mutex_unlock(&j->mu);
}

static int attached_now(ava1_job_t *j);
static void emit_page_or_end(ava1_job_t *j) {
    snd_t *s = S_(j);
    uint8_t *out = malloc(64u * 1024u);
    size_t len;
    if (!out) return;
    while (s->next_page < j->m.n) {
        if (s->stop || j->stopping || j->finished || !attached_now(j)) { /* cancelled: a new run must not read the rest */
            free(out);
            return;
        }
        if (ava1_mstore_page(&j->m, j->id, &s->next_page, out, 64u * 1024u, &len) == 0)
            ava1_job_emit(j, AVA1_TYPE_MANIFEST_PAGE, 0, out, len);
        else break; /* transient (no memory): retried next tick, not a tight spin */
    }
    if (s->next_page >= j->m.n) { /* m.n == 0: no page, just the end */
        ava1_manifest_end_t e;
        ava1_w_t w;
        memset(&e, 0, sizeof e);
        memcpy(e.job_id, j->id, 16);
        e.files = j->m.files;
        e.bytes = j->m.bytes;
        ava1_mstore_hash(&j->m, e.manifest_hash);
        /* What an earlier run of this job still has on the lanes was numbered before (SPEC.md §12.3). */
        e.has_first_seq = 1;
        e.first_seq = __atomic_load_n(&g_frame_seq, __ATOMIC_RELAXED) + 1u;
        ava1_w_init(&w, out, 64u * 1024u);
        if (ava1_manifest_end_encode(&e, &w) == 0) ava1_job_emit(j, AVA1_TYPE_MANIFEST_END, 0, out, w.len);
        s->pages_done = 1;
    }
    free(out);
}

/* Starts the reader (once the map is in) and every writer marked "start me". The job
 * tick does it (25 ms granularity) and so does the arrival of the map, so the first data
 * frame does not wait for the next tick. `may_join` is the tick's: a lane id whose previous
 * writer is still to be joined is left to it (the connection thread never waits on a job).
 * Caller holds pump_mu. */
static void start_threads(ava1_job_t *j, int may_join) {
    snd_t *s = S_(j);
    uint16_t l;
    pthread_mutex_lock(&j->mu);
    if (s->have_map && !s->reader_started) {
        s->reader_started = ava1_thread_start(reader_main, j, &s->reader) == 0;
    }
    for (l = 1; l <= AVA1_MAX_LANES; l++) {
        wctx2_t *c;
        if (s->writer_up[l] != 2) continue;
        if (s->writer_started[l]) { /* the previous writer of this lane id has exited or is exiting */
            if (!may_join) continue;
            pthread_mutex_unlock(&j->mu);
            pthread_join(s->writer[l], NULL);
            pthread_mutex_lock(&j->mu);
            s->writer_started[l] = 0;
            if (s->writer_up[l] != 2) continue; /* the lane died while we joined */
        }
        /* A writer that cannot start leaves the lane at 2: the next tick tries again. */
        if (!(c = malloc(sizeof *c))) continue;
        c->j = j;
        c->lane = l;
        c->gen = s->gen[l];
        memcpy(c->sid, s->wsid[l], 16);
        if (!take_one(&ava1_send_test_fail_writer_starts) && ava1_thread_start(writer_main, c, &s->writer[l]) == 0) {
            s->writer_started[l] = 1;
            s->writer_up[l] = 1;
        } else {
            free(c);
        }
    }
    pthread_mutex_unlock(&j->mu);
}

/* Its session is there, and has been told that the job is open: what comes before that answer, who reads it takes for an earlier run's. */
static int attached_now(ava1_job_t *j) {
    int attached;
    pthread_mutex_lock(&j->cmu);
    attached = j->attached && j->att_granted;
    pthread_mutex_unlock(&j->cmu);
    return attached;
}

static void on_tick(ava1_job_t *j) {
    snd_t *s = S_(j);
    uint64_t lost = 0;
    /* C2: nothing may be emitted before the data layer attaches the job — net_emit would
     * drop the pages while next_page advanced, and the manifest would be lost. */
    if (!attached_now(j)) return;
    {
        const uint64_t heard = __atomic_load_n(&s->heard_ms, __ATOMIC_RELAXED), now = ava1_mono_ms();
        const uint64_t most = __atomic_load_n(s->have_map ? &ava1_send_silent_ms : &ava1_send_silent_first_ms, __ATOMIC_RELAXED);
        const uint64_t since = heard > j->att_ms ? heard : j->att_ms;
        if (!j->finished && now > since + most) {
            ava1_data_fail_soon(j, AVA1_ERR_STALLED, "the receiver says nothing about the job although it is connected");
            return;
        }
    }
    pthread_mutex_lock(&j->mu);
    if (s->held) lost = give_up_lost_locked(s, ava1_mono_ms());
    if (lost) pthread_cond_broadcast(&j->cv); /* a writer waits for room in the window */
    pthread_mutex_unlock(&j->mu);
    if (lost)
        fprintf(stderr, "[ava1] job %02x%02x%02x%02x: %llu bytes were lost with connections that broke; sent again\n",
                j->id[0], j->id[1], j->id[2], j->id[3], (unsigned long long)lost);
    pthread_mutex_lock(&s->pump_mu);
    if (!s->pages_done) emit_page_or_end(j);
    start_threads(j, 1);
    pthread_mutex_unlock(&s->pump_mu);
}

/* The receiver's map just arrived: start the reader and the writers now rather than at the
 * next tick (up to 25 ms of the job's critical path). Best effort: if the tick holds
 * pump_mu it starts them itself. */
static void kick(ava1_job_t *j) {
    snd_t *s = S_(j);
    if (!attached_now(j)) return;
    if (pthread_mutex_trylock(&s->pump_mu) != 0) return;
    start_threads(j, 0);
    pthread_mutex_unlock(&s->pump_mu);
}

/* A Received (caller holds mu): the frame to free, or NULL. A frame its writer is still
 * sending is only marked (the writer frees it); a seq not in flight (a frame requeued
 * when its lane died, or a duplicate) changes nothing — its charge was held all along and
 * comes back with the receiver's Credit. */
static sframe_t *received_locked(ava1_job_t *j, snd_t *s, uint32_t seq) {
    sframe_t *f;
    for (f = s->inflight; f; f = f->next)
        if (f->seq == seq) break;
    if (!f) {
        held_t **pp, *h;
        for (pp = &s->held; (h = *pp) != NULL; pp = &h->next) {
            if (h->seq != seq) continue;
            if (h->returned) s->credit -= h->len < s->credit ? h->len : s->credit; /* it came after all */
            *pp = h->next;
            free(h);
            break;
        }
        return NULL;
    }
    unlink_inflight(s, f);
    j->bytes_received += f->len;
    if (f->sending) {
        f->acked = 1;
        return NULL;
    }
    return f;
}

/* More window from the receiver (caller holds mu). Credit frames are incremental (R2);
 * the bytes are peer-controlled, so the add saturates at cfg_window() instead of wrapping. */
static void credit_locked(snd_t *s, uint64_t n) { s->credit = window_add(s->credit, n); }

/* One JobMap page against the manifest (caller holds mu): what a receiver may name is bounded by
 * it, so pages cannot grow memory or work past it. A receiver's map names each done file once
 * (disjoint runs) and, per unfinished file, disjoint durable ranges inside it that start on group
 * boundaries: at most one per group. 0, or -1 for a map no receiver builds. */
static int map_page_locked(ava1_job_t *j, snd_t *s, const ava1_job_map_t *m) {
    ava1_r_t it;
    ava1_file_run_t r;
    ava1_file_range_t g;
    int k;
    ava1_r_init(&it, m->done, m->done_len);
    while ((k = ava1_file_run_next(&it, &r)) == 1) {
        uint64_t hi = (uint64_t)r.first + r.count, f;
        if (hi > j->m.n || (s->map_ids += r.count) > j->m.n) return -1;
        for (f = r.first; f < hi; f++) ava1_bits_set(&s->skip, (uint32_t)f);
    }
    if (k != 0) return -1;
    ava1_r_init(&it, m->partial, m->partial_len);
    while ((k = ava1_file_range_next(&it, &g)) == 1) {
        uint64_t size, end;
        if (g.file_id >= j->m.n || j->m.e[g.file_id].kind != AVA1_ENTRY_FILE) return -1;
        size = j->m.e[g.file_id].size;
        end = sat_add(g.offset, g.len);
        if (end > size || ++s->map_ranges > j->m.bytes / AVA1_GROUP_LEN + j->m.n) return -1;
        if (!s->durable[g.file_id]) s->durable[g.file_id] = calloc(1, sizeof(ava1_rset_t));
        if (!s->durable[g.file_id]) continue; /* no memory: the bytes are sent again */
        (void)ava1_rset_add(s->durable[g.file_id], g.offset, end);
        if ((uint64_t)s->durable[g.file_id]->n > ava1_groups_of(size)) return -1;
    }
    return k == 0 ? 0 : -1;
}

/* A range of a large file arrived damaged (SPEC.md §13.6): it alone is read and sent again. 0, or 1 to close the
 * session: a range the file does not have. */
static int on_range_retry(ava1_job_t *j, snd_t *s, const ava1_file_retry_t *r) {
    const ava1_ment_t *e = &j->m.e[r->file_id];
    uint64_t end = sat_add(r->offset, r->len), g, all;
    uint32_t cutoff = ava1_data_cfg()->cutoff ? ava1_data_cfg()->cutoff : (256u << 10), tries = 0;
    char detail[128];
    int rc;
    if (!r->has_offset || !r->has_len || !r->len || r->len > AVA1_RANGE_MAX || r->offset % AVA1_GROUP_LEN != 0 || e->kind != AVA1_ENTRY_FILE ||
        e->size < cutoff || end > e->size || (end != e->size && end % AVA1_GROUP_LEN != 0))
        return 1;
    pthread_mutex_lock(&j->mu);
    for (g = r->offset / AVA1_GROUP_LEN; g * AVA1_GROUP_LEN < end; g++) {
        uint32_t n = ava1_tally_add(&j->bad_blocks, r->file_id, g);
        if (n > tries) tries = n;
    }
    rc = tries < AVA1_BLOCK_TRIES ? again_add_locked(s, r->file_id, r->offset, r->len) : 0;
    pthread_cond_broadcast(&j->cv);
    pthread_mutex_unlock(&j->mu);
    all = __atomic_add_fetch(&j->damaged_blocks, g - r->offset / AVA1_GROUP_LEN, __ATOMIC_RELAXED);
    if (tries >= AVA1_BLOCK_TRIES || ava1_damage_logged(all)) {
        snprintf(detail, sizeof detail, "bytes=%llu..%llu try=%u of %u, %llu blocks in this job", (unsigned long long)r->offset,
                 (unsigned long long)end, tries, AVA1_BLOCK_TRIES, (unsigned long long)all);
        ava1_apply_log_file(j, r->file_id, "damaged-block", detail);
    }
    if (tries >= AVA1_BLOCK_TRIES) ava1_data_fail_soon(j, AVA1_ERR_VERIFY, "a block was damaged on the way every time (faulty memory or network?)");
    return rc;
}

/* The receiver asks for a whole file again. */
static int on_file_retry(ava1_job_t *j, snd_t *s, const ava1_file_retry_t *r) {
    const char *why = r->reason == AVA1_RETRY_VERIFY ? "root-mismatch" : r->reason == AVA1_RETRY_IO ? "part-file-gone" : NULL;
    uint64_t all = __atomic_add_fetch(&j->files_restarted, 1, __ATOMIC_RELAXED);
    uint32_t tries = 0;
    char detail[64];
    int rc;
    pthread_mutex_lock(&j->mu);
    if (r->reason == AVA1_RETRY_VERIFY) tries = ava1_tally_add(&j->bad_files, r->file_id, 0);
    forget_locked(s, r->file_id);
    rc = tries < AVA1_FILE_TRIES ? retry_add_locked(j, s, r->file_id) : 0;
    pthread_cond_broadcast(&j->cv);
    pthread_mutex_unlock(&j->mu);
    if (why && (tries >= AVA1_FILE_TRIES || ava1_damage_logged(all))) {
        snprintf(detail, sizeof detail, "at the receiver, sent again (try=%u of %u)", tries, AVA1_FILE_TRIES);
        ava1_apply_log_file(j, r->file_id, why, detail);
    }
    if (tries >= AVA1_FILE_TRIES) ava1_data_fail_soon(j, AVA1_ERR_VERIFY, "a file was damaged on the way every time (faulty memory or network?)");
    return rc;
}

static int on_frame(ava1_job_t *j, uint8_t type, const uint8_t *body, size_t len) {
    snd_t *s = S_(j);
    __atomic_store_n(&s->heard_ms, ava1_mono_ms(), __ATOMIC_RELAXED);
    switch (type) {
    case AVA1_TYPE_JOB_MAP: {
        ava1_job_map_t m;
        if (ava1_job_map_decode(body, len, &m) != 0) return 1;
        if (m.status != AVA1_STATUS_OK) {
            /* A reader-thread hook never ends a job itself (C4): the job thread does. */
            ava1_data_fail_soon(j, m.status, "the receiver refused the job");
            return 0;
        }
        pthread_mutex_lock(&j->mu);
        if (s->have_map) {
            /* The map is final once its last page is in: the reader may already be reading
             * skip and the durable range sets without the lock, so a later map (a Resume's
             * answer, or a peer's stray one) must not touch them. Re-sending is always safe. */
            pthread_mutex_unlock(&j->mu);
            return 0;
        }
        if (map_page_locked(j, s, &m) != 0) {
            pthread_mutex_unlock(&j->mu);
            ava1_data_fail_soon(j, AVA1_ERR_PROTOCOL, "the receiver's map names files or bytes the manifest does not have");
            return 0;
        }
        if (m.last) {
            uint32_t f;
            s->have_map = 1;
            for (f = 0; f < j->m.n; f++)
                if (ava1_bits_get(&s->skip, f)) (void)got_locked(j, s, f, 1);
        }
        pthread_mutex_unlock(&j->mu);
        if (m.last) kick(j);
        return 0;
    }
    case AVA1_TYPE_RECEIVED: {
        ava1_received_t r;
        sframe_t *f;
        if (ava1_received_decode(body, len, &r) != 0) return 1;
        pthread_mutex_lock(&j->mu);
        f = received_locked(j, s, r.seq);
        pthread_mutex_unlock(&j->mu);
        sent_all(j);
        if (f) {
            free(f->msg);
            free(f);
        }
        return 0;
    }
    case AVA1_TYPE_CREDIT: {
        ava1_credit_t c;
        if (ava1_credit_decode(body, len, &c) != 0) return 1;
        pthread_mutex_lock(&j->mu);
        credit_locked(s, c.bytes);
        pthread_cond_broadcast(&j->cv);
        pthread_mutex_unlock(&j->mu);
        return 0;
    }
    case AVA1_TYPE_FILE_RETRY: {
        ava1_file_retry_t r;
        if (ava1_file_retry_decode(body, len, &r) != 0 || r.file_id >= j->m.n) return 1;
        return r.has_offset || r.has_len ? on_range_retry(j, s, &r) : on_file_retry(j, s, &r);
    }
    case AVA1_TYPE_DURABLE: {
        /* What the receiver has for good: its hashes are not needed any more, nor what was counted of it. */
        ava1_durable_t d;
        ava1_r_t it;
        ava1_file_run_t run;
        ava1_file_range_t g;
        int over = 0;
        if (ava1_durable_decode(body, len, &d) != 0) return 0;
        pthread_mutex_lock(&j->mu);
        ava1_r_init(&it, d.files, d.files_len);
        while (ava1_file_run_next(&it, &run) == 1) {
            kept_t **pp = &s->kept, *k;
            over |= got_locked(j, s, run.first, run.count);
            while ((k = *pp) != NULL) {
                if (k->id < run.first || k->id - run.first >= run.count) {
                    pp = &k->next;
                    continue;
                }
                *pp = k->next;
                kept_free(k);
            }
        }
        ava1_r_init(&it, d.ranges, d.ranges_len);
        while (j->bad_blocks.n && ava1_file_range_next(&it, &g) == 1)
            ava1_tally_drop(&j->bad_blocks, g.file_id, g.offset / AVA1_GROUP_LEN, sat_add(sat_add(g.offset, g.len), AVA1_GROUP_LEN - 1) / AVA1_GROUP_LEN);
        pthread_mutex_unlock(&j->mu);
        if (over) ava1_send_over(j->id);
        return 0;
    }
    case AVA1_TYPE_JOB_OPEN_ACK: {
        /* Sending to another console (SPEC.md §18): we opened the job there, and its answer
         * carries the window. A download never gets one (it sends its own). */
        ava1_job_open_ack_t a;
        if (ava1_job_open_ack_decode(body, len, &a) != 0) return 1;
        if (a.status != AVA1_STATUS_OK) {
            char why[sizeof j->message];
            snprintf(why, sizeof why, "the other console refused: %.*s", a.has_message ? (int)a.message_len : 0,
                     a.has_message ? (const char *)a.message : "");
            ava1_data_fail_soon(j, a.status, why);
            return 0;
        }
        pthread_mutex_lock(&j->mu);
        credit_locked(s, a.credit);
        pthread_cond_broadcast(&j->cv);
        pthread_mutex_unlock(&j->mu);
        return 0;
    }
    case AVA1_TYPE_JOB_DONE:
    case AVA1_TYPE_JOB_CANCEL:
        if (type == AVA1_TYPE_JOB_DONE) ava1_send_over(j->id);
        else {
            ava1_job_cancel_t c;
            uint8_t from[16];
            pthread_mutex_lock(&j->cmu);
            memcpy(from, j->sid, 16);
            pthread_mutex_unlock(&j->cmu);
            if (ava1_job_cancel_decode(body, len, &c) == 0) ava1_send_cancelled(&c, from, j->owner);
        }
        /* The peer concluded the job: stop, never answer with a JobDone of our own (C10). */
        ava1_log_job_event(type == AVA1_TYPE_JOB_DONE ? "peer-done" : "peer-cancel", j, AVA1_STATUS_OK);
        pthread_mutex_lock(&j->mu);
        if (!j->finished) { /* how it ended there is how it ended: a status reader asks us */
            ava1_job_done_t d;
            if (type == AVA1_TYPE_JOB_DONE && ava1_job_done_decode(body, len, &d) == 0) {
                j->final_status = d.status;
                j->files_done = d.files;
                j->bytes_durable = d.bytes;
                if (d.status != AVA1_STATUS_OK)
                    snprintf(j->message, sizeof j->message, "%.*s", d.has_message ? (int)d.message_len : 0,
                             d.has_message ? (const char *)d.message : "");
            } else if (type == AVA1_TYPE_JOB_CANCEL) {
                j->final_status = AVA1_ERR_CANCELLED;
                snprintf(j->message, sizeof j->message, "cancelled by the receiver");
            }
            j->parked_at_ms = ava1_mono_ms();
        }
        s->stop = 1;
        j->finished = 1;
        j->concluded_ms = ava1_mono_ms() | 1u; /* the peer ended it: the table may let it go */
        pthread_cond_broadcast(&j->cv);
        pthread_mutex_unlock(&j->mu);
        return 0;
    default:
        return 0; /* Status: progress the engine shows; nothing to do here */
    }
}

/* The stage-timer line is opt-in, like the Rust side's AVA1_TIMING: the
 * console has no environment to set, so a flag file in the debug directory turns it on (the host
 * build, which runs this code in ava1-ctest, also honours the environment variable). Read once per
 * job. */
/* AVA1_TIMING_FLAG: a file whose presence turns the line on, when the build names one
 * (-DAVA1_TIMING_FLAG='"/path/to/flag"'); else only the environment does. */
#ifndef AVA1_TIMING_FLAG
#define AVA1_TIMING_FLAG NULL
#endif
int ava1_send_timing_enabled(void) {
    const char *flag = AVA1_TIMING_FLAG;
    return getenv("AVA1_TIMING") != NULL || (flag != NULL && access(flag, F_OK) == 0);
}

static void role_free(ava1_job_t *j) {
    snd_t *s = S_(j);
    sframe_t *f;
    uint32_t i;
    if (!s) return;
    pthread_mutex_lock(&j->mu);
    s->stop = 1;
    pthread_cond_broadcast(&j->cv);
    pthread_mutex_unlock(&j->mu);
    if (s->reader_started) pthread_join(s->reader, NULL);
    for (i = 1; i <= AVA1_MAX_LANES; i++)
        if (s->writer_started[i]) pthread_join(s->writer[i], NULL); /* each exits on stop */
    if (s->sent_frames && ava1_send_timing_enabled()) {
        uint64_t t0 = s->t_open;
        fprintf(stderr,
                "ava1 send: walk=%llums first_send=+%llums last_send=+%llums reader_end=+%llums files=%u "
                "frames=%llu bytes=%llu reader_wait=%llums send=%llums writer_idle=%llums\n",
                (unsigned long long)(s->walk_us / 1000), (unsigned long long)((s->t_first_send - t0) / 1000),
                (unsigned long long)((s->t_last_send - t0) / 1000),
                (unsigned long long)(s->reader_end ? (s->reader_end - t0) / 1000 : 0), j->m.n,
                (unsigned long long)s->sent_frames, (unsigned long long)s->sent_bytes,
                (unsigned long long)(s->reader_wait_us / 1000), (unsigned long long)(s->send_us / 1000),
                (unsigned long long)(s->idle_us / 1000));
    }
    while ((f = s->ready) != NULL) {
        s->ready = f->next;
        free(f->msg);
        free(f);
    }
    while ((f = s->inflight) != NULL) {
        s->inflight = f->next;
        free(f->msg);
        free(f);
    }
    for (i = 0; s->durable && i < j->m.n; i++)
        if (s->durable[i]) {
            ava1_rset_clear(s->durable[i]);
            free(s->durable[i]);
        }
    free(s->durable);
    while (s->kept) {
        kept_t *k = s->kept;
        s->kept = k->next;
        kept_free(k);
    }
    held_free(s);
    free(s->again);
    free(s->retry);
    ava1_bits_free(&s->retry_set);
    ava1_bits_free(&s->skip);
    ava1_bits_free(&s->got);
    pthread_mutex_destroy(&s->pump_mu);
    free(s);
    j->role = NULL;
}

/* One download open at a time from the check that its session lives until its job is listed: an open whose
 * session ended while it waited for the drive must not end the job the device's next session opened. */
static pthread_mutex_t g_take_mu = PTHREAD_MUTEX_INITIALIZER;

/* ---- a listing that outlives its session (SPEC.md §12.10) ----
 * To list a big folder takes a console seconds (a Switch: about 1,000 files each), and a link that is cut sooner would
 * begin it again every time. So the listing of a download goes on when its session ends, and the next session of the
 * same job waits for it, or finds it finished. It is kept for a while also after it was used, for the session after
 * that one. A folder that is listed quickly is listed anew each time.
 *
 * It serves only to go on after a lost connection. An application may use one job id for each backup of a folder, and
 * a new run that got the listing of the one before would miss what is new and call itself complete. So it goes when
 * the job is over or the receiver has all files for good (ava1_send_over), and it is not for an open whose job's last
 * session still lives, nor for one that comes long after that session ended, nor for a program that was started since. */
#define WALKS 4u
#define WALK_WANT_MS 20000u          /* a listing nobody has asked for that long is given up */
#define WALK_COPY_MAX (8u << 20)     /* a larger one is handed over, not kept as well */
uint32_t ava1_send_walk_slow_ms = 1000, ava1_send_walk_keep_ms = 60000, ava1_send_walk_again_ms = 10000;
uint32_t ava1_send_test_walks;

typedef struct {
    int used, done, rc;
    uint8_t id[16], peer[32];
    char root[AVA1_MAX_PATH + 1];
    uint64_t want_ms, done_ms;
    int64_t prog;     /* the opener's program: another start of it is a new run, which must see what is new */
    int has_sid;      /* the last session that used it (none has yet: 0) */
    uint8_t sid[16];
    int arrived;      /* all of that one's files were on the other side: see ava1_send_arrived */
    int gone;         /* the session that began it (`by`) cancelled the download */
    int left;         /* ... or does not run it any more */
    uint8_t by[16];
    uint64_t seen_ms; /* when that one was last seen alive, or the listing was finished */
    ava1_mstore_t m;
} walk_t;
static struct {
    pthread_mutex_t mu;
    walk_t w[WALKS];
} W = { .mu = PTHREAD_MUTEX_INITIALIZER };

#define WALK_ARRIVED_MS 2000u
static uint64_t walk_again(const walk_t *w) {
    return w->arrived && ava1_send_walk_again_ms > WALK_ARRIVED_MS ? WALK_ARRIVED_MS : ava1_send_walk_again_ms;
}

static void walk_drop_locked(walk_t *w) {
    ava1_mstore_free(&w->m);
    memset(w, 0, sizeof *w);
}

void ava1_send_forget_walks(int all) {
    uint32_t i;
    for (i = 0; i < WALKS; i++) {
        walk_t *w = &W.w[i];
        uint8_t sid[16];
        uint64_t now;
        int ask, alive;
        pthread_mutex_lock(&W.mu);
        now = ava1_mono_ms(); /* with the lock: one stamped since would be 2^64 ms old */
        if (w->used && w->done && (all || now - w->done_ms > ava1_send_walk_keep_ms || now - w->seen_ms > walk_again(w)))
            walk_drop_locked(w);
        ask = w->used && w->done && w->has_sid;
        memcpy(sid, w->sid, 16);
        pthread_mutex_unlock(&W.mu);
        alive = ask && ava1_server_alive(sid); /* not under our lock: it takes the server's */
        if (!alive) continue;
        pthread_mutex_lock(&W.mu);
        if (w->used && w->done && w->has_sid && memcmp(w->sid, sid, 16) == 0) w->seen_ms = ava1_mono_ms();
        pthread_mutex_unlock(&W.mu);
    }
}

void ava1_send_over(const uint8_t id[16]) {
    uint32_t i;
    pthread_mutex_lock(&W.mu);
    for (i = 0; i < WALKS; i++)
        if (W.w[i].used && W.w[i].done && memcmp(W.w[i].id, id, 16) == 0) walk_drop_locked(&W.w[i]);
    pthread_mutex_unlock(&W.mu);
}

void ava1_send_cancelled(const ava1_job_cancel_t *c, const uint8_t sid[16], const uint8_t peer[32]) {
    const int user = c->reason == AVA1_ERR_CANCELLED;
    uint32_t i;
    if (user) ava1_send_over(c->job_id);
    pthread_mutex_lock(&W.mu);
    for (i = 0; i < WALKS; i++)
        if (W.w[i].used && !W.w[i].done && memcmp(W.w[i].id, c->job_id, 16) == 0) {
            if (user && memcmp(W.w[i].peer, peer, 32) == 0) W.w[i].gone = 1; /* also one a lost session began: a new run must not get it */
            else if (!user && memcmp(W.w[i].by, sid, 16) == 0) W.w[i].left = 1;
        }
    pthread_mutex_unlock(&W.mu);
}

void ava1_send_arrived(const uint8_t id[16]) {
    uint32_t i;
    pthread_mutex_lock(&W.mu);
    for (i = 0; i < WALKS; i++)
        if (W.w[i].used && W.w[i].done && memcmp(W.w[i].id, id, 16) == 0) W.w[i].arrived = 1;
    pthread_mutex_unlock(&W.mu);
}

typedef struct {
    const uint8_t *sid, *id;
    walk_t *w; /* NULL: no room to let it go on without its session */
} walk_ctx_t;

static int sid_alive(const uint8_t *sid) { return !sid || ava1_server_alive(sid); }

static int open_cancelled(const uint8_t *id, const uint8_t *sid) { return sid && ava1_open_cancelled(id, sid); }

static int walk_stop(void *ctx) {
    walk_ctx_t *c = ctx;
    uint32_t gap = __atomic_load_n(&ava1_send_test_walk_gap_ms, __ATOMIC_SEQ_CST);
    int stop, left = 0;
    if (gap) ava1_platform_sleep_ms(gap);
    if (c->w) {
        pthread_mutex_lock(&W.mu);
        stop = c->w->gone;
        left = c->w->left;
        pthread_mutex_unlock(&W.mu);
        if (stop) return 1;
    }
    if (!c->sid && ava1_beginning_cancelled(c->id)) return 1; /* a send to another console */
    if (open_cancelled(c->id, c->sid)) return 1;
    if (!left && sid_alive(c->sid)) return 0;
    if (!c->w || !ava1_data_running()) return 1;
    pthread_mutex_lock(&W.mu);
    stop = ava1_mono_ms() - c->w->want_ms > WALK_WANT_MS;
    pthread_mutex_unlock(&W.mu);
    return stop;
}

/* What is in the folder `root`, for the download `id` of `peer`, whose program is `prog` (-1: it does not say): *m, and 0 or an error of ava1_mstore_walk_until. */
static int walk_for(const uint8_t id[16], const uint8_t peer[32], const uint8_t *sid, int64_t prog, const char *root, ava1_mstore_t *m) {
    walk_ctx_t c = { .sid = sid, .id = id, .w = NULL };
    uint8_t last[16];
    int waited = 0, here;
    uint64_t t0;
    uint32_t i;
    int rc, keep;
    ava1_send_forget_walks(0);
    pthread_mutex_lock(&W.mu);
    for (i = 0; i < WALKS; i++) {
        walk_t *w = &W.w[i];
        if (!w->used || memcmp(w->id, id, 16) != 0 || memcmp(w->peer, peer, 32) != 0 || strcmp(w->root, root) != 0) continue;
        if (w->prog != prog && w->prog >= 0 && prog >= 0) { /* it was killed, say, and its session is no broken link */
            if (w->done) walk_drop_locked(w);
            else w->gone = 1;
            break;
        }
        while (w->used && !w->done && memcmp(w->id, id, 16) == 0) { /* another session's, still at it */
            w->want_ms = ava1_mono_ms();
            waited = 1;
            pthread_mutex_unlock(&W.mu);
            if (!sid_alive(sid) || !ava1_data_running()) return AVA1_E_IO;
            if (open_cancelled(id, sid)) return AVA1_E_CLOSED; /* the listing is the other session's, and goes on for who wants it */
            ava1_platform_sleep_ms(10);
            pthread_mutex_lock(&W.mu);
        }
        if (waited) {
            pthread_mutex_unlock(&W.mu);
            if (open_cancelled(id, sid)) return AVA1_E_CLOSED;
            pthread_mutex_lock(&W.mu);
        }
        if (!w->used || !w->done || memcmp(w->id, id, 16) != 0 || memcmp(w->peer, peer, 32) != 0 || strcmp(w->root, root) != 0) break;
        /* Nothing was lost when its last session still lives: this is a new run. (A session whose link died without a
         * word lives on for a while. So one that has waited here takes the listing, which is newer than its open.) */
        if (w->has_sid && !waited) {
            int alive;
            memcpy(last, w->sid, 16);
            pthread_mutex_unlock(&W.mu);
            alive = ava1_server_alive(last);
            pthread_mutex_lock(&W.mu);
            if (!w->used || !w->done || memcmp(w->id, id, 16) != 0 || !w->has_sid || memcmp(w->sid, last, 16) != 0) break;
            if (alive) {
                walk_drop_locked(w);
                break;
            }
        }
        if (!sid || ava1_mono_ms() - w->seen_ms > walk_again(w)) {
            walk_drop_locked(w);
            break;
        }
        if (w->m.n * sizeof *w->m.e + w->m.arena_len > WALK_COPY_MAX || ava1_mstore_copy(m, &w->m) != 0) {
            *m = w->m;
            memset(&w->m, 0, sizeof w->m);
            walk_drop_locked(w);
        } else {
            w->has_sid = 1;
            memcpy(w->sid, sid, 16);
            w->arrived = 0;
            w->seen_ms = ava1_mono_ms();
        }
        pthread_mutex_unlock(&W.mu);
        return 0;
    }
    for (i = 0; i < WALKS && W.w[i].used; i++) {}
    if (i == WALKS) { /* the finished one that was wanted longest ago makes room */
        uint32_t k;
        for (k = 0; k < WALKS; k++)
            if (W.w[k].done && (i == WALKS || W.w[k].seen_ms < W.w[i].seen_ms)) i = k;
        if (i < WALKS) walk_drop_locked(&W.w[i]);
    }
    if (i < WALKS) {
        c.w = &W.w[i];
        memset(c.w, 0, sizeof *c.w);
        c.w->used = 1;
        memcpy(c.w->id, id, 16);
        memcpy(c.w->peer, peer, 32);
        snprintf(c.w->root, sizeof c.w->root, "%s", root);
        c.w->prog = prog;
        c.w->want_ms = ava1_mono_ms();
        if (sid) memcpy(c.w->by, sid, 16);
    }
    pthread_mutex_unlock(&W.mu);
    __atomic_add_fetch(&ava1_send_test_walks, 1, __ATOMIC_SEQ_CST);
    t0 = ava1_mono_ms();
    rc = ava1_mstore_walk_until(m, root, AVA1_WALK_FOLLOW, ava1_data_cfg()->refuse_link, walk_stop, &c);
    if (rc != 0 && open_cancelled(id, sid)) rc = AVA1_E_CLOSED;
    if (!c.w) return rc;
    if (c.w->gone && rc != 0) rc = AVA1_E_CLOSED; /* written once, under W.mu, before the walk saw it */
    keep = rc == 0 && ava1_mono_ms() - t0 >= ava1_send_walk_slow_ms;
    pthread_mutex_lock(&W.mu);
    here = !c.w->left && sid_alive(sid);
    if (!keep || !sid || c.w->gone || (here && m->n * sizeof *m->e + m->arena_len > WALK_COPY_MAX)) {
        walk_drop_locked(c.w); /* one that waits for it lists the folder itself, or hears the same error */
    } else if (here) {
        if (ava1_mstore_copy(&c.w->m, m) != 0) {
            walk_drop_locked(c.w);
        } else {
            c.w->has_sid = 1;
            memcpy(c.w->sid, sid, 16);
        }
    } else {
        c.w->m = *m; /* for the job's next session */
        memset(m, 0, sizeof *m);
        rc = c.w->left ? AVA1_E_CLOSED : AVA1_E_IO;
        c.w->has_sid = 1; /* not for a new run in this one */
        memcpy(c.w->sid, sid, 16);
    }
    if (c.w->used) {
        c.w->done = 1;
        c.w->done_ms = c.w->seen_ms = ava1_mono_ms();
    }
    pthread_mutex_unlock(&W.mu);
    return rc;
}

/* Ends what is listed under the id and may be ended by this open. 0, or -1 with the refusal in `ack`. Caller holds
 * g_take_mu.
 * A sender's state lives only in memory: a download of this id starts over. Only a download, and only this device's
 * or one no session drives (as an upload moves to another device, #444): any other job under the id (an upload, a
 * copy, a send to another console, a download another session is running) is not this JobOpen's to end. */
static int take_id(const uint8_t id[16], const uint8_t peer[32], const uint8_t *sid, ava1_job_open_ack_t *ack, char *msg,
                   size_t cap, ava1_job_t **old) {
    ava1_job_t *j;
    int rc, download, mine;
    *old = NULL;
    if (!sid_alive(sid)) {
        ack->status = AVA1_ERR_BUSY;
        snprintf(msg, cap, "the session has ended");
        return -1;
    }
    if (!(j = ava1_job_find(id))) return 0;
    pthread_mutex_lock(&j->mu);
    download = j->kind == AVA1_JOB_DOWNLOAD && !j->c2c;
    mine = memcmp(j->owner, peer, 32) == 0;
    pthread_mutex_unlock(&j->mu);
    if (download && !mine && !ava1_server_has_cap(AVA1_CAP_SHARED_JOBS)) rc = -1;
    else rc = download ? ava1_job_unlist(j, !mine) : 1;
    /* Taking it down waits for its reader, and a drive may take long to answer: the caller does it without g_take_mu. */
    *old = j;
    if (rc == 1) {
        ack->status = AVA1_ERR_PROTOCOL;
        snprintf(msg, cap, "another job is running under this id");
        return -1;
    }
    if (rc == -1) {
        ack->status = AVA1_ERR_UNKNOWN_JOB;
        snprintf(msg, cap, "this job belongs to another device");
        return -1;
    }
    return 0;
}

ava1_job_t *ava1_send_open(const ava1_job_open_t *o, const uint8_t peer[32], const uint8_t *sid,
                           ava1_job_open_ack_t *ack, char *msg, size_t cap) {
    const ava1_data_cfg_t *cfg = ava1_data_cfg();
    ava1_job_t *j;
    snd_t *s;
    struct stat st;
    char root[AVA1_MAX_PATH + 1];
    ava1_mstore_t m;
    ava1_job_t *old;
    uint64_t t0, walk_us;
    int rc, waits = 0;
    memset(ack, 0, sizeof *ack);
    memcpy(ack->job_id, o->job_id, 16);
    msg[0] = 0;
    memcpy(root, o->root, o->root_len);
    root[o->root_len] = 0;
    /* The same rule as an upload's root (ava1_recv_open): absolute, and the rest follows the
     * manifest path rules (SPEC.md 11.2), so no ".." can walk a read policy's prefix out of the
     * folder it allows. Checked before may_read, which then sees a plain path. */
    if (root[0] != '/' || !ava1_path_ok((const uint8_t *)root + 1, o->root_len - 1)) {
        ack->status = AVA1_ERR_PATH;
        snprintf(msg, cap, "the source is not a valid path");
        return NULL;
    }
    if (!cfg->may_read || !cfg->may_read(root, (o->flags & AVA1_JF_UNSAFE_READ) != 0)) {
        ack->status = AVA1_ERR_PATH;
        snprintf(msg, cap, "reading %s is not allowed", root);
        return NULL;
    }
    if (stat(root, &st) != 0) {
        ack->status = AVA1_ERR_PATH;
        snprintf(msg, cap, "%s: %s", root, strerror(errno));
        return NULL;
    }
    if (ava1_data_test_open_work_delay_ms) ava1_platform_sleep_ms(ava1_data_test_open_work_delay_ms);
    pthread_mutex_lock(&g_take_mu);
    rc = take_id(o->job_id, peer, sid, ack, msg, cap, &old);
    pthread_mutex_unlock(&g_take_mu);
    if (old) ava1_job_put(old);
    if (rc != 0) return NULL;
    if (open_cancelled(o->job_id, sid)) { /* while the drive woke up */
        ack->status = AVA1_ERR_CANCELLED;
        return NULL;
    }
    /* Before there is a job: its id stays free for the device's next session, should this one end meanwhile. */
    memset(&m, 0, sizeof m);
    t0 = now_us();
    rc = !S_ISDIR(st.st_mode) ? ava1_mstore_single(&m, root) : walk_for(o->job_id, peer, sid, o->has_run ? (int64_t)(o->run >> 16) : -1, root, &m);
    walk_us = now_us() - t0;
    if (rc != 0) {
        char why[160];
        ava1_mstore_why(&m, root, why, sizeof why);
        ava1_mstore_free(&m);
        ack->status = rc == AVA1_E_BADPATH ? AVA1_ERR_PATH : rc == AVA1_E_CLOSED ? AVA1_ERR_CANCELLED : AVA1_ERR_IO;
        snprintf(msg, cap, "%s", why);
        return NULL;
    }
    for (;;) {
        pthread_mutex_lock(&g_take_mu);
        rc = take_id(o->job_id, peer, sid, ack, msg, cap, &old);
        if (rc == 0 && !old && (!ava1_job_retiring(o->job_id) || ++waits > 3000 || !ava1_data_running())) break;
        pthread_mutex_unlock(&g_take_mu);
        if (old) ava1_job_put(old);
        else if (rc == 0) ava1_platform_sleep_ms(10); /* a cancel or the open before this one takes the last run down; take_id ends this when the session ends */
        if (rc != 0) {
            ava1_mstore_free(&m);
            return NULL;
        }
    }
    j = ava1_job_create(o->job_id, peer);
    if (j) j->kind = AVA1_JOB_DOWNLOAD; /* before another open looks at it */
    pthread_mutex_unlock(&g_take_mu);
    if (!j) {
        ava1_mstore_free(&m);
        ack->status = AVA1_ERR_BUSY;
        snprintf(msg, cap, "too many jobs, or this job is still closing; try again");
        return NULL;
    }
    s = calloc(1, sizeof *s);
    if (!s) {
        ava1_mstore_free(&m);
        ava1_job_free_one(o->job_id);
        ava1_job_put(j);
        ack->status = AVA1_ERR_BUSY;
        snprintf(msg, cap, "not enough memory for the job");
        return NULL;
    }
    pthread_mutex_init(&s->pump_mu, NULL);
    /* No park stamp until the open is done, or the reaper could take the job away under it. Every way out of here ends the job or stamps it. */
    j->parked_at_ms = 0;
    j->kind = AVA1_JOB_DOWNLOAD;
    j->flags = o->flags;
    snprintf(j->src, sizeof j->src, "%s", root);
    j->role = s;
    j->role_free = role_free;
    s->single = !S_ISDIR(st.st_mode);
    s->t_open = t0;
    s->walk_us = walk_us;
    j->m = m;
    s->in_order = (o->flags & AVA1_JF_ORDERED) != 0;
    s->credit = window_add(0, o->has_credit ? o->credit : (16u << 20));
    if (ava1_bits_init(&s->skip, j->m.n) != 0 || ava1_bits_init(&s->got, j->m.n) != 0 ||
        !(s->durable = calloc((size_t)j->m.n + 1, sizeof *s->durable)) ||
        !(j->lf = calloc((size_t)j->m.n + 1, sizeof *j->lf)) || ava1_bits_init(&j->done, j->m.n) != 0) {
        ack->status = AVA1_ERR_BUSY;
        snprintf(msg, cap, "not enough memory for the job");
        ava1_job_free_one(o->job_id);
        ava1_job_put(j);
        return NULL;
    }
    j->on_frame = on_frame;
    j->on_lane_change = lane_change;
    j->on_tick = on_tick;
    if (ava1_apply_start(j) != 0) {
        ack->status = AVA1_ERR_INTERNAL;
        snprintf(msg, cap, "cannot start the job's threads");
        ava1_job_free_one(o->job_id);
        ava1_job_put(j);
        return NULL;
    }
    j->parked_at_ms = ava1_mono_ms(); /* until a session attaches */
    ack->status = AVA1_STATUS_OK;
    return j;
}

void ava1_send_start(ava1_job_t *j) {
    snd_t *s = S_(j);
    uint16_t lanes[AVA1_MAX_LANES];
    uint8_t sid[16];
    int n, i, attached;
    uint16_t l;
    pthread_mutex_lock(&j->cmu);
    attached = j->attached;
    memcpy(sid, j->sid, 16);
    pthread_mutex_unlock(&j->cmu);
    if (!attached) return;
    /* Lanes already up when the job was (re-)attached never produced a lane-change event
     * for it. */
    n = ava1_server_lanes(sid, lanes);
    pthread_mutex_lock(&j->mu);
    /* A re-attach (a wire Resume): writers of an earlier session's lanes are retired —
     * their frames requeued with their charge held — whether or not that session's lane
     * deaths ever reached the job (it was parked first). */
    for (l = 1; l <= AVA1_MAX_LANES; l++)
        if (s->writer_up[l] && memcmp(s->wsid[l], sid, 16) != 0) lane_down_locked(s, l);
    for (i = 0; i < n; i++) lane_up_locked(s, lanes[i], sid);
    pthread_cond_broadcast(&j->cv);
    pthread_mutex_unlock(&j->mu);
}

/* ---- tests only: the window and the queues, driven step by step ------------------- */

#define TEST_TAKEN 64
static ava1_job_t *g_tj;
static sframe_t *g_taken[TEST_TAKEN];

void ava1_send_test_begin(uint64_t credit) {
    snd_t *s = calloc(1, sizeof *s);
    if (s) pthread_mutex_init(&s->pump_mu, NULL);
    g_tj = calloc(1, sizeof *g_tj);
    memset(g_taken, 0, sizeof g_taken);
    pthread_mutex_init(&g_tj->mu, NULL);
    pthread_cond_init(&g_tj->cv, NULL);
    s->credit = credit;
    g_tj->role = s;
}

void ava1_send_test_end(void) {
    snd_t *s = S_(g_tj);
    sframe_t *f;
    uint32_t i;
    for (i = 0; i < TEST_TAKEN; i++) /* a frame between pick and settle is on neither list */
        if (g_taken[i]) {
            sframe_t *p;
            int listed = 0;
            for (p = s->ready; p; p = p->next) listed |= p == g_taken[i];
            for (p = s->inflight; p; p = p->next) listed |= p == g_taken[i];
            if (!listed) {
                free(g_taken[i]->msg);
                free(g_taken[i]);
            }
        }
    while ((f = s->ready) != NULL) {
        s->ready = f->next;
        free(f->msg);
        free(f);
    }
    while ((f = s->inflight) != NULL) {
        s->inflight = f->next;
        free(f->msg);
        free(f);
    }
    held_free(s);
    free(s->retry);
    ava1_bits_free(&s->retry_set);
    pthread_mutex_destroy(&s->pump_mu);
    free(s);
    g_tj->m.n = 0;
    pthread_cond_destroy(&g_tj->cv);
    pthread_mutex_destroy(&g_tj->mu);
    free(g_tj);
    g_tj = NULL;
}

/* The reader's put of one `len`-byte frame: put_frame's return. */
int ava1_send_test_put(uint64_t len) {
    uint8_t *m = malloc(len ? (size_t)len : 1);
    if (!m) return -ENOMEM;
    return put_frame(g_tj, AVA1_TYPE_BUNDLE, m, (size_t)len);
}

/* The lane's writer picks its next frame: the frame's seq, 0 when it takes none. */
uint32_t ava1_send_test_take(uint16_t lane) {
    snd_t *s = S_(g_tj);
    sframe_t *f = NULL;
    uint32_t i;
    pthread_mutex_lock(&g_tj->mu);
    if (s->writer_up[lane] == 1) f = pick_locked(s, lane);
    pthread_mutex_unlock(&g_tj->mu);
    if (!f) return 0;
    for (i = 0; i < TEST_TAKEN; i++)
        if (!g_taken[i]) {
            g_taken[i] = f;
            break;
        }
    return f->seq;
}

/* The writer's send of frame `seq` returned `rc`: settle_locked's answer. */
int ava1_send_test_settle(uint32_t seq, int rc) {
    snd_t *s = S_(g_tj);
    uint32_t i;
    int k = -2;
    for (i = 0; i < TEST_TAKEN; i++)
        if (g_taken[i] && g_taken[i]->seq == seq) {
            sframe_t *f = g_taken[i];
            g_taken[i] = NULL;
            pthread_mutex_lock(&g_tj->mu);
            k = settle_locked(s, f, rc);
            pthread_mutex_unlock(&g_tj->mu);
            break;
        }
    return k;
}

/* A lane event; an up lane's writer counts as started (what on_tick does). */
void ava1_send_test_lane(uint16_t lane, int up) {
    snd_t *s = S_(g_tj);
    lane_change(g_tj, lane, up);
    pthread_mutex_lock(&g_tj->mu);
    if (up && s->writer_up[lane] == 2) s->writer_up[lane] = 1;
    pthread_mutex_unlock(&g_tj->mu);
}

void ava1_send_test_received(uint32_t seq) {
    sframe_t *f;
    uint32_t i;
    pthread_mutex_lock(&g_tj->mu);
    f = received_locked(g_tj, S_(g_tj), seq);
    pthread_mutex_unlock(&g_tj->mu);
    if (f) {
        for (i = 0; i < TEST_TAKEN; i++)
            if (g_taken[i] == f) g_taken[i] = NULL;
        free(f->msg);
        free(f);
    }
}

void ava1_send_test_credit(uint64_t n) {
    pthread_mutex_lock(&g_tj->mu);
    credit_locked(S_(g_tj), n);
    pthread_mutex_unlock(&g_tj->mu);
}

/* The job's tick `ms` from now: the bytes given up as lost. */
uint64_t ava1_send_test_lost(uint64_t ms) {
    uint64_t lost;
    pthread_mutex_lock(&g_tj->mu);
    lost = give_up_lost_locked(S_(g_tj), ava1_mono_ms() + ms);
    pthread_mutex_unlock(&g_tj->mu);
    return lost;
}

void ava1_send_test_stopping(void) {
    pthread_mutex_lock(&g_tj->mu);
    g_tj->stopping = 1;
    pthread_cond_broadcast(&g_tj->cv);
    pthread_mutex_unlock(&g_tj->mu);
}

/* A FileRetry for `id` from the receiver, the job's manifest having `files` files: on_frame's
 * return (1 = close). */
int ava1_send_test_file_retry(uint32_t id, uint32_t files) {
    ava1_file_retry_t r;
    uint8_t b[64];
    ava1_w_t w;
    g_tj->m.n = files;
    memset(&r, 0, sizeof r);
    r.file_id = id;
    ava1_w_init(&w, b, sizeof b);
    if (ava1_file_retry_encode(&r, &w) != 0) return -1;
    return on_frame(g_tj, AVA1_TYPE_FILE_RETRY, b, w.len);
}

/* The files waiting for a re-read; take != 0 hands them to the reader (as its loop does). */
uint32_t ava1_send_test_retries(int take) {
    snd_t *s = S_(g_tj);
    uint32_t *ids = NULL, n;
    pthread_mutex_lock(&g_tj->mu);
    n = s->retry_n;
    if (take) (void)retry_take_locked(s, &ids, &n);
    pthread_mutex_unlock(&g_tj->mu);
    free(ids);
    return n;
}

/* out: credit, ready frames, queued bytes, in-flight frames. */
void ava1_send_test_state(uint64_t out[4]) {
    snd_t *s = S_(g_tj);
    sframe_t *f;
    pthread_mutex_lock(&g_tj->mu);
    out[0] = s->credit;
    out[1] = 0;
    for (f = s->ready; f; f = f->next) out[1]++;
    out[2] = s->queued;
    out[3] = 0;
    for (f = s->inflight; f; f = f->next) out[3]++;
    pthread_mutex_unlock(&g_tj->mu);
}
