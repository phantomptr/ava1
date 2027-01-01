/* `job.parked` and `job.discard` (SPEC.md §7.1.2): the caller's unfinished uploads as their job
 * directories hold them. Nothing here runs unless a peer asks: no transfer reads or writes anything of
 * it, and the listing only reads (it never truncates a torn journal, unlike a resume). */
#include "ava1_parked.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "ava1_data.h"
#include "ava1_frame.h"
#include "ava1_internal.h"
#include "ava1_job.h"
#include "ava1_journal.h"
#include "ava1_manifest.h"
#include "ava1_platform.h"
#include "ava1_ranges.h"
#include "ava1_recv.h"
#include "blake3.h"

#define PARKED_PAGE_MAX 64u
#define DIR_CAP 760

static const uint8_t JMAGIC[8] = { 'A', 'V', 'A', '1', 'J', 'N', 'L', '1' };

static uint32_t le32(const uint8_t *p) {
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) | ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
}

static int hexval(char c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    return -1;
}

/* A job directory's name: 32 lower-case hex digits. */
static int parse_id(const char *name, uint8_t id[16]) {
    int i;
    if (strlen(name) != 32) return -1;
    for (i = 0; i < 16; i++) {
        int hi = hexval(name[2 * i]), lo = hexval(name[2 * i + 1]);
        if (hi < 0 || lo < 0) return -1;
        id[i] = (uint8_t)(hi << 4 | lo);
    }
    return 0;
}

/* The statuses that end an upload for good (as ava1_recv.c's done_is_final). */
static int final_status(uint16_t st) {
    return st == AVA1_STATUS_OK || st == AVA1_ERR_EXISTS || st == AVA1_ERR_CROSS_DEVICE;
}

/* The whole journal, read only. NULL when it is missing or not a journal. */
static uint8_t *read_journal(const char *dir, size_t *n) {
    char p[DIR_CAP + 16];
    struct stat st;
    uint8_t *b;
    int fd;
    snprintf(p, sizeof p, "%s/journal", dir);
    if ((fd = open(p, O_RDONLY)) < 0) return NULL;
    if (fstat(fd, &st) != 0 || st.st_size < (off_t)sizeof JMAGIC || st.st_size > (off_t)(64u << 20)) {
        close(fd);
        return NULL;
    }
    *n = (size_t)st.st_size;
    b = malloc(*n);
    if (b && (pread(fd, b, *n, 0) != (ssize_t)*n || memcmp(b, JMAGIC, sizeof JMAGIC) != 0)) {
        free(b);
        b = NULL;
    }
    close(fd);
    return b;
}

typedef int (*rec_fn)(void *ctx, uint8_t kind, const uint8_t *body, size_t len);

/* Visits the intact records in order, stopping where a resume's replay would (SPEC.md §14.1). */
static void each_record(const uint8_t *b, size_t n, rec_fn fn, void *ctx) {
    size_t at = sizeof JMAGIC;
    while (n - at >= 8) {
        uint32_t len = le32(b + at);
        if (len == 0 || len > n - at - 8) break;
        if (ava1_crc32c(b + at + 4, len) != le32(b + at + 4 + len)) break;
        if (fn(ctx, b[at + 4], b + at + 5, len - 1) != 0) break;
        at += 8 + len;
    }
}

/* ---- is it unfinished? ------------------------------------------------------------- */

typedef struct {
    int done;        /* the last record so far is a Done that ends the job for good */
    int seen_open, tree;
} end_t;

/* A new folder that found its place taken at the end is not over: it has all its files in .ava-part, goes to its place once that
 * is free, and can be discarded. */
static int over(uint16_t status, int tree) { return final_status(status) && !(tree && status == AVA1_ERR_EXISTS); }

static int end_visit(void *ctx, uint8_t kind, const uint8_t *body, size_t len) {
    end_t *e = ctx;
    if (!e->seen_open) {
        ava1_jnl_open_t o;
        if (kind != AVA1_JNL_OPEN) return 1;
        e->seen_open = 1;
        e->tree = ava1_jnl_open_decode(body, len, &o) == 0 && (o.staged & 1) && !(o.flags & AVA1_JF_SINGLE_FILE);
        return 0;
    }
    if (kind == AVA1_JNL_DONE) {
        ava1_jnl_done_t d;
        e->done = ava1_jnl_done_decode(body, len, &d) == 0 && over(d.status, e->tree);
    } else if (kind != AVA1_JNL_SWEEP) { /* a sweep only settles files the Done already counted */
        e->done = 0;
    }
    return 0;
}

/* ---- the progress, replayed read-only ------------------------------------------------ */

typedef struct {
    const ava1_mstore_t *m;
    ava1_bits_t done;
    ava1_rset_t **r; /* durable ranges, by file id, allocated as they appear */
    int bad;
} prog_t;

static void prog_forget(prog_t *p, uint32_t i) {
    ava1_bits_clear(&p->done, i);
    if (p->r[i]) ava1_rset_clear(p->r[i]);
}

static void prog_ranges(prog_t *p, const uint8_t *b, uint32_t len) {
    ava1_r_t it;
    ava1_file_range_t g;
    ava1_r_init(&it, b, len);
    while (ava1_file_range_next(&it, &g) == 1) {
        if (g.file_id >= p->m->n || p->m->e[g.file_id].kind != AVA1_ENTRY_FILE || g.len == 0) continue;
        if (!p->r[g.file_id] && !(p->r[g.file_id] = calloc(1, sizeof(ava1_rset_t)))) {
            p->bad = 1;
            return;
        }
        if (ava1_rset_add(p->r[g.file_id], g.offset, g.offset + g.len) != 0) p->bad = 1;
    }
}

static void prog_done(prog_t *p, const uint8_t *b, uint32_t len) {
    ava1_r_t it;
    ava1_file_run_t run;
    ava1_r_init(&it, b, len);
    while (ava1_file_run_next(&it, &run) == 1) {
        uint64_t f;
        for (f = run.first; f < (uint64_t)run.first + run.count && f < p->m->n; f++) {
            if (p->m->e[f].kind != AVA1_ENTRY_FILE) continue;
            ava1_bits_set(&p->done, (uint32_t)f);
            if (p->r[f]) ava1_rset_clear(p->r[f]);
        }
    }
}

static int prog_visit(void *ctx, uint8_t kind, const uint8_t *body, size_t len) {
    prog_t *p = ctx;
    uint32_t i;
    switch (kind) {
    case AVA1_JNL_OPEN:
        return 0;
    case AVA1_JNL_BATCH: {
        ava1_jnl_batch_t b;
        if (ava1_jnl_batch_decode(body, len, &b) != 0) return 1;
        prog_ranges(p, b.ranges, b.ranges_len);
        prog_done(p, b.files, b.files_len);
        return 0;
    }
    case AVA1_JNL_RESET: {
        ava1_jnl_reset_t x;
        if (ava1_jnl_reset_decode(body, len, &x) != 0) return 1;
        if (x.file_id < p->m->n) prog_forget(p, x.file_id);
        return 0;
    }
    case AVA1_JNL_SNAPSHOT: {
        ava1_jnl_snapshot_t s;
        if (ava1_jnl_snapshot_decode(body, len, &s) != 0) return 1;
        for (i = 0; i < p->m->n; i++) prog_forget(p, i);
        prog_ranges(p, s.ranges, s.ranges_len);
        prog_done(p, s.done, s.done_len);
        return 0;
    }
    case AVA1_JNL_DONE:
    case AVA1_JNL_SWEEP:
        return 0;
    default:
        return 1;
    }
}

/* The stored manifest's shape (SPEC.md §7.1.2): BLAKE3 over, for every entry in order,
 * kind (u8) ‖ size (u64le) ‖ path length (u16le) ‖ path. */
static void shape_of(const ava1_mstore_t *m, uint8_t out[32]) {
    blake3_hasher h;
    uint32_t i;
    blake3_hasher_init(&h);
    for (i = 0; i < m->n; i++) {
        uint8_t head[11];
        uint64_t sz = m->e[i].size;
        int k;
        head[0] = m->e[i].kind;
        for (k = 0; k < 8; k++) head[1 + k] = (uint8_t)(sz >> (8 * k));
        head[9] = (uint8_t)m->e[i].path_len;
        head[10] = (uint8_t)(m->e[i].path_len >> 8);
        blake3_hasher_update(&h, head, sizeof head);
        blake3_hasher_update(&h, ava1_mstore_path(m, i), m->e[i].path_len);
    }
    blake3_hasher_finalize(&h, out, 32);
}

/* Fills the counters and shape of `e` from the job directory. Unusable progress (no manifest, or one the
 * journal was not written for) reads as nothing done, as a resume would take it. */
static void summarize(const char *dir, const uint8_t *jb, size_t jn, const uint8_t mhash[32], ava1_parked_job_t *e) {
    uint8_t *blob, hash[32];
    size_t len;
    ava1_mstore_t m;
    prog_t p;
    uint32_t i;
    memset(&m, 0, sizeof m);
    if (ava1_manifest_file_read(dir, &blob, &len) != 0) return;
    if (ava1_mstore_from_blob(&m, blob, len) != 0) {
        free(blob);
        ava1_mstore_free(&m);
        return;
    }
    free(blob);
    e->files_total = m.files;
    e->bytes_total = m.bytes;
    shape_of(&m, e->shape);
    ava1_mstore_hash(&m, hash);
    memset(&p, 0, sizeof p);
    p.m = &m;
    p.r = calloc((size_t)m.n + 1, sizeof *p.r);
    if (memcmp(hash, mhash, 32) == 0 && p.r && ava1_bits_init(&p.done, m.n) == 0) {
        each_record(jb, jn, prog_visit, &p);
        if (!p.bad)
            for (i = 0; i < m.n; i++) {
                if (m.e[i].kind != AVA1_ENTRY_FILE) continue;
                if (ava1_bits_get(&p.done, i)) {
                    e->files_done++;
                    e->bytes_done += m.e[i].size;
                } else if (p.r[i]) {
                    uint64_t c = ava1_rset_covered(p.r[i]);
                    e->bytes_done += c < m.e[i].size ? c : m.e[i].size;
                }
            }
    }
    if (p.r) {
        for (i = 0; i < m.n; i++)
            if (p.r[i]) {
                ava1_rset_clear(p.r[i]);
                free(p.r[i]);
            }
        free(p.r);
    }
    ava1_bits_free(&p.done);
    ava1_mstore_free(&m);
}

/* ---- job.parked ---------------------------------------------------------------------- */

typedef struct {
    uint8_t id[16];
    uint64_t mtime;
} cand_t;

static int cand_newest_first(const void *a, const void *b) {
    const cand_t *x = a, *y = b;
    if (x->mtime != y->mtime) return x->mtime > y->mtime ? -1 : 1;
    return memcmp(x->id, y->id, 16);
}

/* The directory's JnlOpen, when the job is an upload the caller opened: 1, 0, or AVA1_JNL_LATER. */
static int peek_mine(const char *dir, const uint8_t peer[32], uint8_t *buf, size_t cap, ava1_jnl_open_t *o) {
    int rc = ava1_jnl_peek_open(dir, buf, cap, o);
    if (rc != 0) return rc == AVA1_JNL_LATER ? rc : 0;
    return o->kind == AVA1_JOB_UPLOAD && o->has_owner && memcmp(o->owner, peer, 32) == 0 && o->root_len > 0 &&
           o->root_len <= AVA1_MAX_PATH;
}

static uint64_t last_write(const char *dir) {
    char p[DIR_CAP + 16];
    struct stat st, js;
    uint64_t t = 0;
    if (stat(dir, &st) == 0) t = (uint64_t)st.st_mtime;
    snprintf(p, sizeof p, "%s/journal", dir);
    if (stat(p, &js) == 0 && (uint64_t)js.st_mtime > t) t = (uint64_t)js.st_mtime;
    return t;
}

static int running_now(const uint8_t id[16]) {
    ava1_job_t *j = ava1_job_find(id);
    int r = 0;
    if (j) {
        r = __atomic_load_n(&j->attached, __ATOMIC_RELAXED) != 0 && !j->finished;
        ava1_job_put(j);
    }
    return r;
}

/* The same item from the job table, for an upload of the caller's whose journal cannot be read now: it is open for
 * its job, and a Switch opens no file that is open for writing. `root` holds AVA1_MAX_PATH + 1 bytes. 1, or 0 when it
 * is not listed, not the caller's, or not unfinished. */
static int from_table(const uint8_t id[16], const uint8_t peer[32], char *root, ava1_parked_job_t *e) {
    ava1_job_t *j = ava1_job_find(id);
    int ok;
    if (!j) return 0;
    pthread_mutex_lock(&j->mu);
    ok = j->kind == AVA1_JOB_UPLOAD && j->has_jnl_owner && memcmp(j->jnl_owner, peer, 32) == 0 && j->have_manifest &&
         !(j->finished && over(j->final_status, j->staged && !(j->flags & AVA1_JF_SINGLE_FILE)));
    if (ok) {
        memset(e, 0, sizeof *e);
        memcpy(e->job_id, id, 16);
        e->flags = j->flags;
        e->staged = (uint8_t)((j->staged ? 1 : 0) | (j->dest_held ? AVA1_STAGED_HELD : 0));
        snprintf(root, AVA1_MAX_PATH + 1, "%s", j->root);
        e->root = (const uint8_t *)root;
        e->root_len = (uint16_t)strlen(root);
        e->files_total = j->m.files;
        e->bytes_total = j->m.bytes;
        e->files_done = j->files_done;
        e->bytes_done = j->bytes_durable < j->m.bytes ? j->bytes_durable : j->m.bytes;
        shape_of(&j->m, e->shape);
    }
    pthread_mutex_unlock(&j->mu);
    ava1_job_put(j);
    return ok;
}

int ava1_parked_list(const uint8_t peer[32], const uint8_t *body, uint32_t len, uint8_t *out, size_t cap,
                     size_t *out_len) {
    const ava1_data_cfg_t *cfg = ava1_data_cfg();
    ava1_job_parked_list_t q;
    ava1_job_parked_result_t res;
    cand_t *c = NULL, *grown;
    size_t nc = 0, ccap = 0, k;
    uint8_t *ob = NULL, *items = NULL;
    char *dir = NULL;
    DIR *d;
    struct dirent *de;
    ava1_w_t iw, w;
    uint32_t limit;
    int rc = AVA1_STATUS_OK, err = 0;
    if (ava1_job_parked_list_decode(body, len, &q) != 0) return AVA1_ERR_PROTOCOL;
    limit = q.limit == 0 || q.limit > PARKED_PAGE_MAX ? PARKED_PAGE_MAX : q.limit;
    ob = malloc(AVA1_MAX_PATH + 256);
    dir = malloc(DIR_CAP);
    if (!ob || !dir) {
        rc = AVA1_ERR_INTERNAL;
        goto out;
    }
    d = cfg->jobs_dir[0] ? opendir(cfg->jobs_dir) : NULL;
    if (!d && cfg->jobs_dir[0] && errno != ENOENT) err = errno;
    while (d && (de = ava1_next_entry(d, &err)) != NULL) {
        ava1_jnl_open_t o;
        uint8_t id[16];
        uint8_t *jb;
        size_t jn = 0;
        end_t e;
        int mine;
        if (parse_id(de->d_name, id) != 0) continue;
        snprintf(dir, DIR_CAP, "%s/%s", cfg->jobs_dir, de->d_name);
        mine = peek_mine(dir, peer, ob, AVA1_MAX_PATH + 256, &o);
        if (mine == AVA1_JNL_LATER) {
            ava1_parked_job_t pj;
            if (!from_table(id, peer, (char *)ob, &pj)) continue;
        } else {
            if (mine != 1 || !(jb = read_journal(dir, &jn))) continue;
            memset(&e, 0, sizeof e);
            each_record(jb, jn, end_visit, &e);
            free(jb);
            if (e.done) continue; /* finished, or ended for good: nothing to take up */
        }
        if (nc == ccap) {
            ccap = ccap ? 2 * ccap : 32;
            if (!(grown = realloc(c, ccap * sizeof *c))) {
                rc = AVA1_ERR_INTERNAL;
                break;
            }
            c = grown;
        }
        memcpy(c[nc].id, id, 16);
        c[nc++].mtime = last_write(dir);
    }
    if (d) closedir(d);
    if (err && rc == AVA1_STATUS_OK) rc = ava1_try_later(err) ? AVA1_ERR_BUSY : AVA1_ERR_IO; /* not a list with some missing */
    if (rc != AVA1_STATUS_OK) goto out;
    if (nc) qsort(c, nc, sizeof *c, cand_newest_first);
    /* One item: 16 + 4 + 1 + 1 + 4 + 4 + 8 + 8 + 8 + 32 + 2 + root + 2 (ext count) + 4 (item length). */
    items = malloc((size_t)limit * (AVA1_MAX_PATH + 128u) + 16u);
    if (!items) {
        rc = AVA1_ERR_INTERNAL;
        goto out;
    }
    ava1_w_init(&iw, items, (size_t)limit * (AVA1_MAX_PATH + 128u) + 16u);
    memset(&res, 0, sizeof res);
    for (k = q.offset; k < nc && res.jobs_count < limit; k++) {
        ava1_parked_job_t pj;
        ava1_jnl_open_t o;
        uint8_t *jb;
        size_t jn = 0;
        int mine;
        ava1_job_dir(cfg->jobs_dir, c[k].id, dir, DIR_CAP);
        /* Read again: the directory may have gone or changed since the walk. */
        mine = peek_mine(dir, peer, ob, AVA1_MAX_PATH + 256, &o);
        if (mine == AVA1_JNL_LATER) {
            if (!from_table(c[k].id, peer, (char *)ob, &pj)) continue;
        } else {
            if (mine != 1 || !(jb = read_journal(dir, &jn))) continue;
            memset(&pj, 0, sizeof pj);
            memcpy(pj.job_id, c[k].id, 16);
            pj.flags = o.flags;
            pj.staged = o.staged;
            pj.root = o.root;
            pj.root_len = o.root_len;
            summarize(dir, jb, jn, o.manifest_hash, &pj);
            free(jb);
        }
        pj.mtime = c[k].mtime;
        pj.running = (uint8_t)running_now(c[k].id);
        if (ava1_parked_job_append(&iw, &pj) != 0) break;
        res.jobs_count++;
    }
    res.jobs = items;
    res.jobs_len = (uint32_t)iw.len;
    res.total = (uint32_t)nc;
    ava1_w_init(&w, out, cap);
    if (iw.err || ava1_job_parked_result_encode(&res, &w) != 0) rc = AVA1_ERR_INTERNAL;
    else *out_len = w.len;
out:
    free(items);
    free(c);
    free(dir);
    free(ob);
    return rc;
}

/* ---- job.discard --------------------------------------------------------------------- */

uint32_t ava1_parked_test_discard_delay_ms;

/* The job was cancelled a moment ago and its threads are ending: until they have, its id is taken. */
static void let_go(const uint8_t id[16]) {
    int i;
    for (i = 0; i < 150 && ava1_data_running(); i++) {
        ava1_job_t *j = ava1_job_find(id);
        const int ends = j ? j->stopping != 0 : ava1_job_retiring(id);
        if (j) ava1_job_put_nowait(j);
        if (!ends) return;
        ava1_platform_sleep_ms(20);
    }
}

int ava1_parked_discard(const uint8_t peer[32], const uint8_t *body, uint32_t len, uint8_t *out, size_t cap,
                        size_t *out_len) {
    const ava1_data_cfg_t *cfg = ava1_data_cfg();
    ava1_job_ref_t r;
    ava1_jnl_open_t o;
    ava1_job_t *j, *hold = NULL;
    uint8_t *ob;
    char *dir, *root;
    int rc = AVA1_STATUS_OK, mine;
    (void)out;
    (void)cap;
    *out_len = 0;
    if (ava1_job_ref_decode(body, len, &r) != 0) return AVA1_ERR_PROTOCOL;
    if (!cfg->jobs_dir[0]) return AVA1_ERR_UNKNOWN_JOB;
    ob = malloc(AVA1_MAX_PATH + 256);
    dir = malloc(DIR_CAP);
    root = malloc(AVA1_MAX_PATH + 1);
    if (!ob || !dir || !root) {
        rc = AVA1_ERR_INTERNAL;
        goto out;
    }
    ava1_job_dir(cfg->jobs_dir, r.job_id, dir, DIR_CAP);
    let_go(r.job_id);
    /* Only the caller's own upload, as job.parked listed it: another key is told nothing more. */
    mine = peek_mine(dir, peer, ob, AVA1_MAX_PATH + 256, &o);
    if (mine == AVA1_JNL_LATER && (j = ava1_job_find(r.job_id)) != NULL) {
        /* Parked in the table, its journal may be open: this caller's own is closed first, then read. */
        if (memcmp(j->owner, peer, 32) != 0) {
            ava1_job_put(j);
            mine = 0; /* somebody else's */
        }
        else if (ava1_job_retire_parked(j) == 0) mine = peek_mine(dir, peer, ob, AVA1_MAX_PATH + 256, &o);
    }
    if (mine != 1) {
        rc = mine == AVA1_JNL_LATER ? AVA1_ERR_BUSY : AVA1_ERR_UNKNOWN_JOB;
        goto out;
    }
    memcpy(root, o.root, o.root_len);
    root[o.root_len] = 0;
    /* (One that has ended, with an error, is driven by nobody, though its session may be there still.) */
    if ((j = ava1_job_find(r.job_id)) != NULL && ava1_job_retire_ended(j) != 0) {
        /* In the table: a session drives it (refused), or it is parked and leaves the table first, so
         * nothing of it writes while its files go. */
        int t = ava1_job_retire_parked(j);
        if (t != 0) {
            rc = AVA1_ERR_BUSY;
            if (cap) snprintf((char *)out, cap, "%s", t == -1 ? "the upload is running" : "the upload is still closing; try again");
            *out_len = cap ? strlen((char *)out) : 0;
            goto out;
        }
    }
    if (ava1_jnl_ended_ok(dir) < 0) {
        rc = AVA1_ERR_BUSY;
        if (cap) snprintf((char *)out, cap, "%s", "this upload's journal cannot be read right now; try again");
        *out_len = cap ? strlen((char *)out) : 0;
        goto out;
    }
    if (ava1_jnl_ended_ok(dir)) { /* it has ended since it was listed: what has its names now is another one's */
        rc = AVA1_ERR_UNKNOWN_JOB;
        goto out;
    }
    if (ava1_drive_away(dir, root, o.flags) == 1) { /* with its journal gone nobody would ever remove what is on it */
        rc = AVA1_ERR_IO;
        if (cap) snprintf((char *)out, cap, "%s", "the drive with this upload's files is not connected");
        *out_len = cap ? strlen((char *)out) : 0;
        goto out;
    }
    let_go(r.job_id); /* it may have left the table just now */
    /* Its id is held while the files go, so no JobOpen (nor recovery) starts on the same directory. So is its destination: a
     * new upload there would lose its own empty <root> to the rmdir, and one that is running its whole .ava-part. */
    if (!(hold = ava1_data_hold(r.job_id, root, (o.staged & 1) && !(o.flags & AVA1_JF_SINGLE_FILE)))) {
        rc = AVA1_ERR_BUSY;
        if (cap) snprintf((char *)out, cap, "%s", ava1_job_retiring(r.job_id) ? "the upload is still closing; try again" : "another transfer is writing to the same place; try again when it has ended");
        *out_len = cap ? strlen((char *)out) : 0;
        goto out;
    }
    {
        uint32_t ms = __atomic_load_n(&ava1_parked_test_discard_delay_ms, __ATOMIC_RELAXED);
        if (ms) ava1_platform_sleep_ms(ms);
    }
    {
        /* The journal is the only thing that knows of these files: it goes last, and only when they are gone. */
        const char *self = strrchr(dir, '/');
        int left = ava1_drop_unfinished(cfg->jobs_dir, self ? self + 1 : dir, 1, NULL);
        if (left != 0) {
            rc = left == AVA1_JNL_LATER ? AVA1_ERR_BUSY : AVA1_ERR_IO;
            if (left != AVA1_JNL_LATER) {
                if (cap) snprintf((char *)out, cap, "some of its unfinished files could not be removed; try again");
                *out_len = cap ? strlen((char *)out) : 0;
            }
            goto out;
        }
    }
    if (ava1_rm_tree(dir) != 0) rc = AVA1_ERR_IO;
out:
    if (hold) {
        ava1_job_free_one(hold->id);
        ava1_job_put(hold);
    }
    free(ob);
    free(dir);
    free(root);
    return rc;
}
