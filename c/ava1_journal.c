#if defined(__linux__) && !defined(_GNU_SOURCE)
#define _GNU_SOURCE 1 /* F_SETLEASE */
#endif
#include "ava1_journal.h"
#include "ava1_manifest.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/time.h>
#if defined(__APPLE__) || defined(__FreeBSD__)
#include <sys/sysctl.h>
#endif
#include <time.h>
#include <unistd.h>

#include "ava1_frame.h"
#include "ava1_data.h"
#include "ava1_internal.h"
#include "ava1_job.h"
#include "ava1_manifest.h"
#include "ava1_recv.h"
#include "ava1_wire.h"

static const uint8_t MAGIC[8] = { 'A', 'V', 'A', '1', 'J', 'N', 'L', '1' };

static int write_all_fd(int fd, const uint8_t *p, size_t n) {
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

/* ---- fsync with retry (SPEC.md §12.6) ------------------------------------------------ */

/* Tests only (0 in the payload): the next `ava1_fsync_test_fail_n` calls of ava1_fsync_retry
 * fail with this errno instead of reaching the disk. */
int ava1_fsync_test_fail_n, ava1_fsync_test_errno;
unsigned ava1_fsync_retries_total; /* retries made since start (a statistic) */
unsigned ava1_fsync_calls_total;   /* fsync tries made since start (tests count them per batch) */

/* Sony's kernel hands some errors back as 0x8002xxxx instead of an errno; the low 16 bits are the errno. */
static int fsync_errno(int e) {
    return (unsigned)e >= 0x80020000u && (unsigned)e <= 0x8002ffffu ? (int)((unsigned)e & 0xffffu) : e;
}

int ava1_fsync_transient(int e) {
    e = fsync_errno(e);
    /* EIO, ENOSPC, EDQUOT, EBADF, EROFS... are not hiccups: EIO in particular is the kernel
     * saying the data did not reach the drive, and asking again proves nothing. */
    return e == EINTR || e == EAGAIN || e == EBUSY || e == ETIMEDOUT || e == ENOENT || e == ENXIO || e == ENODEV;
}

static int fsync_once(int fd) {
    __atomic_add_fetch(&ava1_fsync_calls_total, 1, __ATOMIC_RELAXED);
    int n = __atomic_load_n(&ava1_fsync_test_fail_n, __ATOMIC_SEQ_CST);
    while (n > 0) {
        if (__atomic_compare_exchange_n(&ava1_fsync_test_fail_n, &n, n - 1, 0, __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST))
            return ava1_fsync_test_errno ? ava1_fsync_test_errno : EIO;
    }
    return fsync(fd) == 0 ? 0 : errno;
}

#define FSYNC_TRIES 5u /* the first call and four retries */

int ava1_fsync_retry(int fd, int (*stopping)(void *), void *arg, int *retried) {
    static const unsigned backoff_ms[FSYNC_TRIES - 1] = { 20, 60, 200, 600 };
    unsigned attempt;
    int e = 0;
    if (retried) *retried = 0;
    for (attempt = 0; attempt < FSYNC_TRIES; attempt++) {
        if (attempt) {
            unsigned ms = backoff_ms[attempt - 1];
            /* in slices a stop can cut */
            while (ms) {
                unsigned step = ms < 20u ? ms : 20u;
                struct timespec ts = { 0, (long)step * 1000000L };
                if (stopping && stopping(arg)) return fsync_errno(e);
                nanosleep(&ts, NULL);
                ms -= step;
            }
        }
        e = fsync_once(fd);
        if (e == 0) {
            if (attempt) {
                if (retried) *retried = 1;
                fprintf(stderr, "[ava1] fsync succeeded on retry %u\n", attempt);
            }
            return 0;
        }
        if (!ava1_fsync_transient(e) || attempt + 1 == FSYNC_TRIES) {
            if (attempt) fprintf(stderr, "[ava1] fsync failed after %u retries: errno 0x%x\n", attempt, (unsigned)e);
            return fsync_errno(e); /* callers tell an errno from "stopped" by its sign: Sony's form is negative */
        }
        __atomic_add_fetch(&ava1_fsync_retries_total, 1, __ATOMIC_RELAXED);
        fprintf(stderr, "[ava1] fsync failed (errno 0x%x), retry %u of %u\n", (unsigned)e, attempt + 1,
                FSYNC_TRIES - 1);
    }
    return fsync_errno(e);
}

static void put32(uint8_t *p, uint32_t v) {
    p[0] = (uint8_t)v;
    p[1] = (uint8_t)(v >> 8);
    p[2] = (uint8_t)(v >> 16);
    p[3] = (uint8_t)(v >> 24);
}

static uint32_t get32(const uint8_t *p) {
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) | ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
}

/* len ‖ kind ‖ body ‖ crc(kind ‖ body) in one heap buffer. */
static uint8_t *frame_rec(uint8_t kind, const uint8_t *body, size_t len, size_t *out_len) {
    uint8_t *f = malloc(len + 9);
    if (!f) return NULL;
    put32(f, (uint32_t)(len + 1));
    f[4] = kind;
    if (len) memcpy(f + 5, body, len);
    put32(f + 5 + len, ava1_crc32c(f + 4, len + 1));
    *out_len = len + 9;
    return f;
}

static int sync_dir(const char *dir) {
    int fd = open(dir, O_RDONLY);
    if (fd < 0) return -errno;
    /* The directory fsync is the step that makes a rename durable — the one failure it
     * exists to catch (EIO) must not be swallowed, or callers report durability they
     * do not have. Rust propagates it the same way (SPEC.md §14.1). */
    int e = ava1_fsync_retry(fd, NULL, NULL, NULL), rc = e ? -e : 0;
    close(fd);
    return rc;
}

static void path_in(const char *dir, const char *name, char *out, size_t cap) {
    snprintf(out, cap, "%s/%s", dir, name);
}

/* Bounded copy of `dir` into the journal handle: the stored copy is what compact()
 * later renames through, so a silent truncation would act on the wrong path. */
static int set_dir(ava1_jnl_t *j, const char *dir) {
    int w = snprintf(j->dir, sizeof j->dir, "%s", dir);
    if (w < 0 || (size_t)w >= sizeof j->dir) return -ENAMETOOLONG;
    return 0;
}

/* tmp → fsync → rename → fsync(dir). The caller owns same-directory placement. *renamed (optional)
 * is 1 once the rename is done, even when the directory's fsync then fails: `name` is the new file. */
static int write_file_atomic_r(const char *dir, const char *name, const uint8_t *a, size_t an,
                               const uint8_t *b, size_t bn, int *renamed) {
    char tmp[600], fin[600];
    int fd, rc;
    if (renamed) *renamed = 0;
    snprintf(tmp, sizeof tmp, "%s/%s.tmp", dir, name);
    path_in(dir, name, fin, sizeof fin);
    fd = open(tmp, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    if (fd < 0) return -errno;
    rc = write_all_fd(fd, a, an);
    if (rc == 0 && bn) rc = write_all_fd(fd, b, bn);
    if (rc == 0 && (rc = ava1_fsync_retry(fd, NULL, NULL, NULL)) != 0) rc = -rc;
    close(fd);
    if (rc == 0 && rename(tmp, fin) != 0) rc = -errno; /* same directory */
    if (rc == 0 && renamed) *renamed = 1;
    if (rc == 0) rc = sync_dir(dir);
    return rc;
}

static int write_file_atomic(const char *dir, const char *name, const uint8_t *a, size_t an,
                             const uint8_t *b, size_t bn) {
    return write_file_atomic_r(dir, name, a, an, b, bn, NULL);
}

int ava1_jnl_create(ava1_jnl_t *j, const char *dir, const ava1_jnl_open_t *o) {
    uint8_t body[1200];
    ava1_w_t w;
    uint8_t *rec;
    size_t rn;
    int rc;
    char p[600];
    memset(j, 0, sizeof *j);
    j->fd = -1;
    rc = set_dir(j, dir);
    if (rc != 0) return rc;
    if (mkdir(dir, 0777) != 0 && errno != EEXIST) return -errno; /* parent must exist */
    ava1_w_init(&w, body, sizeof body);
    if (ava1_jnl_open_encode(o, &w) != 0) return AVA1_E_SPACE;
    rec = frame_rec(AVA1_JNL_OPEN, body, w.len, &rn);
    if (!rec) return -ENOMEM;
    rc = write_file_atomic(dir, "journal", MAGIC, sizeof MAGIC, rec, rn);
    free(rec);
    if (rc != 0) return rc;
    path_in(dir, "journal", p, sizeof p);
    j->fd = open(p, O_WRONLY | O_APPEND);
    if (j->fd < 0) return -errno;
    j->len = sizeof MAGIC + rn;
    return 0;
}

int ava1_jnl_open(ava1_jnl_t *j, const char *dir, ava1_jnl_visit_fn visit, void *ctx) {
    char p[600];
    struct stat st;
    uint8_t *b;
    size_t at = sizeof MAGIC, n, got = 0;
    int fd, rc;
    memset(j, 0, sizeof *j);
    j->fd = -1;
    if ((rc = set_dir(j, dir)) != 0) return rc;
    path_in(dir, "journal", p, sizeof p);
    fd = open(p, O_RDWR);
    if (fd < 0) return -errno;
    if (fstat(fd, &st) != 0) {
        int e = errno;
        close(fd);
        return -e;
    }
    n = (size_t)st.st_size;
    b = malloc(n ? n : 1);
    if (!b) {
        close(fd);
        return -ENOMEM;
    }
    while (got < n) {
        ssize_t k = pread(fd, b + got, n - got, (off_t)got);
        if (k < 0 && errno == EINTR) continue;
        if (k <= 0) {
            rc = k < 0 ? -errno : AVA1_JNL_DAMAGED;
            break;
        }
        got += (size_t)k;
    }
    if (rc == 0 && (n < sizeof MAGIC || memcmp(b, MAGIC, sizeof MAGIC) != 0)) rc = AVA1_JNL_DAMAGED;
    while (rc == 0 && n - at >= 8) {
        uint32_t len = get32(b + at);
        /* A record is 8 + len bytes. `n - at >= 8` makes the subtraction safe, and
         * comparing against the remaining bytes (rather than len + 8, which wraps on a
         * 32-bit host) keeps a hostile length from walking off the buffer. */
        if (len == 0 || len > n - at - 8) break;
        if (ava1_crc32c(b + at + 4, len) != get32(b + at + 4 + len)) break;
        if (visit && (rc = visit(ctx, b[at + 4], b + at + 5, len - 1)) != 0) {
            if (rc > 0) rc = 0;
            break;
        }
        at += 8 + len;
    }
    free(b);
    if (rc == 0 && (ftruncate(fd, (off_t)at) != 0 || fsync(fd) != 0)) rc = AVA1_JNL_STUCK;
    close(fd);
    if (rc != 0) return rc;
    j->fd = open(p, O_WRONLY | O_APPEND);
    if (j->fd < 0) return AVA1_JNL_STUCK;
    j->len = at;
    return 0;
}

int ava1_try_later(int e) {
    return e == EBUSY || e == ETXTBSY || e == EAGAIN || e == EINTR || e == EMFILE || e == ENFILE || e == ENOMEM;
}

int ava1_jnl_test_open_mode;

static int open_to_look(const char *p) {
    int mode = __atomic_load_n(&ava1_jnl_test_open_mode, __ATOMIC_RELAXED), fd;
    if (mode == 2) {
        errno = EBUSY;
        return -1;
    }
    fd = open(p, O_RDONLY);
#ifdef F_SETLEASE
    if (fd >= 0 && mode == 1 && fcntl(fd, F_SETLEASE, F_RDLCK) != 0) { /* refused while a writer has it open */
        close(fd);
        errno = EBUSY;
        return -1;
    }
#endif
    return fd;
}

int ava1_jnl_peek_open(const char *dir, uint8_t *buf, size_t cap, ava1_jnl_open_t *o) {
    char p[600];
    ssize_t n;
    uint32_t len;
    int fd;
    path_in(dir, "journal", p, sizeof p);
    if ((fd = open_to_look(p)) < 0) return ava1_try_later(errno) ? AVA1_JNL_LATER : -1;
    n = pread(fd, buf, cap, 0);
    if (n < 0 && ava1_try_later(errno)) {
        close(fd);
        return AVA1_JNL_LATER;
    }
    close(fd);
    if (n < (ssize_t)sizeof MAGIC + 8 || memcmp(buf, MAGIC, sizeof MAGIC) != 0) return -1;
    len = get32(buf + sizeof MAGIC);
    if (len < 2 || len > (size_t)n - sizeof MAGIC - 8) return -1;
    if (ava1_crc32c(buf + sizeof MAGIC + 4, len) != get32(buf + sizeof MAGIC + 4 + len)) return -1;
    if (buf[sizeof MAGIC + 4] != AVA1_JNL_OPEN) return -1;
    return ava1_jnl_open_decode(buf + sizeof MAGIC + 5, len - 1, o) == 0 ? 0 : -1;
}

int ava1_jnl_ended_ok(const char *dir) { return ava1_jnl_ended_with(dir, AVA1_STATUS_OK); }

/* The status of the Done that ends the journal. The sweep of an upload that settles behind its Done writes its records after
 * it, so a Done counts as the end as long as only those follow. 1, 0, or -1 when that cannot be seen now. */
int ava1_jnl_ended_with(const char *dir, uint16_t status) {
    ava1_jnl_done_t want = { .status = status };
    uint8_t body[16], tail[64], *rec, *b = NULL;
    char p[600];
    struct stat st;
    ava1_w_t w;
    size_t at = sizeof MAGIC, n = 0, got = 0, len = 0;
    int fd, ok = 0;
    ava1_w_init(&w, body, sizeof body);
    if (ava1_jnl_done_encode(&want, &w) != 0 || !(rec = frame_rec(AVA1_JNL_DONE, body, w.len, &len))) return -1;
    path_in(dir, "journal", p, sizeof p);
    if ((fd = open_to_look(p)) < 0) {
        const int none = errno == ENOENT || errno == ENOTDIR;
        free(rec);
        return none ? 0 : -1;
    }
    if (fstat(fd, &st) != 0) {
        close(fd);
        free(rec);
        return -1;
    }
    /* Most end with it: then the rest need not be read. */
    ok = len <= sizeof tail && (uint64_t)st.st_size > len && pread(fd, tail, len, (off_t)(st.st_size - (off_t)len)) == (ssize_t)len &&
         memcmp(tail, rec, len) == 0;
    free(rec);
    if (!ok && st.st_size > (off_t)sizeof MAGIC) {
        if (!(b = malloc((size_t)st.st_size))) {
            close(fd);
            return -1;
        }
        n = (size_t)st.st_size;
    }
    while (got < n) {
        ssize_t k = pread(fd, b + got, n - got, (off_t)got);
        if (k < 0 && errno == EINTR) continue;
        if (k <= 0) break;
        got += (size_t)k;
    }
    close(fd);
    if (got != n) {
        free(b);
        return -1;
    }
    if (n && memcmp(b, MAGIC, sizeof MAGIC) == 0)
        while (n - at >= 8) {
            const uint32_t len = get32(b + at);
            ava1_jnl_done_t d;
            if (len == 0 || len > n - at - 8 || ava1_crc32c(b + at + 4, len) != get32(b + at + 4 + len)) break;
            if (b[at + 4] == AVA1_JNL_DONE) ok = ava1_jnl_done_decode(b + at + 5, len - 1, &d) == 0 && d.status == status;
            else if (b[at + 4] != AVA1_JNL_SWEEP) ok = 0;
            at += 8 + len;
        }
    free(b);
    return ok;
}

int ava1_jnl_append(ava1_jnl_t *j, uint8_t kind, const uint8_t *body, size_t len) {
    size_t rn;
    uint8_t *rec = frame_rec(kind, body, len, &rn);
    int rc;
    off_t end;
    if (!rec) return -ENOMEM;
    /* Where this record starts: the file's end, not j->len, which lags behind a record that was
     * written but whose fsync failed (that record is in the file and stays there). */
    end = lseek(j->fd, 0, SEEK_END);
    rc = write_all_fd(j->fd, rec, rn);
    free(rec);
    /* A short write (ENOSPC, EIO) left part of a record: cut it off, or the next record would land
     * behind it and a replay, which stops at the torn one, would never see that record or any after. */
    if (rc != 0 && end >= 0 && ftruncate(j->fd, end) != 0) {
    }
    /* The record is written; only its fsync is retried (appending it again would duplicate it). */
    if (rc == 0 && (rc = ava1_fsync_retry(j->fd, NULL, NULL, NULL)) != 0) rc = -rc;
    if (rc == 0) j->len += rn;
    return rc;
}

/* The snapshot carries done/ranges/roots but not the job's terminal status, so the
 * Done body is written back after it (NULL when the job is unfinished) — a compaction
 * must never lose state (SPEC.md §14.2). */
int ava1_jnl_compact(ava1_jnl_t *j, const uint8_t *open_body, size_t open_len,
                     const uint8_t *snap_body, size_t snap_len,
                     const uint8_t *done_body, size_t done_len) {
    size_t an, bn, dn = 0;
    uint8_t *a = frame_rec(AVA1_JNL_OPEN, open_body, open_len, &an);
    uint8_t *b = frame_rec(AVA1_JNL_SNAPSHOT, snap_body, snap_len, &bn);
    uint8_t *d = done_body ? frame_rec(AVA1_JNL_DONE, done_body, done_len, &dn) : NULL;
    size_t total = sizeof MAGIC + an + bn + dn;
    uint8_t *all = (a && b && (d || !done_body)) ? malloc(total) : NULL;
    char p[600];
    int rc = -ENOMEM, renamed = 0;
    if (all) {
        memcpy(all, MAGIC, sizeof MAGIC);
        memcpy(all + sizeof MAGIC, a, an);
        memcpy(all + sizeof MAGIC + an, b, bn);
        if (d) memcpy(all + sizeof MAGIC + an + bn, d, dn);
        rc = write_file_atomic_r(j->dir, "journal", all, total, NULL, 0, &renamed);
    }
    /* Once renamed, the old journal is unlinked whatever the directory's fsync said: later records
     * must go to the new one, never to the orphaned inode a restart cannot see. */
    if (renamed) {
        close(j->fd);
        path_in(j->dir, "journal", p, sizeof p);
        j->fd = open(p, O_WRONLY | O_APPEND);
        if (j->fd < 0) rc = -errno;
        else j->len = j->least = total;
    }
    free(a);
    free(b);
    free(d);
    free(all);
    return rc;
}

void ava1_jnl_close(ava1_jnl_t *j) {
    if (j->fd >= 0) close(j->fd);
    j->fd = -1;
}

int ava1_manifest_file_write(const char *dir, const uint8_t *blob, size_t len) {
    return write_file_atomic(dir, "manifest", blob, len, NULL, 0);
}

int ava1_manifest_file_read(const char *dir, uint8_t **blob, size_t *len) {
    char p[600];
    struct stat st;
    size_t got = 0;
    int fd, rc = 0;
    path_in(dir, "manifest", p, sizeof p);
    fd = open(p, O_RDONLY);
    if (fd < 0) return -errno;
    if (fstat(fd, &st) != 0) {
        int e = errno;
        close(fd);
        return -e;
    }
    *len = (size_t)st.st_size;
    *blob = malloc(*len ? *len : 1);
    if (!*blob) rc = -ENOMEM;
    while (rc == 0 && got < *len) {
        ssize_t k = pread(fd, *blob + got, *len - got, (off_t)got);
        if (k < 0 && errno == EINTR) continue;
        if (k <= 0) rc = k < 0 ? -errno : AVA1_JNL_DAMAGED;
        else got += (size_t)k;
    }
    close(fd);
    if (rc != 0) {
        free(*blob);
        *blob = NULL;
    }
    return rc;
}

void ava1_job_dir(const char *jobs_dir, const uint8_t job_id[16], char *out, size_t cap) {
    static const char H[] = "0123456789abcdef";
    char hex[33];
    int i;
    for (i = 0; i < 16; i++) {
        hex[2 * i] = H[job_id[i] >> 4];
        hex[2 * i + 1] = H[job_id[i] & 15];
    }
    hex[32] = 0;
    snprintf(out, cap, "%s/%s", jobs_dir, hex);
}

struct dirent *ava1_next_entry(DIR *d, int *err) {
    struct dirent *e;
    errno = 0;
    e = readdir(d);
    *err = e || errno == ENOENT ? 0 : errno; /* ENOENT: the folder itself was removed meanwhile */
    return e;
}

/* = AVA1_PATH_CAP (ava1_internal.h) plus a name */
#define RM_PATH_CAP (2 * AVA1_MAX_PATH + 64 + 256)

static int rm_tree(const char *p, const struct stat *top, uint64_t *steps, const _Atomic int *stop) {
    struct dirent *e;
    struct stat st;
    int rc, removed;
    char *q;
    if (steps) __atomic_add_fetch(steps, 1, __ATOMIC_RELAXED);
    if (stop && *stop) return -EINTR;
    /* lstat, not stat: a symlink is removed, never followed — Rust's remove_dir_all has
     * the same rule, and following one here would delete a tree outside the job dir. */
    if (lstat(p, &st) != 0) return -errno;
    if (!S_ISDIR(st.st_mode)) return unlink(p) == 0 ? 0 : -errno;
    if (top && st.st_dev != top->st_dev) return -EXDEV; /* something is mounted here: not ours to empty */
    /* A staged tree's paths run to AVA1_PATH_CAP; the buffer is on the heap, as a tree can be
     * hundreds of levels deep (one per path component) and each level is a frame here. */
    q = malloc(RM_PATH_CAP);
    if (!q) return -ENOMEM;
    do { /* again as long as that helps: a drive may skip entries of a listing that others are deleted from */
        DIR *d = opendir(p);
        struct stat now;
        if (!d) {
            rc = -errno;
            break;
        }
        /* opendir follows a link: one that has just taken the folder's place would lead out of the tree. */
        if (lstat(p, &now) != 0 || !S_ISDIR(now.st_mode) || now.st_dev != st.st_dev || now.st_ino != st.st_ino) {
            closedir(d);
            rc = -EAGAIN;
            break;
        }
        removed = 0;
        while ((e = readdir(d)) != NULL) {
            int w;
            if (strcmp(e->d_name, ".") == 0 || strcmp(e->d_name, "..") == 0) continue;
            w = snprintf(q, RM_PATH_CAP, "%s/%s", p, e->d_name);
            if (w < 0 || w >= RM_PATH_CAP) continue; /* a cut path names something else (or p itself) */
            if (rm_tree(q, top ? top : &st, steps, stop) == 0) removed = 1;
            if (stop && *stop) break;
        }
        closedir(d);
        if (stop && *stop) {
            rc = -EINTR;
            break;
        }
        rc = rmdir(p) == 0 ? 0 : -errno;
    } while ((rc == -ENOTEMPTY || rc == -EEXIST) && removed);
    free(q);
    return rc;
}

int ava1_rm_tree(const char *p) { return rm_tree(p, NULL, NULL, NULL); }
int ava1_rm_tree_counted(const char *p, uint64_t *steps) { return rm_tree(p, NULL, steps, NULL); }
int ava1_rm_tree_until(const char *p, const _Atomic int *stop) { return rm_tree(p, NULL, NULL, stop); }

int ava1_dir_has_pack(const char *dir) {
    DIR *dp = opendir(dir);
    struct dirent *de;
    int has = 0, err = 0;
    if (!dp) return errno == ENOENT || errno == ENOTDIR ? 0 : AVA1_JNL_LATER;
    while (!has && (de = ava1_next_entry(dp, &err)) != NULL) has = strncmp(de->d_name, "pack.", 5) == 0;
    closedir(dp);
    return has ? 1 : err ? AVA1_JNL_LATER : 0;
}

#define AVA1_GC_LATE 4 /* so many times the normal age for a job that waits for its drive, or for its place */
#define AVA1_PACK_GC_GRACE_S (7 * 86400)
/* A clock before this is a clock that was reset, not the time (the payload did not exist before 2024). */
#define AVA1_GC_MIN_CLOCK 1704067200
/* How many starts must each see a log past its ceiling before it is given up on. */
#define AVA1_GC_STRIKES 3

uint64_t ava1_gc_test_boot_id; /* tests: nonzero replaces the real boot identity */

/* Identifies this boot: kern.boottime seconds (the PS5 kernel moves it with a clock set, so it is only half the
 * guard; the 24 h spacing below is the other half). */
static uint64_t gc_boot_id(void) {
    uint64_t t = __atomic_load_n(&ava1_gc_test_boot_id, __ATOMIC_SEQ_CST);
    if (t) return t;
#if defined(__APPLE__) || defined(__FreeBSD__)
    {
        struct timeval bt;
        size_t len = sizeof bt;
        int mib[2] = {CTL_KERN, KERN_BOOTTIME};
        if (sysctl(mib, 2, &bt, &len, NULL, 0) == 0 && bt.tv_sec > 0) return (uint64_t)bt.tv_sec;
    }
#else
    {
        FILE *f = fopen("/proc/sys/kernel/random/boot_id", "r");
        char b[64];
        uint64_t h = 1469598103934665603ull;
        size_t i, n = 0;
        if (f) {
            n = fread(b, 1, sizeof b, f);
            fclose(f);
        }
        for (i = 0; i < n; i++) h = (h ^ (uint8_t)b[i]) * 1099511628211ull;
        if (n) return h | 1;
    }
#endif
    return 0;
}

#define AVA1_GC_STRIKE_SPACING_S 86400

/* A start has seen `dir` (a job directory with a log) past its ceiling. A strike counts only when it is from
 * another boot than the previous strike AND at least 24 h after it (by the wall stamp stored with it), so a
 * helper re-sent three times in a row, or a clock set wrong, cannot add up to a deletion. <dir>/gc.strikes
 * holds "count boot stamp". Returns the count (0 when it cannot count: never give up). The directory's mtime is
 * put back, since it is the age being counted. */
static int gc_strike(const char *dir, const struct stat *st, int64_t now_unix) {
    char fp[760], buf[96];
    int fd, n = 0;
    unsigned long long pboot = 0;
    long long pstamp = 0;
    uint64_t boot = gc_boot_id();
    ssize_t k;
    if (!boot) return 0;
    snprintf(fp, sizeof fp, "%s/gc.strikes", dir);
    fd = open(fp, O_RDWR | O_CREAT, 0600);
    if (fd < 0) return 0;
    k = read(fd, buf, sizeof buf - 1);
    if (k > 0) {
        buf[k] = '\0';
        if (sscanf(buf, "%d %llu %lld", &n, &pboot, &pstamp) != 3 || n < 0 || n > 1000) n = 0, pboot = 0, pstamp = 0;
    }
    if (n == 0 || (pboot != boot && now_unix - pstamp >= AVA1_GC_STRIKE_SPACING_S)) {
        n++;
        k = snprintf(buf, sizeof buf, "%d %llu %lld", n, (unsigned long long)boot, (long long)now_unix);
        if (lseek(fd, 0, SEEK_SET) == 0 && ftruncate(fd, 0) == 0 && write(fd, buf, (size_t)k) != k) {
        }
    }
    close(fd);
    {
        struct timeval tv[2];
        tv[0].tv_sec = tv[1].tv_sec = st->st_mtime;
        tv[0].tv_usec = tv[1].tv_usec = 0;
        (void)utimes(dir, tv);
    }
    return n;
}

/* The staged destination a job writes into (`<root>.ava-part`), 0 when the job is not a staged upload (or, with
 * `copies`, a staged local copy) or has no usable journal, AVA1_JNL_LATER when it cannot be read now. */
static int staged_part(const char *job_dir, int copies, char *out, size_t cap) {
    uint8_t buf[AVA1_MAX_PATH + 256];
    ava1_jnl_open_t o;
    int rc = ava1_jnl_peek_open(job_dir, buf, sizeof buf, &o);
    if (rc != 0) return rc == AVA1_JNL_LATER ? rc : 0;
    if ((o.kind != AVA1_JOB_UPLOAD && !(copies && o.kind == AVA1_JOB_COPY)) || !(o.staged & 1) ||
        o.root_len == 0 || o.root_len >= AVA1_MAX_PATH || o.root[0] != '/')
        return 0;
    return (size_t)snprintf(out, cap, "%.*s.ava-part", (int)o.root_len, (const char *)o.root) < cap;
}

int ava1_job_dir_is_copy(const char *job_dir) {
    uint8_t buf[AVA1_MAX_PATH + 256];
    ava1_jnl_open_t o;
    return ava1_jnl_peek_open(job_dir, buf, sizeof buf, &o) == 0 && o.kind == AVA1_JOB_COPY;
}

int ava1_job_dir_id(const char *name, uint8_t id[16]) {
    size_t i;
    if (strlen(name) != 32) return 0;
    for (i = 0; i < 16; i++) {
        unsigned v;
        if (sscanf(name + 2 * i, "%2x", &v) != 1) return 0;
        id[i] = (uint8_t)v;
    }
    return 1;
}

/* The staged folder of a job this program has open itself, by its directory's name: 1 and in `out`, 0 when no such job
 * is known, -1 for a local copy when those are not asked for. */
static int open_job_part(const char *name, int copies, char *out, size_t cap) {
    uint8_t id[16];
    size_t n;
    int copy = 0;
    if (!ava1_job_dir_id(name, id)) return 0;
    if (!ava1_job_root_of(id, &copy, out, cap)) return 0;
    if (copy && !copies) return -1;
    n = strlen(out);
    return (size_t)snprintf(out + n, cap - n, ".ava-part") < cap - n;
}

/* Two names of one folder: also in other letters, when the drive has one for both (on one without file numbers it is taken for that). */
static int one_part(const char *a, const char *b) {
    const char *rest;
    struct stat x, y;
    if (strcmp(a, b) == 0) return 1;
    rest = ava1_path_below(a, b);
    return rest && !*rest && lstat(a, &x) == 0 && lstat(b, &y) == 0 && x.st_ino == y.st_ino && x.st_dev == y.st_dev;
}

/* 1 when a job directory other than `self` in jobs_dir writes into the same staged `part`: that job may still
 * resume into it, so it is not this job's to delete. AVA1_JNL_LATER when one could not be asked, 0 when none does. */
int ava1_part_shared(const char *jobs_dir, const char *self, const char *part, int copies) {
    DIR *d = opendir(jobs_dir);
    struct dirent *e;
    char p[700], other[AVA1_MAX_PATH + 16];
    int shared = 0, later = 0, err = 0;
    if (!d) return errno == ENOENT ? 0 : AVA1_JNL_LATER;
    while (!shared && (e = ava1_next_entry(d, &err)) != NULL) {
        int rc;
        if (e->d_name[0] == '.' || strcmp(e->d_name, self) == 0) continue;
        snprintf(p, sizeof p, "%s/%s", jobs_dir, e->d_name);
        rc = staged_part(p, copies, other, sizeof other);
        if (rc == AVA1_JNL_LATER && !(rc = open_job_part(e->d_name, copies, other, sizeof other))) later = 1;
        /* One that ended has its folder in its place, and writes there no more. */
        if (rc == 1 && one_part(other, part)) {
            const int ended = ava1_jnl_ended_ok(p);
            shared = ended == 0;
            if (ended < 0) later = 1;
        }
    }
    closedir(d);
    return shared ? 1 : later || err ? AVA1_JNL_LATER : 0;
}

static int gone(const char *p) { return unlink(p) == 0 || errno == ENOENT || errno == ENOTDIR; }

static int beside(char *out, size_t cap, const char *root, const char *rel, const uint8_t id[16], uint32_t file) {
    const char *s = strrchr(rel, '/');
    const int n = snprintf(out, cap, "%s/%.*s", root, s ? (int)(s - rel) + 1 : 0, rel);
    return n < 0 || (size_t)n >= cap ? -1 : n + ava1_small_name(out + n, cap - (size_t)n, id, file);
}

/* `<root>/<path>.ava-part` of the large files of a job that writes into a folder that was there (SPEC.md §11.6), and what it
 * holds back (ava1_mstore_held): left there, a later copy of the folder would take it along. A name
 * the manifest could not hold (`P` beside `P.ava-part`) was refused before it was stored, and one that a later job
 * writes too was given up by this one (take_names in ava1_recv.c), so each is this job's own. */
static int drop_merge_parts(const char *dir, const char *root, const _Atomic int *stop) {
    const char *name = strrchr(dir, '/');
    uint8_t *blob, id[16];
    size_t len;
    ava1_mstore_t m;
    uint32_t i;
    const int named = name && ava1_job_dir_id(name + 1, id);
    int rc = ava1_manifest_file_read(dir, &blob, &len), left = 0, k;
    char *p;
    if (rc != 0) return ava1_try_later(-rc) ? AVA1_JNL_LATER : 0; /* without its list nothing can be found */
    memset(&m, 0, sizeof m);
    p = malloc(RM_PATH_CAP);
    if (!p) left = AVA1_JNL_LATER;
    else if ((rc = ava1_mstore_from_blob(&m, blob, len)) == AVA1_E_IO) left = AVA1_JNL_LATER; /* no memory */
    else if (rc == 0)
        for (i = 0; i < m.n; i++) {
            const char *rel = ava1_mstore_path(&m, i);
            const int held = ava1_mstore_held(&m, rel);
            if (stop && *stop) {
                left = -1;
                break;
            }
            if (m.e[i].kind != AVA1_ENTRY_FILE) continue;
            for (k = 0; k < 3; k++) { /* the part, the whole file that waits for the job's end, and what a small one is written to */
                struct stat st;
                int n;
                if (k == 1 ? !held : k ? m.e[i].size >= AVA1_LARGE_CUTOFF : m.e[i].size < AVA1_LARGE_CUTOFF) continue;
                if (k == 2) n = named ? beside(p, RM_PATH_CAP, root, rel, id, i) : -1;
                else n = snprintf(p, RM_PATH_CAP, "%s/%s%s%s", root, rel, held ? ".ava-hold" : "", k ? "" : ".ava-part");
                if (n < 0 || n >= RM_PATH_CAP) continue;
                if (lstat(p, &st) != 0 ? errno != ENOENT && errno != ENOTDIR : S_ISREG(st.st_mode) && !gone(p)) left = -1;
            }
        }
    free(p);
    free(blob);
    ava1_mstore_free(&m);
    return left;
}

int ava1_drop_unfinished(const char *jobs_dir, const char *name, int wanted, const _Atomic int *stop) {
    uint8_t *buf = malloc(AVA1_MAX_PATH + 256);
    char *dir = malloc(700), *part = malloc(AVA1_MAX_PATH + 16), *root = malloc(AVA1_MAX_PATH + 1);
    ava1_jnl_open_t o;
    struct stat st;
    int rc = AVA1_JNL_LATER;
    if (!buf || !dir || !part || !root) goto out;
    snprintf(dir, 700, "%s/%s", jobs_dir, name);
    if ((rc = ava1_jnl_peek_open(dir, buf, AVA1_MAX_PATH + 256, &o)) != 0) {
        if (rc != AVA1_JNL_LATER) rc = 0; /* no journal: nothing is known of it */
        goto out;
    }
    if ((o.kind != AVA1_JOB_UPLOAD && o.kind != AVA1_JOB_COPY) || !o.root_len || o.root_len > AVA1_MAX_PATH || o.root[0] != '/')
        goto out;
    memcpy(root, o.root, o.root_len);
    root[o.root_len] = 0;
    snprintf(part, AVA1_MAX_PATH + 16, "%s.ava-part", root);
    if (o.flags & AVA1_JF_SINGLE_FILE) {
        if (lstat(part, &st) != 0 ? errno != ENOENT && errno != ENOTDIR : S_ISREG(st.st_mode) && !gone(part)) rc = -1;
    } else if (!(o.staged & 1)) {
        rc = drop_merge_parts(dir, root, stop);
    } else {
        /* An upload that starts clears what a copy cut off before it left there, so to an upload copies do not count. */
        rc = ava1_part_shared(jobs_dir, name, part, o.kind == AVA1_JOB_COPY);
        if (rc == 1 && wanted) rc = 0;
        if (rc == 0) {
            rc = ava1_rm_tree_until(part, stop);
            if (rc == 0) fprintf(stderr, "[ava1] removed the unfinished folder %s\n", part);
            else rc = rc == -ENOENT ? 0 : -1;
        }
        if (rc == 1) rc = 0; /* the other one goes on with it, or removes it */
        else if (rc == 0 && (o.staged & AVA1_STAGED_HELD) && rmdir(root) != 0 && errno != ENOENT && errno != ENOTEMPTY &&
                 errno != EEXIST && errno != ENOTDIR)
            rc = -1; /* our empty lock folder (one with something in it stays) */
    }
out:
    free(buf);
    free(dir);
    free(part);
    free(root);
    return rc;
}

/* Collects job directories idle for more than max_age_s by `now_unix`, a WALL clock (file mtimes are wall
 * time). The wall clock is the user's to set, so:
 *   - before 2024 it is a reset clock: nothing is collected;
 *   - a job stamped in the future (clock moved back) is skipped, and only it;
 *   - a directory with a pack log (the only copy of files not yet durable in place) is never collected on
 *     that clock alone: a clock moved forward would age every log at once. It is given up on only when
 *     AVA1_GC_STRIKES strikes, each from a different boot and 24 h after the last (re-sends within a boot add
 *     none), and it says so. */
int ava1_jobs_gc(const char *jobs_dir, int64_t now_unix, int64_t max_age_s) {
    DIR *d = opendir(jobs_dir);
    struct dirent *e;
    int n = 0;
    if (!d) return errno == ENOENT ? 0 : -errno;
    if (now_unix < AVA1_GC_MIN_CLOCK) {
        fprintf(stderr, "[ava1] gc: the clock reads before 2024; collecting nothing\n");
        closedir(d);
        return 0;
    }
    while ((e = readdir(d)) != NULL) {
        char p[700], jp[720];
        struct stat st, js;
        int64_t last;
        if (e->d_name[0] == '.') continue;
        snprintf(p, sizeof p, "%s/%s", jobs_dir, e->d_name);
        if (stat(p, &st) != 0 || !S_ISDIR(st.st_mode)) continue;
        last = (int64_t)st.st_mtime;
        snprintf(jp, sizeof jp, "%s/journal", p);
        if (stat(jp, &js) == 0 && (int64_t)js.st_mtime > last) last = (int64_t)js.st_mtime;
        if (last > now_unix + 60) { /* the clock was moved back past this one: skip it, only it */
            fprintf(stderr, "[ava1] gc: %s is stamped in the future; leaving it\n", e->d_name);
            continue;
        }
        if (now_unix - last > max_age_s) {
            /* A job whose files somebody may still come for is kept longer: its drive is not connected, or its whole folder is in
             * .ava-part because its place was taken, which its user was told (job.parked still lists it). */
            const int late = now_unix - last > AVA1_GC_LATE * max_age_s;
            uint8_t id[16], *buf;
            char root[AVA1_MAX_PATH + 1] = "";
            ava1_jnl_open_t o;
            ava1_job_t *hold = NULL;
            int keeps = 0, unfinished = 0, peeked, is_job = ava1_job_dir_id(e->d_name, id);
            int packed = ava1_dir_has_pack(p);
            if (packed == AVA1_JNL_LATER) continue; /* the next pass asks again */
            if (packed && !ava1_job_dir_is_copy(p)) {
                /* a week past the normal age, and only after several starts agreed */
                if (now_unix - last <= max_age_s + AVA1_PACK_GC_GRACE_S) continue;
                if (gc_strike(p, &st, now_unix) < AVA1_GC_STRIKES) continue;
                fprintf(stderr, "[ava1] gc: giving up on %s: its log was never recovered\n", e->d_name);
            }
            if (!(buf = malloc(AVA1_MAX_PATH + 256))) continue;
            if ((peeked = ava1_jnl_peek_open(p, buf, AVA1_MAX_PATH + 256, &o)) == AVA1_JNL_LATER) {
                free(buf);
                continue; /* it may have files there: the next pass asks again */
            }
            if (peeked == 0 && o.root_len && o.root_len <= AVA1_MAX_PATH && (o.kind == AVA1_JOB_UPLOAD || o.kind == AVA1_JOB_COPY)) {
                memcpy(root, o.root, o.root_len);
                root[o.root_len] = 0;
                const int ended = ava1_jnl_ended_ok(p);
                if (ended < 0) {
                    free(buf);
                    continue; /* the next pass asks again */
                }
                unfinished = !ended;
                keeps = (o.staged & 1) && !(o.flags & AVA1_JF_SINGLE_FILE) && ava1_jnl_ended_with(p, AVA1_ERR_EXISTS) != 0;
                if (!late && (keeps || (unfinished && ava1_drive_away(p, root, o.flags) != 0))) {
                    free(buf);
                    continue;
                }
            }
            free(buf);
            /* Its id and its place are taken while it goes, or a JobOpen that comes now would begin among files that vanish.
             * Should it be this job's own after all this time, the clean-up stops: the journal goes last, and what is missing by
             * then is sent again. And the job is looked at once more: one may have been and gone just now. */
            if (is_job && !(hold = ava1_data_hold(id, root, unfinished))) continue;
            if (hold) hold->housekeeping = 1;
            if (stat(jp, &js) == 0 && now_unix - (int64_t)js.st_mtime <= max_age_s) keeps = -1;
            if (keeps >= 0) {
                /* An abandoned upload (or a job.copy cut off by a restart that nobody asked for again) leaves its
                 * half-written files: a new folder's whole <root>.ava-part, or part files in a folder that was there.
                 * Only this job could go on with them. Without its journal nothing ever finishes or removes them, and
                 * they hold storage for good (the PS5 counts it as "Other"). A finished job renamed them away, so this
                 * only finds leftovers. */
                if (!keeps && unfinished && ava1_drop_unfinished(jobs_dir, e->d_name, 0, hold ? &hold->stopping : NULL) != 0) keeps = -1; /* the next pass tries again */
                if (hold && hold->stopping) keeps = -1;
            }
            if (keeps >= 0 && ava1_rm_tree(p) == 0) n++;
            if (hold) {
                ava1_job_free_one(id);
                ava1_job_put(hold);
            }
        }
    }
    closedir(d);
    return n;
}
