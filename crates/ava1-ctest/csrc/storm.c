/* The random failures of storm.h. */
#define STORM_C
#include "storm.h"
#include "drives.h" /* what the calls end in */

#include <stdarg.h>
#include <time.h>

static uint32_t g_rate[ST_N], g_slow_us;
static uint64_t g_hits[ST_N], g_seed = 0x9E3779B97F4A7C15ull, g_threads;
static __thread uint64_t t_rng;

void storm_rate(int op, uint32_t ppm, uint32_t arg) {
    if (op == ST_SLOW) __atomic_store_n(&g_slow_us, arg, __ATOMIC_RELAXED);
    __atomic_store_n(&g_rate[op], ppm, __ATOMIC_RELAXED);
}
void storm_seed(uint64_t seed) { __atomic_store_n(&g_seed, seed | 1, __ATOMIC_RELAXED); }
uint64_t storm_hits(int op) { return __atomic_exchange_n(&g_hits[op], 0, __ATOMIC_RELAXED); }

static uint64_t rnd(void) {
    if (!t_rng)
        t_rng = (__atomic_load_n(&g_seed, __ATOMIC_RELAXED) + __atomic_add_fetch(&g_threads, 1, __ATOMIC_RELAXED) * 0x9E3779B97F4A7C15ull) | 1;
    t_rng ^= t_rng << 13;
    t_rng ^= t_rng >> 7;
    t_rng ^= t_rng << 17;
    return t_rng;
}

static void slow(void) {
    uint32_t r = __atomic_load_n(&g_rate[ST_SLOW], __ATOMIC_RELAXED), us;
    int e = errno;
    if (r && rnd() % 1000000u < r && (us = __atomic_load_n(&g_slow_us, __ATOMIC_RELAXED)) != 0) {
        struct timespec ts = { 0, (long)(rnd() % us) * 1000L };
        nanosleep(&ts, NULL);
    }
    errno = e;
}

static int hit(int op) {
    uint32_t r = __atomic_load_n(&g_rate[op], __ATOMIC_RELAXED);
    slow();
    if (!r || rnd() % 1000000u >= r) return 0;
    __atomic_add_fetch(&g_hits[op], 1, __ATOMIC_RELAXED);
    return 1;
}
#define PICK(...) (((const int[]){ __VA_ARGS__ })[rnd() % (sizeof((const int[]){ __VA_ARGS__ }) / sizeof(int))])
#define FAIL(op, ret, ...) \
    if (hit(op)) { \
        errno = PICK(__VA_ARGS__); \
        return ret; \
    }

/* ---- the record of what happens on the drive ---------------------------------------- */

enum { R_OPEN = 1, R_WRITE, R_SIZE, R_SYNC, R_RENAME, R_REMOVE, R_MKDIR, R_NOTE, R_TIME };
#define R_FDS 65536
static pthread_mutex_t r_mu = PTHREAD_MUTEX_INITIALIZER;
static FILE *r_log;
static char r_prefix[1024];
static uint32_t r_handle[R_FDS], r_next;
static int r_on;

static int r_mine(const char *p) { return strncmp(p, r_prefix, strlen(r_prefix)) == 0; }

/* Caller holds r_mu. */
static void r_put(uint8_t op, uint32_t handle, uint64_t off, const void *a, size_t an, const void *b, size_t bn) {
    uint32_t n1 = (uint32_t)an, n2 = (uint32_t)bn;
    fwrite(&op, 1, 1, r_log);
    fwrite(&handle, 4, 1, r_log);
    fwrite(&off, 8, 1, r_log);
    fwrite(&n1, 4, 1, r_log);
    fwrite(&n2, 4, 1, r_log);
    if (an) fwrite(a, 1, an, r_log);
    if (bn) fwrite(b, 1, bn, r_log);
}

int storm_record(const char *prefix, const char *log) {
    int rc = 0;
    pthread_mutex_lock(&r_mu);
    if (r_log) fclose(r_log);
    r_log = NULL;
    if (prefix) {
        snprintf(r_prefix, sizeof r_prefix, "%s", prefix);
        if (!(r_log = fopen(log, "wb"))) rc = -1;
        memset(r_handle, 0, sizeof r_handle);
        r_next = 0;
    }
    __atomic_store_n(&r_on, r_log != NULL, __ATOMIC_SEQ_CST);
    pthread_mutex_unlock(&r_mu);
    return rc;
}

void storm_note(uint32_t what) {
    pthread_mutex_lock(&r_mu);
    if (r_log) r_put(R_NOTE, what, 0, NULL, 0, NULL, 0);
    pthread_mutex_unlock(&r_mu);
}

/* A call and its record are one step, so the record's order is the drive's. 1 when the record is on (r_mu held). */
static int r_begin(void) {
    if (!__atomic_load_n(&r_on, __ATOMIC_RELAXED)) return 0;
    pthread_mutex_lock(&r_mu);
    if (r_log) return 1;
    pthread_mutex_unlock(&r_mu);
    return 0;
}
static void r_end(void) {
    int e = errno;
    pthread_mutex_unlock(&r_mu);
    errno = e;
}

static int d_open(const char *p, int fl, int m) {
    struct stat st;
    int fd, there;
    if (!r_begin()) return drive_open(p, fl, (mode_t)m);
    there = drive_lstat(p, &st) == 0;
    fd = drive_open(p, fl, (mode_t)m);
    if (fd >= 0 && fd < R_FDS) {
        r_handle[fd] = 0;
        if (r_mine(p)) {
            r_handle[fd] = ++r_next;
            r_put(R_OPEN, r_next, there ? (fl & O_TRUNC ? 1 : 0) : 2, p, strlen(p), NULL, 0);
        }
    }
    r_end();
    return fd;
}
static int d_close(int fd) {
    int rc;
    if (!r_begin()) return close(fd);
    if (fd >= 0 && fd < R_FDS) r_handle[fd] = 0;
    rc = close(fd);
    r_end();
    return rc;
}
static int d_dup(int fd) {
    int n;
    if (!r_begin()) return dup(fd);
    n = dup(fd);
    if (n >= 0 && n < R_FDS) r_handle[n] = fd >= 0 && fd < R_FDS ? r_handle[fd] : 0;
    r_end();
    return n;
}
static uint32_t r_of(int fd) { return fd >= 0 && fd < R_FDS ? r_handle[fd] : 0; }
static ssize_t d_write(int fd, const void *b, size_t n) {
    ssize_t k;
    if (!r_begin()) return drive_write(fd, b, n);
    k = drive_write(fd, b, n);
    if (k > 0 && r_of(fd)) r_put(R_WRITE, r_of(fd), (uint64_t)(lseek(fd, 0, SEEK_CUR) - k), NULL, 0, b, (size_t)k);
    r_end();
    return k;
}
static ssize_t d_pwrite(int fd, const void *b, size_t n, off_t o) {
    ssize_t k;
    if (!r_begin()) return drive_pwrite(fd, b, n, o);
    k = drive_pwrite(fd, b, n, o);
    if (k > 0 && r_of(fd)) r_put(R_WRITE, r_of(fd), (uint64_t)o, NULL, 0, b, (size_t)k);
    r_end();
    return k;
}
static int d_fsync(int fd) {
    int rc;
    if (!r_begin()) return drive_fsync(fd);
    rc = drive_fsync(fd);
    if (rc == 0 && r_of(fd)) r_put(R_SYNC, r_of(fd), 0, NULL, 0, NULL, 0);
    r_end();
    return rc;
}
int storm_futimens(int fd, const struct timespec ts[2]) {
    int rc;
    if (!r_begin()) return drive_futimens(fd, ts);
    rc = drive_futimens(fd, ts);
    if (rc == 0 && r_of(fd)) r_put(R_TIME, r_of(fd), (uint64_t)ts[1].tv_sec, NULL, 0, NULL, 0);
    r_end();
    return rc;
}
static int d_ftruncate(int fd, off_t n) {
    int rc;
    if (!r_begin()) return ftruncate(fd, n);
    rc = ftruncate(fd, n);
    if (rc == 0 && r_of(fd)) r_put(R_SIZE, r_of(fd), (uint64_t)n, NULL, 0, NULL, 0);
    r_end();
    return rc;
}
static int d_fallocate(int fd, off_t o, off_t n) {
    struct stat st;
    int rc;
    if (!r_begin()) return drive_fallocate(fd, o, n);
    rc = drive_fallocate(fd, o, n);
    if (rc == 0 && r_of(fd) && fstat(fd, &st) == 0) r_put(R_SIZE, r_of(fd), (uint64_t)st.st_size, NULL, 0, NULL, 0);
    r_end();
    return rc;
}
static int d_rename(const char *a, const char *b) {
    int rc;
    if (!r_begin()) return drive_rename(a, b);
    rc = drive_rename(a, b);
    if (rc == 0 && r_mine(a) && r_mine(b)) r_put(R_RENAME, 0, 0, a, strlen(a), b, strlen(b));
    r_end();
    return rc;
}
static int d_remove(int (*fn)(const char *), const char *p) {
    int rc;
    if (!r_begin()) return fn(p);
    rc = fn(p);
    if (rc == 0 && r_mine(p)) r_put(R_REMOVE, 0, 0, p, strlen(p), NULL, 0);
    r_end();
    return rc;
}
static int d_mkdir(const char *p, mode_t m) {
    int rc;
    if (!r_begin()) return drive_mkdir(p, m);
    rc = drive_mkdir(p, m);
    if (rc == 0 && r_mine(p)) r_put(R_MKDIR, 0, 0, p, strlen(p), NULL, 0);
    r_end();
    return rc;
}

/* ---- the calls ---------------------------------------------------------------------- */

int storm_open(const char *p, int fl, ...) {
    va_list ap;
    int m;
    va_start(ap, fl);
    m = fl & O_CREAT ? va_arg(ap, int) : 0;
    va_end(ap);
    if (fl & O_CREAT) { FAIL(ST_OPEN, -1, EMFILE, ENFILE, ENOMEM, EIO, ENOSPC, EBUSY) }
    else { FAIL(ST_OPEN, -1, EMFILE, ENFILE, ENOMEM, EIO, EBUSY) }
    return d_open(p, fl, m);
}
int storm_close(int fd) {
    int h = hit(ST_CLOSE), rc = d_close(fd); /* closed all the same, as POSIX systems do */
    if (h && rc == 0) {
        errno = EIO;
        return -1;
    }
    return rc;
}
int storm_dup(int fd) {
    FAIL(ST_OPEN, -1, EMFILE)
    return d_dup(fd);
}
static size_t part(size_t n) { return n > 1 ? 1 + rnd() % (n - 1) : n; }
ssize_t storm_read(int fd, void *b, size_t n) {
    if (hit(ST_READ)) {
        if (rnd() % 2) return read(fd, b, part(n));
        errno = PICK(EIO, EINTR);
        return -1;
    }
    return read(fd, b, n);
}
ssize_t storm_pread(int fd, void *b, size_t n, off_t o) {
    if (hit(ST_READ)) {
        if (rnd() % 2) return pread(fd, b, part(n), o);
        errno = PICK(EIO, EINTR, ENOMEM);
        return -1;
    }
    return pread(fd, b, n, o);
}
ssize_t storm_write(int fd, const void *b, size_t n) {
    if (hit(ST_PWRITE)) {
        if (rnd() % 2) return d_write(fd, b, part(n));
        errno = PICK(ENOSPC, EIO, EINTR);
        return -1;
    }
    return d_write(fd, b, n);
}
ssize_t storm_pwrite(int fd, const void *b, size_t n, off_t o) {
    if (hit(ST_PWRITE)) {
        if (rnd() % 2) return d_pwrite(fd, b, part(n), o);
        errno = PICK(ENOSPC, EIO, EINTR);
        return -1;
    }
    return d_pwrite(fd, b, n, o);
}
int storm_fsync(int fd) {
    FAIL(ST_FSYNC, -1, EIO, ENOSPC, EINTR)
    return d_fsync(fd);
}
int storm_ftruncate(int fd, off_t n) {
    FAIL(ST_TRUNC, -1, EIO, ENOSPC, EINTR)
    return d_ftruncate(fd, n);
}
int storm_posix_fallocate(int fd, off_t o, off_t n) {
    if (hit(ST_ALLOC)) return PICK(ENOSPC, EIO, EINTR, EOPNOTSUPP);
    return d_fallocate(fd, o, n);
}
int storm_rename(const char *a, const char *b) {
    FAIL(ST_RENAME, -1, EIO, ENOSPC, EACCES, EBUSY)
    return d_rename(a, b);
}
int storm_unlink(const char *p) {
    FAIL(ST_UNLINK, -1, EIO, EBUSY, EACCES)
    return d_remove(drive_unlink, p);
}
int storm_rmdir(const char *p) {
    FAIL(ST_UNLINK, -1, EIO, EBUSY, EACCES)
    return d_remove(drive_rmdir, p);
}
int storm_mkdir(const char *p, mode_t m) {
    FAIL(ST_MKDIR, -1, EIO, ENOSPC, EACCES)
    return d_mkdir(p, m);
}
DIR *storm_opendir(const char *p) {
    FAIL(ST_OPENDIR, NULL, EMFILE, ENFILE, ENOMEM, EIO)
    return drive_opendir(p);
}
struct dirent *storm_readdir(DIR *d) {
    FAIL(ST_READDIR, NULL, EIO)
    return readdir(d);
}
int storm_stat(const char *p, struct stat *s) {
    FAIL(ST_STAT, -1, EIO, ENOMEM)
    return drive_stat(p, s);
}
int storm_lstat(const char *p, struct stat *s) {
    FAIL(ST_STAT, -1, EIO, ENOMEM)
    return drive_lstat(p, s);
}
int storm_fstat(int fd, struct stat *s) {
    FAIL(ST_STAT, -1, EIO, ENOMEM)
    return drive_fstat(fd, s);
}
/* storm_no_memory: this size fails now. */
static size_t g_none_of;
static uint32_t g_none_times;
void storm_no_memory(size_t n, uint32_t times) {
    __atomic_store_n(&g_none_times, 0, __ATOMIC_SEQ_CST);
    __atomic_store_n(&g_none_of, n, __ATOMIC_SEQ_CST);
    __atomic_store_n(&g_none_times, times, __ATOMIC_SEQ_CST);
}
uint32_t storm_no_memory_left(void) { return __atomic_load_n(&g_none_times, __ATOMIC_SEQ_CST); }
static int none(size_t n) {
    uint32_t k = storm_no_memory_left();
    if (!k || n != __atomic_load_n(&g_none_of, __ATOMIC_SEQ_CST)) return 0;
    while (k && !__atomic_compare_exchange_n(&g_none_times, &k, k - 1, 0, __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST)) {}
    return k != 0;
}
#define NONE(n) \
    if (none(n)) { \
        errno = ENOMEM; \
        return NULL; \
    }

void *storm_malloc(size_t n) {
    NONE(n)
    FAIL(ST_MEM, NULL, ENOMEM)
    return malloc(n);
}
void *storm_calloc(size_t n, size_t s) {
    NONE(n * s)
    FAIL(ST_MEM, NULL, ENOMEM)
    return calloc(n, s);
}
void *storm_realloc(void *p, size_t n) {
    NONE(n)
    FAIL(ST_MEM, NULL, ENOMEM)
    return realloc(p, n);
}
char *storm_strdup(const char *s) {
    FAIL(ST_MEM, NULL, ENOMEM)
    return strdup(s);
}
int storm_posix_memalign(void **p, size_t a, size_t n) {
    if (none(n) || hit(ST_MEM)) return ENOMEM;
    return posix_memalign(p, a, n);
}
int storm_pthread_create(pthread_t *t, const pthread_attr_t *a, void *(*f)(void *), void *arg) {
    if (hit(ST_THREAD)) return EAGAIN;
    return pthread_create(t, a, f, arg);
}
int storm_accept(int fd, struct sockaddr *a, socklen_t *l) {
    FAIL(ST_ACCEPT, -1, EMFILE, ENFILE, ECONNABORTED, EINTR, ENOMEM)
    return accept(fd, a, l);
}
ssize_t storm_send(int fd, const void *b, size_t n, int fl) {
    if (hit(ST_SEND)) {
        if (rnd() % 4) return send(fd, b, part(n), fl);
        errno = PICK(ECONNRESET, EPIPE, EINTR, ENOBUFS);
        return -1;
    }
    return send(fd, b, n, fl);
}
ssize_t storm_recv(int fd, void *b, size_t n, int fl) {
    if (hit(ST_RECV)) {
        if (rnd() % 4) return recv(fd, b, part(n), fl);
        errno = PICK(ECONNRESET, EINTR);
        return -1;
    }
    return recv(fd, b, n, fl);
}
int storm_poll(struct pollfd *p, nfds_t n, int ms) {
    FAIL(ST_POLL, -1, EINTR)
    return poll(p, n, ms);
}
int storm_mutex_unlock(pthread_mutex_t *m) {
    int rc = pthread_mutex_unlock(m);
    slow();
    return rc;
}
