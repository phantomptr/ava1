/* The drives of drives.h. */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "drives.h"

#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define PATH_CAP 4096
#define DRIVES 8

typedef struct {
    char at[PATH_CAP];
    int below;
    uint32_t ms;
} slow_t;

static pthread_mutex_t g_mu = PTHREAD_MUTEX_INITIALIZER; /* guards all of it; never held while a call runs */
static struct { char at[PATH_CAP]; uint32_t kind; } g_drive[DRIVES];
static unsigned g_drives;
static char g_full[PATH_CAP], g_watched[PATH_CAP];
static int64_t g_room;
static slow_t g_slow[DRIVE_CALLS];
static uint32_t g_probed, g_synced;
static int g_on; /* anything set up at all */

static void lock(void) { pthread_mutex_lock(&g_mu); }
static void unlock(void) { pthread_mutex_unlock(&g_mu); }
static int on(void) { return __atomic_load_n(&g_on, __ATOMIC_ACQUIRE); }
static void turn_on(void) { __atomic_store_n(&g_on, 1, __ATOMIC_RELEASE); }
static void keep(char *to, const char *p) { snprintf(to, PATH_CAP, "%s", p ? p : ""); }

/* `p` is the folder `at` or something below it. */
static int inside(const char *p, const char *at) {
    size_t n = strlen(at);
    return n && strncmp(p, at, n) == 0 && (p[n] == 0 || p[n] == '/');
}

int drives_mount(const char *folder, uint32_t kind) {
    int rc = -1;
    lock();
    if (g_drives < DRIVES) {
        keep(g_drive[g_drives].at, folder);
        g_drive[g_drives++].kind = kind;
        rc = 0;
    }
    unlock();
    turn_on();
    return rc;
}
void drives_room(const char *folder, int64_t bytes) {
    lock();
    keep(g_full, bytes < 0 ? NULL : folder);
    g_room = bytes;
    unlock();
    turn_on();
}
void drives_slow(int call, const char *path, int below, uint32_t ms) {
    lock();
    keep(g_slow[call].at, path);
    g_slow[call].below = below;
    g_slow[call].ms = ms;
    unlock();
    turn_on();
}
uint32_t drives_probed(void) { return __atomic_exchange_n(&g_probed, 0, __ATOMIC_SEQ_CST); }
void drives_watch(const char *path) {
    lock();
    keep(g_watched, path);
    g_synced = 0;
    unlock();
    turn_on();
}
uint32_t drives_synced(void) {
    uint32_t n;
    lock();
    n = g_synced;
    unlock();
    return n;
}
void drives_off(void) {
    lock();
    g_drives = 0;
    g_full[0] = g_watched[0] = 0;
    memset(g_slow, 0, sizeof g_slow);
    __atomic_store_n(&g_on, 0, __ATOMIC_RELEASE);
    unlock();
}

static void wait_ms(uint32_t ms) {
    struct timespec t = { ms / 1000u, (long)(ms % 1000u) * 1000000L };
    if (ms) nanosleep(&t, NULL);
}
static void slow(int call, const char *p) {
    const slow_t *s = &g_slow[call];
    uint32_t ms;
    lock();
    ms = s->ms && (s->below ? inside(p, s->at) : strcmp(p, s->at) == 0) ? s->ms : 0;
    unlock();
    wait_ms(ms);
}

/* The name under which the drive keeps `p`. */
static const char *kept_as(const char *p, char b[PATH_CAP]) {
    unsigned i;
    size_t k;
    if (!on() || strlen(p) >= PATH_CAP) return p;
    strcpy(b, p);
    lock();
    for (i = 0; i < g_drives; i++) {
        if (!(g_drive[i].kind & DRIVE_IGNORES_CASE) || !inside(p, g_drive[i].at)) continue;
        for (k = strlen(g_drive[i].at); b[k]; k++)
            if (b[k] >= 'A' && b[k] <= 'Z') b[k] = (char)(b[k] + 32);
    }
    unlock();
    return b;
}

/* The path of an open file; 0 when the system does not say (only Linux is asked). */
static int path_of(int fd, char b[PATH_CAP]) {
    char l[64];
    ssize_t n;
    int e = errno;
    snprintf(l, sizeof l, "/proc/self/fd/%d", fd);
    n = readlink(l, b, PATH_CAP - 1);
    errno = e;
    if (n <= 0 || b[0] != '/') return 0;
    b[n] = 0;
    return 1;
}

/* What the drives say of `p`, whose `s` is this computer's. */
static void looks(const char *p, struct stat *s) {
    unsigned i;
    lock();
    for (i = 0; i < g_drives; i++) {
        const uint32_t kind = g_drive[i].kind;
        if (!inside(p, g_drive[i].at)) continue;
        if (kind & (DRIVE_OWN_NUMBER | DRIVE_SECOND_MOUNT)) s->st_dev += 4096u * (i + 1);
        if ((kind & DRIVE_OWN_NUMBER) && !p[strlen(g_drive[i].at)]) s->st_ino = 2;
        if (kind & DRIVE_NO_NUMBER) s->st_dev = 0;
        if (kind & DRIVE_NO_FILE_NUMBERS) {
            s->st_ino = 0;
#ifdef __APPLE__
            s->st_ctimespec = s->st_mtimespec;
#else
            s->st_ctim = s->st_mtim;
#endif
        }
    }
    unlock();
}

int drive_open(const char *p, int fl, mode_t m) {
    char b[PATH_CAP];
    if (on() && (fl & O_ACCMODE) == O_RDONLY && !(fl & O_DIRECTORY)) slow(DRIVE_OPEN, p);
    return open(kept_as(p, b), fl, m);
}
int drive_stat(const char *p, struct stat *s) {
    char b[PATH_CAP];
    int rc;
    if (on()) slow(DRIVE_STAT, p);
    rc = stat(kept_as(p, b), s);
    if (rc == 0 && on()) looks(p, s);
    return rc;
}
int drive_lstat(const char *p, struct stat *s) {
    char b[PATH_CAP];
    int rc = lstat(kept_as(p, b), s);
    if (rc == 0 && on()) looks(p, s);
    return rc;
}
int drive_fstat(int fd, struct stat *s) {
    char b[PATH_CAP];
    int rc = fstat(fd, s);
    if (rc == 0 && on() && path_of(fd, b)) looks(b, s);
    return rc;
}
int drive_mkdir(const char *p, mode_t m) {
    char b[PATH_CAP];
    if (strstr(p, "/.ava1-same-")) __atomic_add_fetch(&g_probed, 1, __ATOMIC_SEQ_CST);
    return mkdir(kept_as(p, b), m);
}
int drive_rename(const char *from, const char *to) {
    char a[PATH_CAP], b[PATH_CAP];
    return rename(kept_as(from, a), kept_as(to, b));
}
int drive_unlink(const char *p) {
    char b[PATH_CAP];
    if (on()) slow(DRIVE_UNLINK, p);
    return unlink(kept_as(p, b));
}
int drive_rmdir(const char *p) {
    char b[PATH_CAP];
    return rmdir(kept_as(p, b));
}
DIR *drive_opendir(const char *p) {
    char b[PATH_CAP];
    return opendir(kept_as(p, b));
}

/* Takes up to `n` bytes of the room there is for the file: how many it gets. */
static uint64_t take_room(int fd, uint64_t n) {
    char p[PATH_CAP];
    if (!on() || !path_of(fd, p)) return n;
    lock();
    if (inside(p, g_full)) {
        if (n > (uint64_t)g_room) n = (uint64_t)g_room;
        g_room -= (int64_t)n;
    }
    unlock();
    return n;
}
ssize_t drive_write(int fd, const void *b, size_t n) {
    size_t k = n ? (size_t)take_room(fd, n) : 0;
    if (n && !k) {
        errno = ENOSPC;
        return -1;
    }
    return write(fd, b, k);
}
ssize_t drive_pwrite(int fd, const void *b, size_t n, off_t o) {
    struct stat s;
    size_t more = n;
    if (on() && fstat(fd, &s) == 0) {
        if (o + (off_t)n <= s.st_size) more = 0;
        else if (o < s.st_size) more = (size_t)(o + (off_t)n - s.st_size);
        if (more) n -= more - (size_t)take_room(fd, more);
        if (more && !n) {
            errno = ENOSPC;
            return -1;
        }
    }
    return pwrite(fd, b, n, o);
}
int drive_fallocate(int fd, off_t o, off_t n) {
    char p[PATH_CAP];
    if (on() && path_of(fd, p)) slow(DRIVE_ALLOC, p);
    if (take_room(fd, (uint64_t)n) < (uint64_t)n) return ENOSPC;
    return posix_fallocate(fd, o, n);
}
int drive_fsync(int fd) {
    char p[PATH_CAP];
    int rc, known = on() && path_of(fd, p);
    if (known) slow(DRIVE_SYNC, p);
    rc = fsync(fd);
    if (rc == 0 && known) {
        lock();
        g_synced += strcmp(p, g_watched) == 0;
        unlock();
    }
    return rc;
}
int drive_futimens(int fd, const struct timespec ts[2]) {
    struct timespec k[2] = { ts[0], ts[1] };
    char p[PATH_CAP];
    unsigned i;
    if (on() && path_of(fd, p)) {
        lock();
        for (i = 0; i < g_drives; i++)
            if ((g_drive[i].kind & DRIVE_EVEN_SECONDS) && inside(p, g_drive[i].at)) {
                k[1].tv_sec &= ~(time_t)1;
                k[1].tv_nsec = 0;
            }
        unlock();
    }
    return futimens(fd, k);
}
