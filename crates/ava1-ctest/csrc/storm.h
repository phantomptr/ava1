/* Force-included before every unit of the library when the tests are built with AVA1_CTEST_STORM=1: each call below
 * can then fail, do only a part, or take a while, at random (storm.c). Nothing happens until a rate is set. */
#ifndef AVA1_STORM_H
#define AVA1_STORM_H
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

enum {
    ST_OPEN, ST_CLOSE, ST_READ, ST_PWRITE, ST_FSYNC, ST_TRUNC, ST_ALLOC, ST_RENAME, ST_UNLINK, ST_MKDIR,
    ST_OPENDIR, ST_READDIR, ST_STAT, ST_MEM, ST_THREAD, ST_ACCEPT, ST_SEND, ST_RECV, ST_POLL, ST_SLOW, ST_N
};
/* How often (of a million calls) `op` fails; ST_SLOW: how often any of them, or a mutex being given back, waits up
 * to `storm_slow_us`. */
void storm_rate(int op, uint32_t ppm, uint32_t arg);
void storm_seed(uint64_t seed);
uint64_t storm_hits(int op);
/* The next `times` allocations of exactly `n` bytes fail (0: none); how many of them are still to come. */
void storm_no_memory(size_t n, uint32_t times);
uint32_t storm_no_memory_left(void);

/* Records every change the library makes below the folder `prefix` into the file `log`, in the order it happened, for
 * tests/power_cut.rs (NULL: ends it). `storm_note` puts a mark of the test's into the record. */
int storm_record(const char *prefix, const char *log);
void storm_note(uint32_t what);

int storm_open(const char *p, int fl, ...);
int storm_close(int fd);
int storm_dup(int fd);
ssize_t storm_read(int fd, void *b, size_t n);
ssize_t storm_pread(int fd, void *b, size_t n, off_t o);
ssize_t storm_write(int fd, const void *b, size_t n);
ssize_t storm_pwrite(int fd, const void *b, size_t n, off_t o);
int storm_fsync(int fd);
int storm_ftruncate(int fd, off_t n);
int storm_futimens(int fd, const struct timespec ts[2]);
int storm_posix_fallocate(int fd, off_t o, off_t n);
int storm_rename(const char *a, const char *b);
int storm_unlink(const char *p);
int storm_rmdir(const char *p);
int storm_mkdir(const char *p, mode_t m);
DIR *storm_opendir(const char *p);
struct dirent *storm_readdir(DIR *d);
int storm_stat(const char *p, struct stat *s);
int storm_lstat(const char *p, struct stat *s);
int storm_fstat(int fd, struct stat *s);
void *storm_malloc(size_t n);
void *storm_calloc(size_t n, size_t s);
void *storm_realloc(void *p, size_t n);
char *storm_strdup(const char *s);
int storm_posix_memalign(void **p, size_t a, size_t n);
int storm_pthread_create(pthread_t *t, const pthread_attr_t *a, void *(*f)(void *), void *arg);
int storm_accept(int fd, struct sockaddr *a, socklen_t *l);
ssize_t storm_send(int fd, const void *b, size_t n, int fl);
ssize_t storm_recv(int fd, void *b, size_t n, int fl);
int storm_poll(struct pollfd *p, nfds_t n, int ms);
int storm_mutex_unlock(pthread_mutex_t *m);

#ifndef STORM_C
#define open(...) storm_open(__VA_ARGS__)
#define close(fd) storm_close(fd)
#define dup(fd) storm_dup(fd)
#define read(fd, b, n) storm_read(fd, b, n)
#define pread(fd, b, n, o) storm_pread(fd, b, n, o)
#define write(fd, b, n) storm_write(fd, b, n)
#define pwrite(fd, b, n, o) storm_pwrite(fd, b, n, o)
#define fsync(fd) storm_fsync(fd)
#define ftruncate(fd, n) storm_ftruncate(fd, n)
#define futimens(fd, ts) storm_futimens(fd, ts)
#define posix_fallocate(fd, o, n) storm_posix_fallocate(fd, o, n)
#define rename(a, b) storm_rename(a, b)
#define unlink(p) storm_unlink(p)
#define rmdir(p) storm_rmdir(p)
#define mkdir(p, m) storm_mkdir(p, m)
#define opendir(p) storm_opendir(p)
#define readdir(d) storm_readdir(d)
#define stat(p, s) storm_stat(p, s)
#define lstat(p, s) storm_lstat(p, s)
#define fstat(fd, s) storm_fstat(fd, s)
#define malloc(n) storm_malloc(n)
#define calloc(n, s) storm_calloc(n, s)
#define realloc(p, n) storm_realloc(p, n)
#undef strdup
#define strdup(s) storm_strdup(s)
#define posix_memalign(p, a, n) storm_posix_memalign(p, a, n)
#define pthread_create(t, a, f, x) storm_pthread_create(t, a, f, x)
#define accept(fd, a, l) storm_accept(fd, a, l)
#define send(fd, b, n, fl) storm_send(fd, b, n, fl)
#define recv(fd, b, n, fl) storm_recv(fd, b, n, fl)
#define poll(p, n, ms) storm_poll(p, n, ms)
#define pthread_mutex_unlock(m) storm_mutex_unlock(m)
#endif
#endif
