/* Drives this computer does not have, for tests/drives.rs: a folder behaves as if a drive of another kind were mounted there. Part
 * of the build with AVA1_CTEST_STORM=1 only: storm.h has every file call of the library go through storm.c, and the last step
 * there, the call itself, is one of drive_open() and the others below. Without a drive set up they are the plain calls.
 *
 * The library alone sees such a drive. The test, which looks with its own calls, sees the folder as it is: on a drive that
 * ignores case, for example, all names are in lower case. Paths are compared as text: give them as the library gets them. */
#ifndef AVA1_DRIVES_H
#define AVA1_DRIVES_H
#include <dirent.h>
#include <stdint.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <time.h>

enum { /* what is special about a drive, any of them together */
    DRIVE_IGNORES_CASE = 1,   /* Save.dat and save.dat are one file, as on exFAT and FAT */
    DRIVE_NO_FILE_NUMBERS = 2, /* st_ino is 0 and st_ctime says no more than st_mtime, as on a console's exFAT */
    DRIVE_NO_NUMBER = 4,      /* st_dev is 0, as on a Switch */
    DRIVE_OWN_NUMBER = 8,     /* an st_dev of its own, and its top folder has the file number 2, as on every UFS or ext4 drive */
    DRIVE_SECOND_MOUNT = 16,  /* the folder leads to one that is elsewhere too (make it a link): the same files and file numbers,
                                 another st_dev, as FreeBSD's nullfs answers */
    DRIVE_EVEN_SECONDS = 32   /* times are kept in steps of two seconds, rounded down, as on FAT */
};
/* From now on `folder` is the mount point of such a drive. At most 8 (else -1). */
int drives_mount(const char *folder, uint32_t kind);

/* The drive at `folder` has room for `bytes` more, then ENOSPC; the last write is a short one. It counts what is written with
 * write(), what makes a file longer with pwrite(), and the space taken for a large file beforehand. What is deleted gives nothing
 * back. Less than 0: room for everything again. One drive at a time. */
void drives_room(const char *folder, int64_t bytes);

enum { /* calls that can take long: a disk that seeks, spins up, or hangs for a while */
    DRIVE_STAT,   /* stat(); not lstat() */
    DRIVE_OPEN,   /* a file is opened to be read */
    DRIVE_SYNC,
    DRIVE_UNLINK,
    DRIVE_ALLOC,  /* the space of a large file is taken */
    DRIVE_CALLS
};
/* `call` takes `ms` at `path` and, with `below`, at everything below it. 0 ms: as fast as it is. One place for each call. */
void drives_slow(int call, const char *path, int below, uint32_t ms);

/* How often the library has asked a drive whether two folders are one, by making a probe folder there; begins anew at each call. */
uint32_t drives_probed(void);
/* `path` (NULL: nothing) is watched; how often it was synced since is the answer of drives_synced(). */
void drives_watch(const char *path);
uint32_t drives_synced(void);

/* Every folder is an ordinary one again. */
void drives_off(void);

/* The calls, for storm.c. */
int drive_open(const char *p, int fl, mode_t m);
int drive_stat(const char *p, struct stat *s);
int drive_lstat(const char *p, struct stat *s);
int drive_fstat(int fd, struct stat *s);
int drive_mkdir(const char *p, mode_t m);
int drive_rename(const char *a, const char *b);
int drive_unlink(const char *p);
int drive_rmdir(const char *p);
DIR *drive_opendir(const char *p);
ssize_t drive_write(int fd, const void *b, size_t n);
ssize_t drive_pwrite(int fd, const void *b, size_t n, off_t o);
int drive_fsync(int fd);
int drive_futimens(int fd, const struct timespec ts[2]);
int drive_fallocate(int fd, off_t o, off_t n);
#endif
