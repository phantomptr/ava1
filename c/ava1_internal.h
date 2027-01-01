/* Helpers shared by the receiver's C files (ava1_apply.c, ava1_recv.c): one copy each.
 * Not part of any interface another task builds against. */
#ifndef AVA1_INTERNAL_H
#define AVA1_INTERNAL_H

#include <stddef.h>
#include <stdint.h>
#include <sys/stat.h>
#include <sys/types.h>

#include "ava1_b3.h"
#include "ava1_job.h"

/* Every file and folder an upload writes on the console is 0777, whatever mode the computer
 * sent (Windows has none and sends 0644). The PS5's app loader refuses game files without
 * world-execute ("can't start the game or app"), which is why the 5.x helper forced 0777 too.
 * main() sets umask(0), so these land as written. */
#define AVA1_CONSOLE_FILE_MODE ((mode_t)0777)
#define AVA1_CONSOLE_DIR_MODE ((mode_t)0777)

#define AVA1_PATH_CAP (2 * AVA1_MAX_PATH + 64) /* base (root + .ava-part) / entry path + .ava-part */

static inline uint64_t ava1_groups_of(uint64_t size) { return (size + AVA1_GROUP_LEN - 1) / AVA1_GROUP_LEN; }

/* Everything below the job's folder is its own work (a folder that is new, SPEC.md §15.5). */
static inline int ava1_own_tree(const ava1_job_t *j) { return j->staged && !(j->flags & AVA1_JF_SINGLE_FILE); }

/* The file has the list's time, as far as its drive can tell: some keep it in steps of two seconds (FAT32, exFAT). */
int ava1_has_time(ava1_job_t *j, const struct stat *st, uint64_t mtime);
/* Which times the drive of the folder `dir` keeps, asked with a file made for it: 1 every second (also when it cannot be asked), 2 every
 * other second, 0 none that it is given. */
int ava1_times_kept(const char *dir, const uint8_t job_id[16]);

/* A directory's entries are durable only once it is synced (SPEC.md §12.6). 0 or an errno;
 * a filesystem that cannot sync a directory (EINVAL, ENOTSUP) is not an error. */
int ava1_sync_dir(const char *dir);
void ava1_parent_of(const char *p, char *out, size_t cap);
/* The name a small file is written under, in its own folder, until it is whole. The length, as snprintf. */
int ava1_small_name(char *out, size_t cap, const uint8_t job_id[16], uint32_t file_id);
/* mkdir -p of every directory above `path` (not `path` itself). 0 or -errno. */
int ava1_mkparents(const char *path);
/* mkdir -p of `path` itself too; with `sync`, the parent of every directory it creates is
 * synced so the new entry is durable. 0 or -errno. */
int ava1_mkdirs(const char *path, int sync);
/* The large-file state of `id`, allocated (descriptors -1) when missing. Caller holds j->mu
 * or owns the job alone. NULL when out of memory. */
ava1_lfile_t *ava1_lfile_get(ava1_job_t *j, uint32_t id);
/* Rebuilds the large-file index from j->lf (after the array is replaced or reindexed).
 * Caller holds j->mu or owns the job alone. */
void ava1_lflist_rebuild(ava1_job_t *j);
/* Forgets the index (the job's state is dropped or freed). */
void ava1_lflist_reset(ava1_job_t *j, int release);
/* Closes a large file's descriptors and gives their slots in the large-file budget back (a file with
 * none open: nothing). Caller holds j->mu or owns the job alone. `lf` is j->lf[id]. */
void ava1_lf_close_fds(ava1_job_t *j, uint32_t id, ava1_lfile_t *lf);
/* A directory that gained an entry; `id` names a file in it (for the test hook). */
typedef struct {
    char *dir; /* malloc'd; ava1_sync_dirset frees it */
    uint32_t id;
} ava1_dirent_t;
/* Syncs each distinct directory once (sorting `d`), calling the test hook at `hook_point`
 * (0: none) after each, and frees every string. 0, an errno, or -1 when the job is stopping. */
int ava1_sync_dirset(ava1_job_t *j, ava1_dirent_t *d, uint32_t n, int hook_point);
/* Tests (data cfg crash_at): stop the job dead, as a power cut would. */
void ava1_apply_crash(ava1_job_t *j);

#endif
