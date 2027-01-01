/* The manifest store: Rust's Manifest, in C, with the same hash (SPEC.md §11). */
#ifndef AVA1_MANIFEST_H
#define AVA1_MANIFEST_H

#include <stddef.h>
#include <stdint.h>

#include "ava1_gen.h" /* ava1_manifest_entry_t, ava1_manifest_page_t */

#define AVA1_MAX_PATH 1024
#define AVA1_E_BADPATH (-20)
#define AVA1_PAGE_BYTES (60u * 1024u)
#define AVA1_MAX_ENTRIES 4000000u /* refuse `add` past this: bounds a hostile manifest's memory */

typedef struct {
    uint64_t size, mtime;
    uint32_t mode, path_off;
    uint32_t root_idx; /* 0 = no root, else 1 + index into the store's roots[] */
    uint16_t path_len;
    uint8_t kind;
} ava1_ment_t; /* 32 bytes: the 32-byte roots live in a side array, allocated only when set */

typedef struct {
    ava1_ment_t *e;
    uint32_t n, cap, files;
    uint64_t bytes;
    uint8_t (*roots)[32]; /* only entries that carry a root (verify policy) */
    uint32_t nroots, roots_cap;
    char *arena; /* NUL-terminated paths */
    size_t arena_len, arena_cap;
    int no_hold; /* an entry has a name that ava1_mstore_held writes under */
    char *failed_at; /* a listing that failed: where (absolute; NULL: not known), and the errno (0: the name) */
    int failed_errno;
} ava1_mstore_t;

int ava1_path_ok(const uint8_t *p, size_t n);
/* "cannot read <where the listing of `root` failed>: <why>" */
void ava1_mstore_why(const ava1_mstore_t *m, const char *root, char *out, size_t cap);
/* A game's metadata (sce_sys/param.json, a PS4 game's sce_sys/param.sfo, at any depth) is what makes a folder a
 * game to ShadowMount+ and the other scanners, which register it as soon as sce_sys has sat still
 * for a few seconds. Arriving first (it is small) it let them register a folder whose eboot.bin
 * was still on its way: the mount failed, and ShadowMount+ gives up on a title after two failures,
 * so the finished game never showed up. Such a file (1) is written as <name>.ava-hold and renamed
 * into place once everything else in the job is. Not in a list that has a file of that name itself: the two would be
 * written over each other. */
int ava1_mstore_held(const ava1_mstore_t *m, const char *rel);
/* Room for n entries up front, when the count is known. 0, AVA1_E_PROTO past the cap, AVA1_E_IO. */
int ava1_mstore_reserve(ava1_mstore_t *m, uint32_t n);
int ava1_mstore_add(ava1_mstore_t *m, const ava1_manifest_entry_t *e);
int ava1_mstore_add_page(ava1_mstore_t *m, const ava1_manifest_page_t *p);
/* A copy of a walked store (one without roots). 0, or -1 when there is no memory. */
int ava1_mstore_copy(ava1_mstore_t *to, const ava1_mstore_t *from);
void ava1_mstore_hash(const ava1_mstore_t *m, uint8_t out[32]);
/* NULL when id >= n. */
const char *ava1_mstore_path(const ava1_mstore_t *m, uint32_t id);
/* The entry's root (verify policy), or NULL when it carries none or id >= n. */
const uint8_t *ava1_mstore_root(const ava1_mstore_t *m, uint32_t id);
int ava1_mstore_blob(const ava1_mstore_t *m, uint8_t **blob, size_t *len); /* malloc'd */
int ava1_mstore_from_blob(ava1_mstore_t *m, const uint8_t *blob, size_t len);
/* One ManifestPage; `*next` is the first entry not written. */
int ava1_mstore_page(const ava1_mstore_t *m, const uint8_t job[16], uint32_t *next, uint8_t *out,
                     size_t cap, size_t *len);
/* ava1_mstore_walk_ex flags: follow directory symlinks (the sender's mode, matching
 * Rust's walk); the default mode skips them, so a cycle cannot form. */
#define AVA1_WALK_FOLLOW 1u
int ava1_mstore_walk(ava1_mstore_t *m, const char *root); /* = ava1_mstore_walk_ex(m, root, 0) */
int ava1_mstore_walk_ex(ava1_mstore_t *m, const char *root, unsigned flags); /* depth first, sorted */
/* The walk with a deny hook: a SYMLINK entry for which `deny(abs)` is 1 (it leads into the trust
 * store or to an ancestor of it) is skipped, never followed or listed. NULL = ava1_mstore_walk_ex. */
int ava1_mstore_walk_deny(ava1_mstore_t *m, const char *root, unsigned flags, int (*deny)(const char *abs));
/* The same walk, given up (AVA1_E_IO) once `stop(ctx)` is 1: asked at the first entry and every 64th
 * after it, with no lock held. NULL = ava1_mstore_walk_deny. */
int ava1_mstore_walk_until(ava1_mstore_t *m, const char *root, unsigned flags, int (*deny)(const char *abs),
                           int (*stop)(void *ctx), void *ctx);
/* Opens a file for reading without following a final symlink. A symlink (a file link inside a followed
 * walk) is resolved once, refused when `deny(canonical)` is 1, and then opened by its canonical path, again
 * with O_NOFOLLOW, so a link swapped in after the walk cannot lead into the store. Returns an fd or -errno. */
int ava1_open_read_safe(const char *path, int (*deny)(const char *abs));
int ava1_mstore_single(ava1_mstore_t *m, const char *file); /* JF_SINGLE_FILE */
void ava1_mstore_free(ava1_mstore_t *m);
/* In a merge (SPEC.md §11.6) a file `P` is written as `P.ava-part` beside it, so a manifest that
 * also names `P.ava-part` (in any letter case: a drive may fold it) would have the two share a name.
 * 1 with the file's id and the clashing entry's id, 0 when there is none, -1 out of memory. */
int ava1_mstore_part_clash(const ava1_mstore_t *m, uint32_t *file, uint32_t *entry);

/* The files of a manifest by name, whatever the case of its letters (a drive may fold it). `m` must outlive it. */
typedef struct {
    const ava1_mstore_t *m;
    uint32_t *slot, cap;
} ava1_names_t;
int ava1_names_init(ava1_names_t *s, const ava1_mstore_t *m); /* 0, -1 out of memory */
/* Two entries of the list that are one name on the drive: the same path twice, or two that differ in the case of letters
 * only and that `alike` says are one there (exFAT and FAT32 keep one file for both). 1 with their numbers, 0, or -1 out
 * of memory. `alike` is asked about such pairs only, so usually never. */
int ava1_mstore_twins(const ava1_mstore_t *m, int (*alike)(void *ctx, const char *a, const char *b), void *ctx, uint32_t *a,
                      uint32_t *b);
/* 1 when `m` has a file named `<dir>/<name>` (just `name` when `dir` is empty). */
/* What `path` has below `in` ("" when they are the same), by their names alone and whatever the case of their letters; NULL when
 * it does not lie in it. An empty `in` holds everything. */
const char *ava1_path_below(const char *path, const char *in);
int ava1_names_has(const ava1_names_t *s, const char *dir, const char *name);
void ava1_names_free(ava1_names_t *s);

#endif
