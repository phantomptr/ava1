#include "ava1_manifest.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "ava1_journal.h"
#include "ava1_wire.h"
#include "blake3.h"

#ifndef PATH_MAX
#define PATH_MAX 4096
#endif

int ava1_path_ok(const uint8_t *p, size_t n) {
    size_t i, start = 0;
    if (n == 0 || n > AVA1_MAX_PATH || p[0] == '/' || !ava1_utf8_valid(p, n)) return 0;
    for (i = 0; i <= n; i++) {
        if (i < n && p[i] == 0) return 0;
        if (i == n || p[i] == '/') {
            size_t len = i - start;
            if (len == 0) return 0;
            if (len == 1 && p[start] == '.') return 0;
            if (len == 2 && p[start] == '.' && p[start + 1] == '.') return 0;
            start = i + 1;
        }
    }
    return 1;
}

static int grow(void **p, size_t elem, uint32_t *cap, uint32_t need) {
    uint32_t c = *cap ? *cap : 64;
    void *q;
    while (c < need) c *= 2;
    if (c == *cap) return 0;
    q = realloc(*p, (size_t)c * elem);
    if (!q) return -1;
    *p = q;
    *cap = c;
    return 0;
}

int ava1_mstore_reserve(ava1_mstore_t *m, uint32_t n) {
    if (n > AVA1_MAX_ENTRIES) return AVA1_E_PROTO;
    if (n > m->cap) {
        ava1_ment_t *q = realloc(m->e, (size_t)n * sizeof *m->e);
        if (!q) return AVA1_E_IO;
        m->e = q;
        m->cap = n;
    }
    return 0;
}

#define HOLD_SUFFIX ".ava-hold"
#define HOLD_SUFFIX_LEN 9u

static int holds(const char *p, size_t n) {
    static const char *const names[] = { "sce_sys/param.json", "sce_sys/param.sfo" };
    size_t k, i;
    for (i = 0; i < sizeof names / sizeof names[0]; i++) {
        k = strlen(names[i]);
        if (n >= k && memcmp(p + n - k, names[i], k) == 0 && (n == k || p[n - k - 1] == '/')) return 1;
    }
    return 0;
}

int ava1_mstore_held(const ava1_mstore_t *m, const char *rel) { return rel && !m->no_hold && holds(rel, strlen(rel)); }

int ava1_mstore_add(ava1_mstore_t *m, const ava1_manifest_entry_t *w) {
    ava1_ment_t *e;
    if (w->file_id != m->n) return AVA1_E_PROTO;
    if (m->n >= AVA1_MAX_ENTRIES) return AVA1_E_PROTO;
    if (!ava1_path_ok(w->path, w->path_len)) return AVA1_E_BADPATH;
    if (w->kind != AVA1_ENTRY_FILE && w->kind != AVA1_ENTRY_DIR) return AVA1_E_PROTO;
    if (w->kind == AVA1_ENTRY_FILE && m->bytes + w->size < m->bytes) return AVA1_E_PROTO;
    if (grow((void **)&m->e, sizeof *m->e, &m->cap, m->n + 1) != 0) return AVA1_E_IO;
    if (w->has_root && grow((void **)&m->roots, 32, &m->roots_cap, m->nroots + 1) != 0) return AVA1_E_IO;
    while (m->arena_len + w->path_len + 1 > m->arena_cap) {
        size_t c = m->arena_cap ? m->arena_cap * 2 : 65536;
        char *a = realloc(m->arena, c);
        if (!a) return AVA1_E_IO;
        m->arena = a;
        m->arena_cap = c;
    }
    e = &m->e[m->n];
    memset(e, 0, sizeof *e);
    e->kind = w->kind;
    e->mode = w->mode;
    e->size = w->kind == AVA1_ENTRY_FILE ? w->size : 0;
    e->mtime = w->mtime;
    e->path_off = (uint32_t)m->arena_len;
    e->path_len = w->path_len;
    memcpy(m->arena + m->arena_len, w->path, w->path_len);
    m->arena[m->arena_len + w->path_len] = 0;
    m->arena_len += (size_t)w->path_len + 1;
    if (w->has_root) {
        memcpy(m->roots[m->nroots], w->root, 32);
        e->root_idx = ++m->nroots;
    }
    if (w->path_len > HOLD_SUFFIX_LEN && memcmp(w->path + w->path_len - HOLD_SUFFIX_LEN, HOLD_SUFFIX, HOLD_SUFFIX_LEN) == 0 &&
        holds((const char *)w->path, w->path_len - HOLD_SUFFIX_LEN))
        m->no_hold = 1;
    if (w->kind == AVA1_ENTRY_FILE) {
        m->files++;
        m->bytes += w->size;
    }
    m->n++;
    return 0;
}

int ava1_mstore_add_page(ava1_mstore_t *m, const ava1_manifest_page_t *p) {
    ava1_r_t it;
    ava1_manifest_entry_t w;
    int rc;
    ava1_r_init(&it, p->entries, p->entries_len);
    while ((rc = ava1_manifest_entry_next(&it, &w)) == 1) {
        rc = ava1_mstore_add(m, &w);
        if (rc != 0) return rc;
    }
    return rc;
}

const char *ava1_mstore_path(const ava1_mstore_t *m, uint32_t id) {
    return id < m->n ? m->arena + m->e[id].path_off : NULL;
}

const uint8_t *ava1_mstore_root(const ava1_mstore_t *m, uint32_t id) {
    return id < m->n && m->e[id].root_idx ? m->roots[m->e[id].root_idx - 1] : NULL;
}

static void to_wire(const ava1_mstore_t *m, uint32_t i, ava1_manifest_entry_t *w, int with_root) {
    const ava1_ment_t *e = &m->e[i];
    memset(w, 0, sizeof *w);
    w->file_id = i;
    w->kind = e->kind;
    w->mode = e->mode;
    w->size = e->size;
    w->mtime = e->mtime;
    w->path = (const uint8_t *)ava1_mstore_path(m, i);
    w->path_len = e->path_len;
    if (with_root && e->root_idx) {
        w->has_root = 1;
        memcpy(w->root, m->roots[e->root_idx - 1], 32);
    }
}

void ava1_mstore_hash(const ava1_mstore_t *m, uint8_t out[32]) {
    blake3_hasher h;
    uint8_t buf[AVA1_MAX_PATH + 64], len4[4];
    uint32_t i;
    blake3_hasher_init(&h);
    for (i = 0; i < m->n; i++) {
        ava1_manifest_entry_t w;
        ava1_w_t wr;
        to_wire(m, i, &w, 0);
        ava1_w_init(&wr, buf, sizeof buf);
        (void)ava1_manifest_entry_encode(&w, &wr);
        len4[0] = (uint8_t)wr.len;
        len4[1] = (uint8_t)(wr.len >> 8);
        len4[2] = (uint8_t)(wr.len >> 16);
        len4[3] = (uint8_t)(wr.len >> 24);
        blake3_hasher_update(&h, len4, 4);
        blake3_hasher_update(&h, buf, wr.len);
    }
    blake3_hasher_finalize(&h, out, 32);
}

int ava1_mstore_blob(const ava1_mstore_t *m, uint8_t **blob, size_t *len) {
    size_t cap = (size_t)m->n * 80 + m->arena_len + 64;
    uint32_t i;
    ava1_w_t w;
    *blob = malloc(cap);
    if (!*blob) return AVA1_E_IO;
    ava1_w_init(&w, *blob, cap);
    for (i = 0; i < m->n; i++) {
        ava1_manifest_entry_t e;
        to_wire(m, i, &e, 1);
        if (ava1_manifest_entry_append(&w, &e) != 0) break;
    }
    if (w.err) {
        free(*blob);
        *blob = NULL;
        return w.err;
    }
    *len = w.len;
    return 0;
}

int ava1_mstore_from_blob(ava1_mstore_t *m, const uint8_t *blob, size_t len) {
    ava1_r_t it;
    ava1_manifest_entry_t w;
    int rc;
    ava1_r_init(&it, blob, len);
    while ((rc = ava1_manifest_entry_next(&it, &w)) == 1) {
        rc = ava1_mstore_add(m, &w);
        if (rc != 0) return rc;
    }
    return rc;
}

int ava1_mstore_page(const ava1_mstore_t *m, const uint8_t job[16], uint32_t *next, uint8_t *out, size_t cap,
                     size_t *len) {
    ava1_manifest_page_t p;
    ava1_w_t blob, w;
    uint8_t *b = malloc(AVA1_PAGE_BYTES);
    uint32_t nx = *next;
    int rc;
    if (!b) return AVA1_E_IO;
    ava1_w_init(&blob, b, AVA1_PAGE_BYTES - 64);
    while (nx < m->n) {
        ava1_manifest_entry_t e;
        size_t before = blob.len;
        to_wire(m, nx, &e, 1);
        if (ava1_manifest_entry_append(&blob, &e) != 0) {
            if (before == 0) { /* one entry larger than a page cannot happen (paths <= 1 KiB) */
                free(b);
                return AVA1_E_SPACE;
            }
            blob.len = before;
            blob.err = 0;
            break;
        }
        nx++;
    }
    memset(&p, 0, sizeof p);
    memcpy(p.job_id, job, 16);
    p.entries = b;
    p.entries_len = (uint32_t)blob.len;
    ava1_w_init(&w, out, cap);
    rc = ava1_manifest_page_encode(&p, &w);
    *len = w.len;
    free(b);
    if (rc == 0) *next = nx; /* a page that did not fit `out` consumed nothing */
    return rc;
}

/* Path order: component-wise, i.e. '/' sorts before every other byte. */
static int path_cmp(const void *a, const void *b) {
    const unsigned char *x = *(const unsigned char *const *)a, *y = *(const unsigned char *const *)b;
    for (;; x++, y++) {
        unsigned cx = *x == '/' ? 1u : (*x ? *x + 1u : 0u), cy = *y == '/' ? 1u : (*y ? *y + 1u : 0u);
        if (cx != cy) return cx < cy ? -1 : 1;
        if (!*x) return 0;
    }
}

typedef struct {
    char **v;
    uint32_t n, cap;
} strv_t;

static int strv_push(strv_t *s, const char *p) {
    char *c = strdup(p);
    if (!c || grow((void **)&s->v, sizeof *s->v, &s->cap, s->n + 1) != 0) {
        free(c);
        return -1;
    }
    s->v[s->n++] = c;
    return 0;
}

static void strv_free(strv_t *s) {
    uint32_t i;
    for (i = 0; i < s->n; i++) free(s->v[i]);
    free(s->v);
    memset(s, 0, sizeof *s);
}

static void fill_entry(ava1_manifest_entry_t *w, uint32_t id, const char *rel, const struct stat *st) {
    memset(w, 0, sizeof *w);
    w->file_id = id;
    w->kind = S_ISDIR(st->st_mode) ? AVA1_ENTRY_DIR : AVA1_ENTRY_FILE;
    w->mode = (uint32_t)(st->st_mode & 07777);
    w->size = S_ISDIR(st->st_mode) ? 0 : (uint64_t)st->st_size;
    w->mtime = (uint64_t)st->st_mtime;
    w->path = (const uint8_t *)rel;
    w->path_len = (uint16_t)strlen(rel);
}

/* A discovered entry with the stat fields the manifest needs, so the walk stats each path
 * once. `path` stays the first member: path_cmp sorts the records directly. */
typedef struct {
    char *path;
    uint32_t mode;
    uint64_t size, mtime;
    int dir;
} frec_t;

static int frec_push(frec_t **v, uint32_t *n, uint32_t *cap, const char *p, const struct stat *st) {
    char *c = strdup(p);
    if (!c || grow((void **)v, sizeof **v, cap, *n + 1) != 0) {
        free(c);
        return -1;
    }
    (*v)[*n].path = c;
    (*v)[*n].mode = (uint32_t)(st->st_mode & 07777);
    (*v)[*n].dir = S_ISDIR(st->st_mode) ? 1 : 0;
    (*v)[*n].size = S_ISDIR(st->st_mode) ? 0 : (uint64_t)st->st_size;
    (*v)[*n].mtime = (uint64_t)st->st_mtime;
    (*n)++;
    return 0;
}

static int failed(ava1_mstore_t *m, const char *at, int err, int rc) {
    free(m->failed_at);
    m->failed_at = strdup(at);
    m->failed_errno = err;
    return rc;
}

void ava1_mstore_why(const ava1_mstore_t *m, const char *root, char *out, size_t cap) {
    const char *at = m->failed_at ? m->failed_at : root, *why = m->failed_errno ? strerror(m->failed_errno) : "its name is too long or not UTF-8";
    size_t l = strlen(at), room = cap > 80 ? cap - 80 : 0;
    /* The end tells files apart: a long path loses its beginning. */
    if (!m->failed_at) snprintf(out, cap, "cannot read %s", root);
    else if (l > room) snprintf(out, cap, "cannot read ...%s: %s", at + l - room, why);
    else snprintf(out, cap, "cannot read %s: %s", at, why);
}

/* The file `abs`, which its folder named a moment ago, was deleted: that folder is still there, and the root is the one the listing began
 * in. Else somebody moved them, or the drive was pulled out, which says the same of everything on it: what they have would be missing in the
 * list, and nobody would know. */
static int was_deleted(const char *root, const struct stat *was, const char *abs) {
    char *in = strdup(abs), *cut = in ? strrchr(in, '/') : NULL;
    struct stat st;
    int ok;
    if (cut) *cut = 0;
    ok = cut && stat(in, &st) == 0 && stat(root, &st) == 0 && st.st_dev == was->st_dev && st.st_ino == was->st_ino;
    free(in);
    return ok;
}

/* One implementation for both modes. The walk follows the path order Rust's
 * walk produces; the entries are sorted by `path_cmp` afterwards either way. */
int ava1_mstore_walk_until(ava1_mstore_t *m, const char *root, unsigned flags, int (*deny)(const char *abs),
                           int (*stop)(void *ctx), void *ctx) {
    strv_t dirs = { 0 }, gone = { 0 };
    struct stat was;
    frec_t *found = NULL;
    uint32_t found_n = 0, found_cap = 0, seen = 0;
    char *abs = malloc(2 * (AVA1_MAX_PATH + 2) + 512);
    int rc = 0;
    uint32_t i;
    if (!abs || strv_push(&dirs, "") != 0) {
        free(abs);
        return AVA1_E_IO;
    }
    if (stat(root, &was) != 0) memset(&was, 0, sizeof was); /* opendir says why */
    while (dirs.n && rc == 0) {
        char *rel = dirs.v[--dirs.n];
        DIR *d;
        struct dirent *de;
        int err = 0;
        snprintf(abs, 2 * (AVA1_MAX_PATH + 2) + 512, "%s%s%s", root, *rel ? "/" : "", rel);
        if (stop && (seen++ & 63) == 0 && stop(ctx)) rc = AVA1_E_IO; /* many folders with nothing in them take their time too */
        d = rc == 0 ? opendir(abs) : NULL;
        /* Also one that is not there any more: it may have another name by now, or be somewhere else in this folder. */
        if (!d && rc == 0) rc = failed(m, abs, errno, AVA1_E_IO);
        while (d && rc == 0 && (de = ava1_next_entry(d, &err)) != NULL) {
            char child[AVA1_MAX_PATH + 2];
            struct stat st, lst;
            if (strcmp(de->d_name, ".") == 0 || strcmp(de->d_name, "..") == 0) continue;
            if (stop && (seen++ & 63) == 0 && stop(ctx)) {
                rc = AVA1_E_IO;
                break;
            }
            if (snprintf(child, sizeof child, "%s%s%s", rel, *rel ? "/" : "", de->d_name) >= (int)sizeof child) {
                rc = failed(m, abs, 0, AVA1_E_BADPATH);
                break;
            }
            snprintf(abs, 2 * (AVA1_MAX_PATH + 2) + 512, "%s/%s", root, child);
            /* A stat failure on a discovered entry is fatal in both modes: Rust's walk
             * fails on a dangling link, and a silent skip would produce a manifest that
             * does not match the source tree. */
            if (lstat(abs, &lst) != 0) {
                const int e = errno;
                if (e == ENOENT && was_deleted(root, &was, abs) && strv_push(&gone, child) == 0) continue;
                rc = failed(m, abs, e, AVA1_E_IO);
                break;
            }
            /* A link into the trust store is skipped whole (a directory link is not descended, a file
             * link is not listed). Judged on the canonical target by the hook. */
            if (S_ISLNK(lst.st_mode) && deny && deny(abs)) continue;
            /* One stat per file: only a symlink needs its target's stat too. */
            if (S_ISLNK(lst.st_mode)) {
                if (stat(abs, &st) != 0) {
                    rc = failed(m, abs, errno, AVA1_E_IO);
                    break;
                }
            } else {
                st = lst;
            }
            /* Default mode skips directory symlinks (no loops); AVA1_WALK_FOLLOW pushes
             * them like directories and walks them. A cycle then ends in ELOOP (a fatal
             * stat) or a path-length error — an error, never a spin. */
            if (!(flags & AVA1_WALK_FOLLOW) && S_ISLNK(lst.st_mode) && S_ISDIR(st.st_mode)) continue;
            if (!S_ISDIR(st.st_mode) && !S_ISREG(st.st_mode)) continue;
            if (frec_push(&found, &found_n, &found_cap, child, &st) != 0 ||
                (S_ISDIR(st.st_mode) && strv_push(&dirs, child) != 0))
                rc = AVA1_E_IO;
        }
        if (err && rc == 0) { /* the rest of it would be missing without a word */
            snprintf(abs, 2 * (AVA1_MAX_PATH + 2) + 512, "%s%s%s", root, *rel ? "/" : "", rel);
            rc = failed(m, abs, err, AVA1_E_IO);
        }
        if (d) closedir(d);
        free(rel);
    }
    for (i = 0; rc == 0 && i < gone.n; i++) { /* there after all: the drive was away for a moment */
        struct stat st;
        snprintf(abs, 2 * (AVA1_MAX_PATH + 2) + 512, "%s/%s", root, gone.v[i]);
        if (lstat(abs, &st) == 0) rc = failed(m, abs, ENOENT, AVA1_E_IO);
    }
    strv_free(&gone);
    /* qsort's base must not be NULL even for zero elements (an empty folder leaves it NULL: UB). */
    if (rc == 0 && found_n > 1) qsort(found, found_n, sizeof *found, path_cmp);
    for (i = 0; rc == 0 && i < found_n; i++) {
        ava1_manifest_entry_t w;
        memset(&w, 0, sizeof w);
        w.file_id = m->n;
        w.kind = found[i].dir ? AVA1_ENTRY_DIR : AVA1_ENTRY_FILE;
        w.mode = found[i].mode;
        w.size = found[i].size;
        w.mtime = found[i].mtime;
        w.path = (const uint8_t *)found[i].path;
        w.path_len = (uint16_t)strlen(found[i].path);
        if ((rc = ava1_mstore_add(m, &w)) == AVA1_E_BADPATH) {
            snprintf(abs, 2 * (AVA1_MAX_PATH + 2) + 512, "%s/%s", root, found[i].path);
            (void)failed(m, abs, 0, rc);
        }
    }
    strv_free(&dirs);
    for (i = 0; i < found_n; i++) free(found[i].path);
    free(found);
    free(abs);
    return rc;
}

int ava1_mstore_walk_deny(ava1_mstore_t *m, const char *root, unsigned flags, int (*deny)(const char *abs)) {
    return ava1_mstore_walk_until(m, root, flags, deny, NULL, NULL);
}

int ava1_mstore_walk_ex(ava1_mstore_t *m, const char *root, unsigned flags) {
    return ava1_mstore_walk_deny(m, root, flags, NULL);
}

int ava1_mstore_walk(ava1_mstore_t *m, const char *root) { return ava1_mstore_walk_ex(m, root, 0); }

/* A file of the manifest was a regular one when it was listed. What is no file any more is refused, and a pipe must not
 * hold open() until somebody writes to it. */
static int regular(int fd) {
    struct stat st;
    if (fd < 0 || fstat(fd, &st) != 0 || S_ISREG(st.st_mode)) return fd;
    (void)close(fd);
    return -EINVAL;
}

int ava1_open_read_safe(const char *path, int (*deny)(const char *abs)) {
    char *res; /* on the heap: realpath() may write PATH_MAX bytes, and a job's threads have small stacks */
    int fd = open(path, O_RDONLY | O_NOFOLLOW | O_NONBLOCK);
    if (fd >= 0) return regular(fd);
    if (errno != ELOOP && errno != EMLINK) return -errno; /* FreeBSD says EMLINK for O_NOFOLLOW on a link */
    if (!(res = malloc(PATH_MAX))) return -ENOMEM;
    if (!realpath(path, res)) fd = -errno;
    else if (deny && deny(res)) fd = -EACCES;
    else if ((fd = open(res, O_RDONLY | O_NOFOLLOW | O_NONBLOCK)) < 0) fd = -errno;
    free(res);
    return regular(fd);
}

int ava1_mstore_single(ava1_mstore_t *m, const char *file) {
    struct stat st;
    ava1_manifest_entry_t w;
    const char *name = strrchr(file, '/');
    if (stat(file, &st) != 0) return AVA1_E_IO;
    if (!S_ISREG(st.st_mode)) return AVA1_E_BADPATH;
    fill_entry(&w, m->n, name ? name + 1 : file, &st);
    return ava1_mstore_add(m, &w);
}

int ava1_mstore_copy(ava1_mstore_t *to, const ava1_mstore_t *from) {
    memset(to, 0, sizeof *to);
    to->e = malloc((size_t)(from->n ? from->n : 1) * sizeof *to->e);
    to->arena = malloc(from->arena_len ? from->arena_len : 1);
    if (!to->e || !to->arena || from->nroots) {
        ava1_mstore_free(to);
        return -1;
    }
    if (from->n) memcpy(to->e, from->e, (size_t)from->n * sizeof *to->e);
    if (from->arena_len) memcpy(to->arena, from->arena, from->arena_len);
    to->n = to->cap = from->n;
    to->arena_len = to->arena_cap = from->arena_len;
    to->no_hold = from->no_hold;
    to->files = from->files;
    to->bytes = from->bytes;
    return 0;
}

void ava1_mstore_free(ava1_mstore_t *m) {
    free(m->e);
    free(m->roots);
    free(m->arena);
    free(m->failed_at);
    memset(m, 0, sizeof *m);
}

/* ---- names (ava1_mstore_part_clash, ava1_names_t) ---------------------------------- */

#define PART_SUFFIX ".ava-part"
#define PART_SUFFIX_LEN 9u

static int lower(int c) { return c >= 'A' && c <= 'Z' ? c + 32 : c; }

static uint32_t fnv_ci_on(uint32_t h, const char *s, size_t n) {
    size_t i;
    for (i = 0; i < n; i++) h = (h ^ (uint8_t)lower((uint8_t)s[i])) * 16777619u;
    return h;
}
static uint32_t fnv_ci(const char *s, size_t n) { return fnv_ci_on(2166136261u, s, n); }

static int eq_ci(const char *a, const char *b, size_t n) {
    size_t i;
    for (i = 0; i < n; i++)
        if (lower((uint8_t)a[i]) != lower((uint8_t)b[i])) return 0;
    return 1;
}

int ava1_names_init(ava1_names_t *s, const ava1_mstore_t *m) {
    uint32_t i;
    s->m = m;
    for (s->cap = 16; s->cap / 2u < m->files + 1u;) s->cap *= 2u;
    if (!(s->slot = calloc(s->cap, sizeof *s->slot))) return -1;
    for (i = 0; i < m->n; i++) {
        const char *p = ava1_mstore_path(m, i);
        uint32_t h;
        if (m->e[i].kind != AVA1_ENTRY_FILE) continue;
        for (h = fnv_ci(p, strlen(p)) & (s->cap - 1u); s->slot[h]; h = (h + 1u) & (s->cap - 1u)) {}
        s->slot[h] = i + 1u;
    }
    return 0;
}

int ava1_names_has(const ava1_names_t *s, const char *dir, const char *name) {
    size_t d = strlen(dir), n = strlen(name);
    uint32_t h = d ? fnv_ci_on(fnv_ci_on(fnv_ci(dir, d), "/", 1), name, n) : fnv_ci(name, n), q;
    for (h &= s->cap - 1u; (q = s->slot[h]) != 0; h = (h + 1u) & (s->cap - 1u)) {
        const char *p = ava1_mstore_path(s->m, q - 1u);
        if (strlen(p) == (d ? d + 1u : 0u) + n && (!d || (eq_ci(p, dir, d) && p[d] == '/')) && eq_ci(p + (d ? d + 1u : 0u), name, n))
            return 1;
    }
    return 0;
}

void ava1_names_free(ava1_names_t *s) {
    free(s->slot);
    memset(s, 0, sizeof *s);
}

/* A letter as the drives that ignore case compare it (exFAT, FAT32, NTFS: one letter for one, whatever the language).
 * What is left out here is a letter no such drive folds; one too many only costs a question to the drive. */
static uint32_t fold_letter(uint32_t c) {
    if (c < 0x80) return (uint32_t)lower((int)c);
    if (c >= 0xc0 && c <= 0xde) return c == 0xd7 ? c : c + 32;
    if (c == 0x178) return 0xff;
    if ((c >= 0x139 && c <= 0x148) || (c >= 0x179 && c <= 0x17e) || (c >= 0x4c1 && c <= 0x4ce)) return c + (c & 1);
    if (c == 0x130 || c == 0x131 || c == 0x138 || c == 0x149 || c == 0x17f) return c;
    if ((c >= 0x100 && c <= 0x177) || (c >= 0x3d8 && c <= 0x3ef) || (c >= 0x460 && c <= 0x481) || (c >= 0x48a && c <= 0x4bf) ||
        (c >= 0x4d0 && c <= 0x52f) || (c >= 0x1e00 && c <= 0x1e95) || (c >= 0x1ea0 && c <= 0x1eff))
        return c | 1; /* capital and small letter side by side */
    if (c == 0xb5) return 0x3bc;
    if (c == 0x386) return 0x3ac;
    if (c >= 0x388 && c <= 0x38a) return c + 37;
    if (c == 0x38c) return 0x3cc;
    if (c == 0x38e || c == 0x38f) return c + 63;
    if (c >= 0x391 && c <= 0x3ab) return c + 32;
    if (c == 0x3c2) return 0x3c3;
    if (c >= 0x400 && c <= 0x40f) return c + 80;
    if (c >= 0x410 && c <= 0x42f) return c + 32;
    if (c == 0x4c0) return 0x4cf;
    if (c >= 0x531 && c <= 0x556) return c + 48;
    if (c >= 0x2160 && c <= 0x216f) return c + 16;
    if (c >= 0x24b6 && c <= 0x24cf) return c + 26;
    if (c >= 0xff21 && c <= 0xff3a) return c + 32;
    /* pairs that lie anywhere: any two of a block may be one */
    if ((c >= 0x180 && c <= 0x2af) || (c >= 0x1f00 && c <= 0x1fff) || (c >= 0x2c00 && c <= 0x2dff) || (c >= 0xa640 && c <= 0xa7ff) ||
        (c >= 0x10400 && c <= 0x104ff))
        return c & ~0xffu;
    return c;
}

/* The next character of `*s`, folded; what is no UTF-8 goes byte by byte. 0 at the end. */
static uint32_t next_folded(const char **s) {
    const uint8_t *p = (const uint8_t *)*s;
    int n = p[0] < 0xc0 ? 0 : p[0] < 0xe0 ? 1 : p[0] < 0xf0 ? 2 : 3, k;
    uint32_t c = n ? p[0] & (0x3fu >> n) : p[0];
    for (k = 1; k <= n; k++) {
        if ((p[k] & 0xc0) != 0x80) {
            *s += 1;
            return p[0];
        }
        c = c << 6 | (p[k] & 0x3f);
    }
    *s += p[0] ? n + 1 : 0;
    return fold_letter(c);
}

static int same_folded(const char *a, const char *b) {
    uint32_t x, y;
    do {
        x = next_folded(&a);
        y = next_folded(&b);
    } while (x == y && x);
    return x == y;
}

const char *ava1_path_below(const char *path, const char *in) {
    if (!*in) return path;
    while (*in)
        if (next_folded(&path) != next_folded(&in)) return NULL;
    return *path == '/' ? path + 1 : *path ? NULL : path;
}

int ava1_mstore_twins(const ava1_mstore_t *m, int (*alike)(void *ctx, const char *a, const char *b), void *ctx, uint32_t *a,
                      uint32_t *b) {
    uint32_t i, cap = 16, *slot, *hash;
    int found = 0;
    while (cap / 2u < m->n + 1u) cap *= 2u;
    slot = calloc(cap, sizeof *slot);
    hash = malloc(((size_t)m->n + 1u) * sizeof *hash);
    if (!slot || !hash) {
        free(slot);
        free(hash);
        return -1;
    }
    for (i = 0; i < m->n && !found; i++) {
        const char *p = ava1_mstore_path(m, i), *s = p;
        uint32_t c, q, k, h = 2166136261u;
        while ((c = next_folded(&s)) != 0) h = (h ^ c) * 16777619u;
        hash[i] = h;
        for (k = (h ^ h >> 15) & (cap - 1u); (q = slot[k]) != 0 && !found; k = (k + 1u) & (cap - 1u)) {
            const char *o = ava1_mstore_path(m, q - 1u);
            if (hash[q - 1u] != h || !same_folded(o, p) || (strcmp(o, p) != 0 && !alike(ctx, o, p))) continue;
            *a = q - 1u;
            *b = i;
            found = 1;
        }
        if (!found) slot[k] = i + 1u;
    }
    free(slot);
    free(hash);
    return found;
}

int ava1_mstore_part_clash(const ava1_mstore_t *m, uint32_t *file, uint32_t *entry) {
    uint32_t i, k = 0, cap = 1, *slot;
    int found = 0;
    /* Only the entries named like a part file go in the set: usually none at all. */
    for (i = 0; i < m->n; i++) {
        const char *p = ava1_mstore_path(m, i);
        size_t l = strlen(p);
        if (l > PART_SUFFIX_LEN && eq_ci(p + l - PART_SUFFIX_LEN, PART_SUFFIX, PART_SUFFIX_LEN)) k++;
    }
    if (!k) return 0;
    while (cap < 2u * k + 2u) cap *= 2;
    if (!(slot = calloc(cap, sizeof *slot))) return -1;
    for (i = 0; i < m->n; i++) {
        const char *p = ava1_mstore_path(m, i);
        size_t l = strlen(p);
        uint32_t h;
        if (l <= PART_SUFFIX_LEN || !eq_ci(p + l - PART_SUFFIX_LEN, PART_SUFFIX, PART_SUFFIX_LEN)) continue;
        h = fnv_ci(p, l - PART_SUFFIX_LEN) & (cap - 1);
        while (slot[h]) h = (h + 1) & (cap - 1);
        slot[h] = i + 1;
    }
    for (i = 0; i < m->n && !found; i++) {
        const char *p = ava1_mstore_path(m, i);
        size_t l = strlen(p);
        uint32_t h, q;
        if (m->e[i].kind != AVA1_ENTRY_FILE) continue;
        for (h = fnv_ci(p, l) & (cap - 1); (q = slot[h]) != 0; h = (h + 1) & (cap - 1)) {
            const char *qp = ava1_mstore_path(m, q - 1);
            if (strlen(qp) == l + PART_SUFFIX_LEN && eq_ci(qp, p, l)) {
                *file = i;
                *entry = q - 1;
                found = 1;
                break;
            }
        }
    }
    free(slot);
    return found;
}
