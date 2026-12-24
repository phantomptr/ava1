/* Blocks that arrive other than they were read (SPEC.md §13.6): how often each did in a row, and how often
 * a file's whole hash did not match, so that a job never sends the same bytes for ever. */
#ifndef AVA1_DAMAGE_H
#define AVA1_DAMAGE_H

#include <stdint.h>
#include <stdlib.h>
#include <string.h>

/* A block that arrives damaged this many times in a row ends the job (ERR_VERIFY). */
#define AVA1_BLOCK_TRIES 8u
/* The longest range a receiver asks for: what one chunk can carry. */
#define AVA1_RANGE_MAX (16ull << 20)
/* A file whose whole hash does not match this many times ends the job (ERR_VERIFY). */
#define AVA1_FILE_TRIES 3u
/* How long a complete file whose root does not match waits for the root its sender sends after a range it was
 * asked for again; then the file starts over. */
#define AVA1_ROOT_WAIT_MS 30000u

/* Counts by (file, block). Few entries: only what is damaged now. The caller holds its lock. */
typedef struct {
    uint64_t block;
    uint32_t file, n;
} ava1_tally_ent_t;
typedef struct {
    ava1_tally_ent_t *e;
    uint32_t n, cap;
} ava1_tally_t;

/* One more: the count now (1 when there is no memory to keep it). */
static inline uint32_t ava1_tally_add(ava1_tally_t *t, uint32_t file, uint64_t block) {
    uint32_t i;
    for (i = 0; i < t->n; i++)
        if (t->e[i].file == file && t->e[i].block == block) return ++t->e[i].n;
    if (t->n == t->cap) {
        uint32_t c = t->cap ? t->cap * 2u : 16u;
        ava1_tally_ent_t *e = c > t->cap ? realloc(t->e, (size_t)c * sizeof *e) : NULL;
        if (!e) return 1;
        t->e = e;
        t->cap = c;
    }
    t->e[t->n].file = file;
    t->e[t->n].block = block;
    t->e[t->n++].n = 1;
    return 1;
}

/* Blocks [from, to) of the file are fine. */
static inline void ava1_tally_drop(ava1_tally_t *t, uint32_t file, uint64_t from, uint64_t to) {
    uint32_t i = 0;
    while (i < t->n)
        if (t->e[i].file == file && t->e[i].block >= from && t->e[i].block < to) t->e[i] = t->e[--t->n];
        else i++;
}

static inline void ava1_tally_free(ava1_tally_t *t) {
    free(t->e);
    memset(t, 0, sizeof *t);
}

/* Whether the n-th event of its kind in a job is logged: the first ones, then one in a hundred. */
static inline int ava1_damage_logged(uint64_t n) { return n <= 20 || n % 100 == 0; }

#endif
