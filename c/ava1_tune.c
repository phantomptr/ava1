#include "ava1_tune.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

void ava1_wtune_init(ava1_wtune_t *t, uint8_t start, uint8_t min, uint8_t max) {
    memset(t, 0, sizeof *t);
    t->workers = t->start = start;
    t->min = min;
    t->max = max;
}

uint8_t ava1_wtune_step(ava1_wtune_t *t, double files_per_s, int backlog) {
    if (t->hold) t->hold--;
    if (t->trying) {
        t->trying = 0;
        if (files_per_s < t->before * AVA1_WTUNE_GAIN) {
            t->workers--;
            t->hold = AVA1_WTUNE_HOLD_STEPS;
        }
        return t->workers;
    }
    if (!backlog) {
        if (++t->idle >= AVA1_WTUNE_IDLE_STEPS && t->workers > t->min) {
            t->workers--;
            t->idle = 0;
        }
        return t->workers;
    }
    t->idle = 0;
    if (!t->hold && t->workers < t->max) {
        t->before = files_per_s;
        t->workers++;
        t->trying = 1;
    }
    return t->workers;
}

ava1_disk_t ava1_disk_defaults = {
    .rb_readers = 2, .rb_window = 32, .rb_defer = 1, .drop_tries = 8, .writers = 0, .copy_ahead = 3, .copy_direct = 1,
};

static int is_sep(char c) { return c == ' ' || c == ',' || c == '\n' || c == '\r' || c == '\t'; }

void ava1_disk_parse(ava1_disk_t *d, const char *p) {
    const struct { const char *name; uint32_t *v, lo, hi; } k[] = {
        { "rb_readers", &d->rb_readers, 0, 8 },  { "rb_window", &d->rb_window, 8, 1024 },
        { "rb_defer", &d->rb_defer, 0, 2 },      { "drop_tries", &d->drop_tries, 0, 1u << 20 },
        { "writers", &d->writers, 0, 16 },       { "copy_ahead", &d->copy_ahead, 0, 8 },
        { "copy_direct", &d->copy_direct, 0, 1 },
    };
    while (*p) {
        size_t n = 0, i;
        char *end;
        unsigned long v;
        while (is_sep(*p)) p++;
        if (*p == '#') {
            while (*p && *p != '\n') p++;
            continue;
        }
        while (p[n] && p[n] != '=' && !is_sep(p[n])) n++;
        if (p[n] != '=') {
            p += n;
            continue;
        }
        v = strtoul(p + n + 1, &end, 10);
        if (end != p + n + 1 && (!*end || is_sep(*end)))
            for (i = 0; i < sizeof k / sizeof k[0]; i++)
                if (strlen(k[i].name) == n && memcmp(k[i].name, p, n) == 0 && v >= k[i].lo && v <= k[i].hi)
                    *k[i].v = (uint32_t)v;
        for (p += n + 1; *p && !is_sep(*p);) p++;
    }
}

#ifndef AVA1_DISK_FILE
#define AVA1_DISK_FILE NULL
#endif

void ava1_disk_read(ava1_disk_t *d) {
    const char *env = getenv("AVA1_DISK"), *path = AVA1_DISK_FILE;
    FILE *f;
    *d = ava1_disk_defaults;
    if (env) ava1_disk_parse(d, env);
    if (path && (f = fopen(path, "r"))) {
        char b[1024];
        size_t n = fread(b, 1, sizeof b - 1, f);
        b[n] = 0;
        fclose(f);
        ava1_disk_parse(d, b);
    }
}
