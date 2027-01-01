/* Whole-receiver scenarios for tests/recv_cases.rs: a job driven through ava1_recv_open with no network, the
 * data layer stopped and started around it as a restart would. Each returns NULL, or what went wrong. */
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "ava1_apply.h"
#include "ava1_b3.h"
#include "ava1_copy.h"
#include "ava1_data.h"
#include "ava1_op.h"
#include "ava1_parked.h"
#include "ava1_platform.h"
#include "ava1_recv.h"

typedef struct {
    const char *path;
    uint64_t size, mtime;
} ent_t;

static uint8_t ID[16] = { 7, 7, 7 }; /* and the case: one that fails with its job open does not fail the next */
static const uint8_t OWNER[32] = { 9 };
static int n_maps, map_status, n_dones, done_status;
static ava1_data_cfg_t cfg;
static char root[256];
static int fail_sweep_of = -2; /* file id whose sweep fails; -1 every file; -2 none */
static int slow_no_space;      /* a preallocation takes a while and then finds the drive full */
static int fail_landing_sync;  /* syncing the parent of a finished folder fails */
static int fail_log_read;      /* recovery cannot read the log */
static int no_memory_for = -1; /* AVA1_LOG_ALLOC_*: that allocation fails; -1 none */
static int hold_sweeps;        /* a sweep waits at its first file, and then fails */
static int sweeps_held;
#define A_FOLDER 77            /* an ent_t of this mtime is a folder */

#define GET(v) __atomic_load_n(&(v), __ATOMIC_SEQ_CST)
#define SET(v, x) __atomic_store_n(&(v), (x), __ATOMIC_SEQ_CST)

static int yes(const char *p) { return p != NULL; }
static int may_read(const char *p, int unsafe_read) {
    (void)unsafe_read;
    return p != NULL;
}
static int same(const char *a, const char *b) { return a && b; }

static void emit(ava1_job_t *j, uint8_t type, uint8_t flags, const uint8_t *b, size_t n) {
    (void)j;
    (void)flags;
    if (type == AVA1_TYPE_JOB_MAP) {
        ava1_job_map_t m;
        SET(map_status, ava1_job_map_decode(b, n, &m) == 0 ? m.status : -1);
        __atomic_add_fetch(&n_maps, 1, __ATOMIC_SEQ_CST);
    } else if (type == AVA1_TYPE_JOB_DONE) {
        ava1_job_done_t d;
        SET(done_status, ava1_job_done_decode(b, n, &d) == 0 ? d.status : -1);
        __atomic_add_fetch(&n_dones, 1, __ATOMIC_SEQ_CST);
    }
}

static int fault(ava1_job_t *j, int point, uint32_t id) {
    int f = GET(fail_sweep_of);
    (void)j;
    if (point == AVA1_HOOK_LOG_ALLOC && GET(no_memory_for) == (int)id) return ENOMEM;
    if (point == AVA1_HOOK_SWEEP_FILE && GET(hold_sweeps)) {
        __atomic_add_fetch(&sweeps_held, 1, __ATOMIC_SEQ_CST);
        while (GET(hold_sweeps)) ava1_platform_sleep_ms(5);
        return EIO;
    }
    if (point == AVA1_HOOK_SWEEP_FILE && (f == -1 || f == (int)id)) return EIO;
    if (point == AVA1_HOOK_DIR_SYNCED && id == UINT32_MAX && GET(fail_landing_sync)) return EIO;
    if (point == AVA1_HOOK_RECOVER_READ && GET(fail_log_read)) return EIO;
    if (point == AVA1_HOOK_PREALLOC && GET(slow_no_space)) {
        ava1_platform_sleep_ms(400);
        return ENOSPC;
    }
    return 0;
}

static ava1_job_t *open_job(uint32_t flags, uint16_t *status) {
    ava1_recv_spec_t s;
    ava1_job_open_ack_t ack;
    char msg[200];
    ava1_job_t *j;
    memset(&s, 0, sizeof s);
    memcpy(s.id, ID, 16);
    memcpy(s.owner, OWNER, 32);
    s.kind = AVA1_JOB_UPLOAD;
    s.flags = flags;
    s.root = root;
    s.emit = emit;
    j = ava1_recv_open(&s, &ack, msg, sizeof msg);
    if (status) *status = ack.status;
    return j;
}

static void manifest(ava1_job_t *j, const ent_t *e, uint32_t n) {
    ava1_mstore_t m;
    ava1_manifest_page_t p;
    ava1_manifest_end_t x;
    uint8_t *blob;
    size_t len;
    uint32_t i;
    memset(&m, 0, sizeof m);
    for (i = 0; i < n; i++) {
        ava1_manifest_entry_t w;
        memset(&w, 0, sizeof w);
        w.file_id = i;
        w.kind = e[i].mtime == A_FOLDER ? AVA1_ENTRY_DIR : AVA1_ENTRY_FILE;
        w.size = e[i].size;
        w.mtime = e[i].mtime;
        w.path = (const uint8_t *)e[i].path;
        w.path_len = (uint16_t)strlen(e[i].path);
        (void)ava1_mstore_add(&m, &w);
    }
    if (ava1_mstore_blob(&m, &blob, &len) != 0) abort();
    memset(&p, 0, sizeof p);
    p.entries = blob;
    p.entries_len = (uint32_t)len;
    (void)ava1_recv_page(j, &p, 0);
    memset(&x, 0, sizeof x);
    x.files = m.files;
    x.bytes = m.bytes;
    ava1_mstore_hash(&m, x.manifest_hash);
    (void)ava1_recv_end(j, &x, 0);
    free(blob);
    ava1_mstore_free(&m);
}

static void send_small(ava1_job_t *j, uint32_t id, char c, size_t n) {
    uint8_t *d = malloc(n), *o = malloc(n + 200);
    ava1_bundle_record_t r;
    ava1_bundle_t b;
    ava1_w_t w;
    if (!d || !o) abort();
    memset(d, c, n);
    memset(&r, 0, sizeof r);
    r.file_id = id;
    r.data = d;
    r.data_len = (uint32_t)n;
    ava1_b3_hash(d, n, r.root);
    ava1_w_init(&w, o, n + 200);
    (void)ava1_bundle_record_append(&w, &r);
    memset(&b, 0, sizeof b);
    b.records = o;
    b.records_len = (uint32_t)w.len;
    b.records_count = 1;
    (void)ava1_apply_reserve(j, n);
    (void)ava1_apply_bundle(j, o, n, &b);
    free(d);
}

static void send_chunk(ava1_job_t *j, uint32_t id, size_t n) {
    uint8_t *o = calloc(1, n);
    if (!o) abort();
    (void)ava1_apply_reserve(j, n);
    (void)ava1_apply_chunk(j, o, n, id, 0, o, (uint32_t)n);
}

/* `rel` is a file of `n` bytes, all `c`. */
static int is_file(const char *rel, char c, size_t n) {
    char p[600], b[8192];
    size_t got, i;
    FILE *f;
    snprintf(p, sizeof p, "%s%s%s", root, *rel ? "/" : "", rel);
    if (!(f = fopen(p, "r"))) return 0;
    got = fread(b, 1, sizeof b, f);
    fclose(f);
    if (got != n) return 0;
    for (i = 0; i < n; i++)
        if (b[i] != c) return 0;
    return 1;
}

static int has_log(void) {
    char d[600];
    ava1_job_dir(cfg.jobs_dir, ID, d, sizeof d);
    return ava1_dir_has_pack(d);
}

#define WAIT(cond, ms)                                                       \
    do {                                                                     \
        int w_;                                                              \
        for (w_ = 0; !(cond) && w_ < (ms) / 10; w_++) ava1_platform_sleep_ms(10); \
        if (!(cond)) return "timed out waiting for " #cond;                  \
    } while (0)
#define CHECK(cond) \
    do {            \
        if (!(cond)) return "does not hold: " #cond; \
    } while (0)

static void counts_reset(void) {
    SET(n_maps, 0);
    SET(n_dones, 0);
}

static const ent_t BC[2] = { { "b", 4000, 5 }, { "c", 4000, 5 } };

/* A finished merge of b and c whose files are in place and in the log, not yet swept. */
static const char *merged_unswept(void) {
    ava1_job_t *j;
    (void)mkdir(root, 0755);
    SET(fail_sweep_of, -1);
    CHECK((j = open_job(0, NULL)) != NULL);
    manifest(j, BC, 2);
    WAIT(GET(n_maps), 30000);
    send_small(j, 0, 'B', 4000);
    send_small(j, 1, 'C', 4000);
    WAIT(GET(n_dones), 30000);
    CHECK(GET(done_status) == AVA1_STATUS_OK);
    ava1_job_put(j);
    CHECK(has_log());
    return NULL;
}

static const char *recovery_keeps_the_log(void) {
    char p[600];
    ava1_job_t *j;
    const char *e = merged_unswept();
    if (e) return e;
    if (geteuid() == 0) return NULL; /* root writes a read-only file all the same */
    ava1_data_stop();
    snprintf(p, sizeof p, "%s/b", root);
    CHECK(truncate(p, 0) == 0 && chmod(root, 0500) == 0); /* lost its pages, and nothing can be written there for now */
    SET(fail_sweep_of, -2);
    CHECK(ava1_data_start(&cfg) == 0);
    WAIT(ava1_data_boot_recovered(), 30000);
    CHECK(has_log()); /* the only copy of b */
    CHECK(chmod(root, 0755) == 0);
    counts_reset();
    CHECK((j = open_job(0, NULL)) != NULL);
    manifest(j, BC, 2);
    WAIT(GET(n_dones), 30000);
    CHECK(GET(done_status) == AVA1_STATUS_OK);
    CHECK(is_file("b", 'B', 4000) && is_file("c", 'C', 4000));
    ava1_job_put(j);
    return NULL;
}

static const char *failed_recovery_refuses_the_open(void) {
    static const ent_t one = { "dst", 4000, 5 };
    uint16_t st = 0;
    ava1_job_t *j;
    SET(fail_sweep_of, -1);
    CHECK((j = open_job(AVA1_JF_SINGLE_FILE, NULL)) != NULL);
    manifest(j, &one, 1);
    WAIT(GET(n_maps), 30000);
    send_small(j, 0, 'S', 4000);
    WAIT(GET(n_dones), 30000);
    ava1_job_put(j);
    ava1_data_stop();
    CHECK(ava1_data_start(&cfg) == 0);
    WAIT(ava1_data_boot_recovered(), 60000);
    /* The open is answered at once; the log settles before the map, and never is there a new job over it. */
    counts_reset();
    CHECK((j = open_job(AVA1_JF_SINGLE_FILE, &st)) != NULL && st == AVA1_STATUS_OK);
    manifest(j, &one, 1);
    WAIT(GET(n_maps), 30000);
    CHECK(GET(map_status) == AVA1_ERR_BUSY);
    CHECK(has_log());
    ava1_job_put(j);
    SET(fail_sweep_of, -2);
    counts_reset();
    CHECK((j = open_job(AVA1_JF_SINGLE_FILE, NULL)) != NULL);
    manifest(j, &one, 1);
    WAIT(GET(n_dones), 30000);
    CHECK(GET(done_status) == AVA1_STATUS_OK && is_file("", 'S', 4000));
    ava1_job_put(j);
    return NULL;
}

static const char *manifest_change_with_every_descriptor_taken(void) {
    static char names[40][8];
    ent_t e[40];
    ava1_job_t *j, *k;
    int i;
    (void)mkdir(root, 0755);
    SET(ava1_data_test_fd_budget, 16);
    for (i = 0; i < 40; i++) {
        snprintf(names[i], sizeof names[i], "l%02d", i);
        e[i].path = names[i];
        e[i].size = 262144;
        e[i].mtime = 5;
    }
    CHECK((j = open_job(0, NULL)) != NULL);
    manifest(j, e, 40);
    WAIT(GET(n_maps), 30000);
    for (i = 0; i < 40; i++) send_chunk(j, (uint32_t)i, 262144);
    e[0].mtime = 6;
    counts_reset();
    CHECK((k = open_job(0, NULL)) == j);
    manifest(k, e, 40);
    WAIT(GET(n_maps), 60000);
    CHECK(GET(map_status) == AVA1_STATUS_OK);
    ava1_job_put(k);
    ava1_job_put(j);
    return NULL;
}

static const char *manifest_change_while_a_write_fails(void) {
    static const ent_t old[3] = { { "b", 4000, 5 }, { "c", 4000, 5 }, { "z", 262144, 5 } };
    static const ent_t now[4] = { { "a", 4000, 5 }, { "b", 4000, 5 }, { "c", 4000, 5 }, { "z", 262144, 5 } };
    ava1_job_t *j;
    (void)mkdir(root, 0755);
    CHECK((j = open_job(0, NULL)) != NULL);
    manifest(j, old, 3);
    WAIT(GET(n_maps), 30000);
    send_small(j, 0, 'B', 4000);
    send_small(j, 1, 'C', 4000);
    WAIT(j->files_done == 2, 30000);
    SET(slow_no_space, 1);
    send_chunk(j, 2, 262144);
    ava1_platform_sleep_ms(50);
    manifest(j, now, 4); /* every id moves by one */
    WAIT(GET(n_dones), 30000);
    CHECK(GET(done_status) != AVA1_STATUS_OK);
    WAIT(!j->unswept_n, 30000);
    CHECK(!is_file("a", 'B', 4000)); /* b's bytes under another name */
    CHECK(is_file("b", 'B', 4000) && is_file("c", 'C', 4000));
    ava1_job_put(j);
    return NULL;
}

static const char *a_settled_merge_is_not_parked(void) {
    ava1_job_t *j;
    ava1_job_parked_list_t l;
    ava1_job_parked_result_t r;
    uint8_t in[64], out[8192];
    size_t n = 0;
    ava1_w_t w;
    (void)mkdir(root, 0755);
    CHECK((j = open_job(0, NULL)) != NULL);
    manifest(j, BC, 2);
    WAIT(GET(n_maps), 30000);
    send_small(j, 0, 'B', 4000);
    send_small(j, 1, 'C', 4000);
    WAIT(GET(n_dones), 30000);
    WAIT(j->settled, 30000);
    memset(&l, 0, sizeof l);
    ava1_w_init(&w, in, sizeof in);
    CHECK(ava1_job_parked_list_encode(&l, &w) == 0);
    CHECK(ava1_parked_list(OWNER, in, (uint32_t)w.len, out, sizeof out, &n) == AVA1_STATUS_OK);
    CHECK(ava1_job_parked_result_decode(out, n, &r) == 0);
    CHECK(r.total == 0);
    ava1_job_put(j);
    return NULL;
}

static const char *a_root_of_the_old_session_does_not_block_the_new(void) {
    static const uint8_t s1[16] = { 1 }, s2[16] = { 2 };
    const ava1_data_hooks_t *h = ava1_data_hooks();
    ava1_job_t *j, *k;
    ava1_file_root_t fr;
    ava1_manifest_end_t x;
    ava1_mstore_t none;
    uint8_t b[256];
    ava1_w_t w;
    uint64_t grant;
    int i, have = 0;
    (void)mkdir(root, 0755);
    CHECK((j = open_job(0, NULL)) != NULL);
    CHECK(ava1_job_attach(j, s1, &grant) == 0);
    memset(&fr, 0, sizeof fr);
    memcpy(fr.job_id, ID, 16);
    ava1_w_init(&w, b, sizeof b);
    CHECK(ava1_file_root_encode(&fr, &w) == 0);
    (void)h->on_control(s1, OWNER, AVA1_TYPE_FILE_ROOT, 0, b, w.len);
    CHECK((k = open_job(0, NULL)) == j);
    CHECK(ava1_job_attach(k, s2, &grant) == 0);
    memset(&x, 0, sizeof x);
    memcpy(x.job_id, ID, 16);
    memset(&none, 0, sizeof none);
    ava1_mstore_hash(&none, x.manifest_hash);
    ava1_w_init(&w, b, sizeof b);
    CHECK(ava1_manifest_end_encode(&x, &w) == 0);
    (void)h->on_control(s2, OWNER, AVA1_TYPE_MANIFEST_END, 0, b, w.len);
    for (i = 0; i < 2000 && !have; i++) {
        pthread_mutex_lock(&j->mu);
        have = j->have_manifest;
        pthread_mutex_unlock(&j->mu);
        ava1_platform_sleep_ms(10);
    }
    ava1_job_put(k);
    ava1_job_put(j);
    CHECK(have);
    return NULL;
}

static const char *an_edited_file_is_not_written_over(void) {
    char p[600];
    FILE *f;
    const char *e = merged_unswept();
    if (e) return e;
    ava1_data_stop();
    ava1_platform_sleep_ms(3100); /* past the 2 s the check allows for coarse file times */
    snprintf(p, sizeof p, "%s/b", root);
    CHECK((f = fopen(p, "w")) != NULL);
    fputs("EDIT", f);
    fclose(f);
    SET(fail_sweep_of, -2);
    CHECK(ava1_data_start(&cfg) == 0);
    WAIT(!has_log(), 30000); /* settled */
    CHECK((f = fopen(p, "r")) != NULL);
    {
        char b[8] = "";
        size_t n = fread(b, 1, sizeof b - 1, f);
        fclose(f);
        CHECK(n == 4 && strcmp(b, "EDIT") == 0);
    }
    CHECK(is_file("c", 'C', 4000));
    return NULL;
}

static void restart(void) {
    ava1_data_stop();
    if (ava1_data_start(&cfg) != 0) abort();
    /* until its recovery is through, a job is refused BUSY: a sender tries again, these tests open once */
    for (int i = 0; i < 3000 && !ava1_data_boot_recovered(); i++) ava1_platform_sleep_ms(10);
    counts_reset();
}

static int there(const char *suffix) {
    char p[600];
    struct stat st;
    snprintf(p, sizeof p, "%s%s", root, suffix);
    return lstat(p, &st) == 0;
}

static int rm(const char *suffix) {
    char p[600];
    snprintf(p, sizeof p, "%s%s", root, suffix);
    return ava1_rm_tree(p);
}

/* Opens the job, offers `e`, and waits for its map: NULL, or what went wrong. *out holds a reference. */
static const char *offer(const ent_t *e, uint32_t n, ava1_job_t **out) {
    counts_reset();
    CHECK((*out = open_job(0, NULL)) != NULL);
    manifest(*out, e, n);
    WAIT(GET(n_maps), 30000);
    CHECK(GET(map_status) == AVA1_STATUS_OK);
    return NULL;
}

#define TRY(x)                \
    do {                      \
        const char *e_ = (x); \
        if (e_) return e_;    \
    } while (0)

/* c, the game's metadata (held back under another name until the end) and a file of several groups. */
static const ent_t TREE[3] = { { "b", 4000, 5 }, { "sce_sys/param.json", 4000, 5 }, { "z", 262144, 5 } };

static void send_root(ava1_job_t *j, uint32_t id, size_t n) {
    uint8_t *z = calloc(1, n), r[32];
    if (!z) abort();
    ava1_b3_hash(z, n, r);
    free(z);
    (void)ava1_apply_root(j, id, r);
}

static const char *send_tree(void) {
    ava1_job_t *j;
    TRY(offer(TREE, 3, &j));
    send_small(j, 0, 'B', 4000);
    send_small(j, 1, 'P', 4000);
    send_root(j, 2, 262144);
    send_chunk(j, 2, 262144);
    WAIT(GET(n_dones), 30000);
    CHECK(GET(done_status) == AVA1_STATUS_OK);
    ava1_job_put(j);
    return NULL;
}

static const char *tree_whole(void) {
    char p[600];
    struct stat st;
    CHECK(is_file("b", 'B', 4000) && is_file("sce_sys/param.json", 'P', 4000));
    snprintf(p, sizeof p, "%s/z", root);
    CHECK(lstat(p, &st) == 0 && st.st_size == 262144);
    CHECK(!there(".ava-part") && !there("/z.ava-part") && !there("/sce_sys/param.json.ava-hold"));
    return NULL;
}

static const char *deleted_then_again(void) {
    ava1_job_t *j;
    TRY(send_tree());
    TRY(tree_whole());
    /* nothing deleted: the answer is the old one, at once */
    restart();
    TRY(offer(TREE, 3, &j));
    WAIT(GET(n_dones), 30000);
    CHECK(GET(done_status) == AVA1_STATUS_OK);
    ava1_job_put(j);
    ava1_data_stop();
    CHECK(rm("/b") == 0 && rm("/z") == 0);
    CHECK(ava1_data_start(&cfg) == 0);
    TRY(offer(TREE, 3, &j));
    CHECK(j->files_done == 1 && !GET(n_dones));
    send_small(j, 0, 'B', 4000);
    WAIT(j->files_done == 2, 30000);
    ava1_job_put(j);
    restart(); /* interrupted: the next run goes on from there */
    TRY(offer(TREE, 3, &j));
    CHECK(j->files_done == 2 && !GET(n_dones));
    send_root(j, 2, 262144);
    send_chunk(j, 2, 262144);
    WAIT(GET(n_dones), 30000);
    CHECK(GET(done_status) == AVA1_STATUS_OK);
    ava1_job_put(j);
    TRY(tree_whole());
    ava1_data_stop();
    CHECK(rm("/sce_sys") == 0);
    CHECK(ava1_data_start(&cfg) == 0);
    TRY(offer(TREE, 3, &j));
    CHECK(j->files_done == 2 && !GET(n_dones));
    send_small(j, 1, 'P', 4000);
    WAIT(GET(n_dones), 30000);
    CHECK(GET(done_status) == AVA1_STATUS_OK);
    ava1_job_put(j);
    return tree_whole();
}

static const char *deleted_from_a_merge(void) {
    (void)mkdir(root, 0755);
    return deleted_then_again();
}

static const char *deleted_whole(void) {
    TRY(send_tree());
    ava1_data_stop();
    CHECK(rm("") == 0);
    CHECK(ava1_data_start(&cfg) == 0);
    TRY(send_tree());
    return tree_whole();
}

static const char *deleted_while_listed(void) {
    ava1_job_t *j;
    TRY(send_tree());
    CHECK((j = ava1_job_find(ID)) != NULL); /* still in the table */
    ava1_job_put(j);
    CHECK(rm("/b") == 0);
    TRY(offer(TREE, 3, &j)); /* at the first try: a sender does not try again by itself */
    CHECK(j->files_done == 2 && !GET(n_dones));
    send_small(j, 0, 'B', 4000);
    WAIT(GET(n_dones), 30000);
    CHECK(GET(done_status) == AVA1_STATUS_OK);
    ava1_job_put(j);
    return tree_whole();
}

static const char *changed_after_the_end(void) {
    static const ent_t now[4] = { { "a", 4000, 5 }, { "b", 4000, 6 }, { "sce_sys/param.json", 4000, 5 }, { "z", 262144, 5 } };
    ava1_job_t *j;
    TRY(send_tree());
    restart();
    TRY(offer(now, 4, &j));
    CHECK(j->files_done == 2);
    send_small(j, 0, 'A', 4000);
    send_small(j, 1, 'b', 4000);
    WAIT(GET(n_dones), 30000);
    if (GET(done_status) != AVA1_STATUS_OK) return "the changed job failed";
    ava1_job_put(j);
    CHECK(is_file("a", 'A', 4000) && is_file("b", 'b', 4000) && is_file("sce_sys/param.json", 'P', 4000));
    CHECK(there("/z") && !there(".ava-part"));
    return NULL;
}

static const char *part_deleted_midway(void) {
    ava1_job_t *j;
    TRY(offer(TREE, 3, &j));
    send_small(j, 0, 'B', 4000);
    WAIT(j->files_done == 1, 30000);
    ava1_job_put(j);
    restart();
    WAIT(!has_log(), 30000); /* settled in place: the log would make it again */
    ava1_data_stop();
    CHECK(rm(".ava-part") == 0);
    CHECK(ava1_data_start(&cfg) == 0);
    TRY(send_tree());
    return tree_whole();
}

static int discard_rc;
static void *discard(void *arg) {
    ava1_job_ref_t r;
    uint8_t in[32], out[200];
    size_t n;
    ava1_w_t w;
    (void)arg;
    memcpy(r.job_id, ID, 16);
    ava1_w_init(&w, in, sizeof in);
    (void)ava1_job_ref_encode(&r, &w);
    SET(discard_rc, ava1_parked_discard(OWNER, in, (uint32_t)w.len, out, sizeof out, &n));
    return NULL;
}

static const char *discard_holds_the_job(void) {
    ava1_job_t *j;
    pthread_t t;
    uint16_t st = 0;
    TRY(offer(TREE, 3, &j));
    send_small(j, 0, 'B', 4000);
    WAIT(j->files_done == 1, 30000);
    ava1_job_put(j);
    restart(); /* on the disk alone, as after a stop */
    WAIT(ava1_data_boot_recovered() && !has_log(), 30000); /* recovery holds the job while it settles its files */
    SET(ava1_parked_test_discard_delay_ms, 1500);
    SET(discard_rc, -1);
    CHECK(pthread_create(&t, NULL, discard, NULL) == 0);
    ava1_platform_sleep_ms(300);
    j = open_job(0, &st); /* its files are about to go */
    (void)pthread_join(t, NULL);
    SET(ava1_parked_test_discard_delay_ms, 0);
    CHECK(GET(discard_rc) == AVA1_STATUS_OK && !there(".ava-part"));
    CHECK(!j && st == AVA1_ERR_BUSY);
    TRY(send_tree());
    return tree_whole();
}

static const char *copy_with_the_smallest_grant(void) {
    char src[300], msg[200];
    ava1_job_copy_t c;
    ava1_job_t *j;
    uint16_t st = 0;
    struct stat a;
    FILE *f;
    snprintf(src, sizeof src, "%s.src", root);
    CHECK((f = fopen(src, "w")) != NULL);
    CHECK(ftruncate(fileno(f), 40 << 20) == 0);
    fclose(f);
    memset(&c, 0, sizeof c);
    memcpy(c.job_id, ID, 16);
    c.src = (const uint8_t *)src;
    c.src_len = (uint16_t)strlen(src);
    c.dest = (const uint8_t *)root;
    c.dest_len = (uint16_t)strlen(root);
    CHECK((j = ava1_copy_open(&c, OWNER, NULL, &st, msg, sizeof msg)) != NULL);
    CHECK(j->credit == 8u << 20);
    WAIT(j->finished, 60000);
    CHECK(j->final_status == AVA1_STATUS_OK);
    ava1_job_put(j);
    CHECK(lstat(root, &a) == 0 && a.st_size == 40 << 20);
    return NULL;
}

static int nothing(void *arg, ava1_op_ctx_t *c, const uint8_t *args, size_t n) {
    (void)arg, (void)c, (void)args, (void)n;
    return AVA1_STATUS_OK;
}

static const char *run_op(uint8_t op, uint8_t id, uint64_t want) {
    ava1_job_run_t r;
    uint8_t in[64], out[1024];
    size_t n = 0;
    ava1_w_t w;
    ava1_job_t *j;
    memset(&r, 0, sizeof r);
    r.job_id[0] = id;
    r.op = op;
    ava1_w_init(&w, in, sizeof in);
    CHECK(ava1_job_run_encode(&r, &w) == 0);
    CHECK(ava1_op_run_rpc(in, (uint32_t)w.len, OWNER, out, sizeof out, &n) == AVA1_STATUS_OK);
    CHECK((j = ava1_job_find(r.job_id)) != NULL);
    WAIT(j->finished, 30000);
    ava1_op_status_delivered(j, 1); /* its end has been read */
    CHECK(ava1_op_keep_job_ms(j) == want);
    ava1_job_put(j);
    return NULL;
}

static const char *once_only_is_kept(void) {
    const char *e;
    CHECK(ava1_op_register(200, nothing, NULL) == 0);
    CHECK(ava1_op_register_ex(201, nothing, NULL, AVA1_OP_ONCE) == 0);
    e = run_op(200, 1, AVA1_OP_GRACE_MS);
    if (!e) e = run_op(201, 2, cfg.park_ms);
    ava1_op_unregister_all();
    return e;
}

/* A game merged into a folder: param.json is in its place, once, and the sweep does not make it again. */
static const char *a_merged_game_leaves_no_held_file(void) {
    (void)mkdir(root, 0755);
    TRY(send_tree());
    WAIT(!has_log(), 30000);
    return tree_whole();
}

static const char *a_game_whose_landing_sync_failed_is_still_released(void) {
    SET(fail_landing_sync, 1);
    TRY(send_tree());
    SET(fail_landing_sync, 0);
    return tree_whole();
}

/* The new manifest is stored and the journal cannot be written: the job fails, it does not go on with new ids in
 * a journal of the old manifest. */
static const char *a_changed_manifest_without_its_journal_fails(void) {
    static const ent_t old[2] = { { "a", 4000, 5 }, { "b", 4000, 5 } };
    static const ent_t now[3] = { { "0", 4000, 5 }, { "a", 4000, 5 }, { "b", 4000, 5 } };
    ava1_job_t *j;
    char d[600], t[700];
    (void)mkdir(root, 0755);
    TRY(offer(old, 2, &j));
    send_small(j, 0, 'A', 4000);
    WAIT(j->files_done == 1, 30000);
    ava1_job_put(j);
    restart();
    ava1_job_dir(cfg.jobs_dir, ID, d, sizeof d);
    snprintf(t, sizeof t, "%s/journal.tmp", d);
    CHECK(mkdir(t, 0755) == 0);
    CHECK((j = open_job(0, NULL)) != NULL);
    manifest(j, now, 3);
    WAIT(GET(n_maps) && GET(n_dones), 30000);
    CHECK(GET(map_status) == AVA1_ERR_IO && GET(done_status) == AVA1_ERR_IO);
    ava1_job_put(j);
    CHECK(rmdir(t) == 0);
    restart();
    TRY(offer(now, 3, &j)); /* and with room again it goes through */
    send_small(j, 0, '0', 4000);
    send_small(j, 1, 'A', 4000);
    send_small(j, 2, 'B', 4000);
    WAIT(GET(n_dones), 30000);
    CHECK(GET(done_status) == AVA1_STATUS_OK);
    ava1_job_put(j);
    CHECK(is_file("0", '0', 4000) && is_file("a", 'A', 4000) && is_file("b", 'B', 4000));
    return NULL;
}

/* Per-file mode: workers wait for a pending slot, a commit waits for a worker, and then the drive is full. */
static const char *a_failed_job_ends_with_its_workers_waiting(void) {
    enum { N = 2000 };
    static char names[N][8];
    static ent_t e[N + 2];
    ava1_job_t *j;
    int i;
    (void)mkdir(root, 0755);
    SET(ava1_data_test_fd_budget, 64);
    for (i = 0; i < N; i++) {
        snprintf(names[i], sizeof names[i], "s%d", i);
        e[i] = (ent_t){ names[i], 100, 5 };
    }
    e[N] = (ent_t){ "big", 262144, 5 };
    e[N + 1] = (ent_t){ "full", 262144, 5 };
    TRY(offer(e, N + 2, &j));
    send_chunk(j, N, 262144);
    WAIT(j->bytes_durable >= 262144, 30000);
    SET(slow_no_space, 1);
    send_chunk(j, N + 1, 262144);
    for (i = 0; i < N; i++) send_small(j, (uint32_t)i, 'x', 100);
    send_root(j, N, 262144);
    WAIT(GET(n_dones), 20000);
    CHECK(GET(done_status) == AVA1_ERR_NO_SPACE);
    ava1_job_put(j);
    return NULL;
}

/* Written or preallocated, in no journal yet, when the node stopped; then gone from the source. */
static const char *files_in_flight_and_then_dropped_are_not_delivered(void) {
    static const ent_t old[3] = { { "a", 4000, 5 }, { "big", 262144, 5 }, { "s", 4000, 5 } };
    ava1_job_t *j;
    TRY(offer(old, 3, &j));
    send_small(j, 0, 'A', 4000);
    WAIT(j->files_done == 1, 30000);
    SET(ava1_apply_hold_batches, 1);
    send_chunk(j, 1, 262144);
    send_small(j, 2, 'S', 4000);
    WAIT(j->bytes_received >= 262144 + 8000, 30000);
    ava1_job_put(j);
    restart();
    SET(ava1_apply_hold_batches, 0);
    TRY(offer(old, 1, &j));
    WAIT(GET(n_dones), 30000);
    CHECK(GET(done_status) == AVA1_STATUS_OK);
    ava1_job_put(j);
    CHECK(is_file("a", 'A', 4000) && !there("/big") && !there("/s"));
    return NULL;
}

static const char *a_folder_that_became_a_file(void) {
    static const ent_t old[3] = { { "x", 0, A_FOLDER }, { "x/y", 4000, 5 }, { "z", 4000, 5 } };
    static const ent_t now[2] = { { "x", 4000, 5 }, { "z", 4000, 5 } };
    ava1_job_t *j;
    TRY(offer(old, 3, &j));
    send_small(j, 1, 'Y', 4000);
    WAIT(j->files_done == 1, 30000);
    ava1_job_put(j);
    restart();
    TRY(offer(now, 2, &j));
    send_small(j, 0, 'X', 4000);
    send_small(j, 1, 'Z', 4000);
    WAIT(GET(n_dones), 30000);
    CHECK(GET(done_status) == AVA1_STATUS_OK);
    ava1_job_put(j);
    CHECK(is_file("x", 'X', 4000) && is_file("z", 'Z', 4000));
    return NULL;
}

static const char *a_log_that_cannot_be_read_now_is_kept(void) {
    char p[600];
    const char *e = merged_unswept();
    if (e) return e;
    ava1_data_stop();
    snprintf(p, sizeof p, "%s/b", root);
    CHECK(truncate(p, 0) == 0); /* lost its pages */
    SET(fail_sweep_of, -2);
    SET(fail_log_read, 1);
    CHECK(ava1_data_start(&cfg) == 0);
    WAIT(ava1_data_boot_recovered(), 30000);
    CHECK(has_log()); /* the only copy of b */
    SET(fail_log_read, 0);
    WAIT(!has_log(), 30000); /* a later recovery reads it */
    CHECK(is_file("b", 'B', 4000) && is_file("c", 'C', 4000));
    return NULL;
}

static int dup_sent, dup_wrote;
/* The batch has synced the file and not journaled it: a duplicate now must leave it alone. */
static void send_duplicate(ava1_job_t *j, int point, uint32_t id) {
    struct stat a, b;
    char p[600];
    (void)id;
    if (point != AVA1_HOOK_BATCH_SYNCED || __atomic_exchange_n(&dup_sent, 1, __ATOMIC_SEQ_CST)) return;
    snprintf(p, sizeof p, "%s/b", root);
    if (stat(p, &a) != 0) abort();
    ava1_platform_sleep_ms(20);
    send_small(j, 0, 'B', 4000);
    ava1_platform_sleep_ms(400);
    if (stat(p, &b) != 0) abort();
#ifdef __APPLE__
    SET(dup_wrote, a.st_ctimespec.tv_sec != b.st_ctimespec.tv_sec || a.st_ctimespec.tv_nsec != b.st_ctimespec.tv_nsec);
#else
    SET(dup_wrote, a.st_ctim.tv_sec != b.st_ctim.tv_sec || a.st_ctim.tv_nsec != b.st_ctim.tv_nsec);
#endif
}

static const char *a_duplicate_does_not_rewrite_a_file_being_synced(void) {
    void (*was)(ava1_job_t *, int, uint32_t) = ava1_apply_hook;
    ava1_job_t *j;
    (void)mkdir(root, 0755);
    TRY(offer(BC, 2, &j));
    SET(dup_sent, 0);
    SET(dup_wrote, 0);
    ava1_apply_hook = send_duplicate;
    send_small(j, 0, 'B', 4000);
    WAIT(j->files_done == 1, 30000);
    ava1_apply_hook = was;
    send_small(j, 1, 'C', 4000);
    WAIT(GET(n_dones), 30000);
    CHECK(GET(done_status) == AVA1_STATUS_OK);
    ava1_job_put(j);
    CHECK(GET(dup_sent) && !GET(dup_wrote));
    return NULL;
}

/* b and c are done and only the log is sure to hold them; the job goes on (d is still to come). */
static const ent_t BCD[3] = { { "b", 4000, 5 }, { "c", 4000, 5 }, { "d", 4000, 5 } };
static const char *a_compaction_without_memory_keeps_the_longer_journal(void) {
    char p[600];
    ava1_job_t *j;
    int rc;
    (void)mkdir(root, 0755);
    TRY(offer(BCD, 3, &j));
    send_small(j, 0, 'B', 4000);
    send_small(j, 1, 'C', 4000);
    WAIT(j->files_done == 2, 30000);
    CHECK(j->unswept_n == 2);
    SET(no_memory_for, AVA1_LOG_ALLOC_COMPACT);
    rc = ava1_apply_compact(j);
    SET(no_memory_for, -1);
    ava1_job_put(j);
    ava1_data_stop();
    snprintf(p, sizeof p, "%s/b", root);
    CHECK(truncate(p, 0) == 0); /* the power cut took its pages */
    restart();
    WAIT(is_file("b", 'B', 4000), 5000); /* made again from the log */
    CHECK(is_file("c", 'C', 4000));
    CHECK(rc != 0);
    return NULL;
}

/* A file nobody would sweep is never called done. */
static const char *a_batch_the_sweep_queue_has_no_room_for_fails(void) {
    ava1_job_t *j;
    (void)mkdir(root, 0755);
    TRY(offer(BC, 2, &j));
    SET(no_memory_for, AVA1_LOG_ALLOC_QUEUE);
    send_small(j, 0, 'B', 4000);
    send_small(j, 1, 'C', 4000);
    WAIT(GET(n_dones), 30000);
    CHECK(GET(done_status) != AVA1_STATUS_OK);
    SET(no_memory_for, -1);
    ava1_job_put(j);
    ava1_data_stop();
    restart();
    counts_reset();
    TRY(offer(BC, 2, &j)); /* and the next run finishes it */
    send_small(j, 0, 'B', 4000);
    send_small(j, 1, 'C', 4000);
    WAIT(GET(n_dones), 30000);
    CHECK(GET(done_status) == AVA1_STATUS_OK && is_file("b", 'B', 4000) && is_file("c", 'C', 4000));
    ava1_job_put(j);
    return NULL;
}

static const char *a_sweep_that_cannot_note_a_folder_is_tried_again(void) {
    ava1_job_t *j;
    (void)mkdir(root, 0755);
    TRY(offer(BC, 2, &j));
    SET(no_memory_for, AVA1_LOG_ALLOC_SWEEP);
    send_small(j, 0, 'B', 4000);
    send_small(j, 1, 'C', 4000);
    WAIT(GET(n_dones), 30000);
    ava1_platform_sleep_ms(500);
    CHECK(j->unswept_n == 2 && has_log()); /* their folder was not synced */
    SET(no_memory_for, -1);
    WAIT(j->settled, 30000);
    CHECK(!has_log() && is_file("b", 'B', 4000) && is_file("c", 'C', 4000));
    ava1_job_put(j);
    return NULL;
}

/* Sweeps hold files while the queue behind them grows past its first size, then fail: all go back. */
#define MANY 700
static const char *files_of_failed_sweeps_keep_their_place(void) {
    static char names[MANY][8];
    static ent_t e[MANY];
    ava1_job_t *j;
    uint32_t i;
    (void)mkdir(root, 0755);
    for (i = 0; i < MANY; i++) {
        snprintf(names[i], sizeof names[i], "f%03u", i);
        e[i].path = names[i];
        e[i].size = 100;
        e[i].mtime = 5;
    }
    TRY(offer(e, MANY, &j));
    SET(sweeps_held, 0);
    SET(hold_sweeps, 1);
    for (i = 0; i < 100; i++) send_small(j, i, (char)('A' + i % 26), 100);
    WAIT(GET(sweeps_held), 30000);
    for (; i < MANY - 1; i++) send_small(j, i, (char)('A' + i % 26), 100);
    WAIT(j->files_done == MANY - 1, 30000);
    CHECK(j->unswept_n == MANY - 1 && j->usw_held && j->usw_cap > 256);
    SET(hold_sweeps, 0);
    send_small(j, i, (char)('A' + i % 26), 100);
    WAIT(GET(n_dones), 30000);
    CHECK(GET(done_status) == AVA1_STATUS_OK);
    WAIT(j->settled, 30000);
    CHECK(!j->usw_n && !j->unswept_n && !j->usw_held && !has_log());
    for (i = 0; i < MANY; i++) CHECK(is_file(names[i], (char)('A' + i % 26), 100));
    ava1_job_put(j);
    return NULL;
}

/* TREE with b changed and a file more. */
static const ent_t TREE2[4] = { { "b", 4000, 6 }, { "n", 4000, 5 }, { "sce_sys/param.json", 4000, 5 }, { "z", 262144, 5 } };

/* The journal of the job cannot be written, or can again. */
static int journal_blocked(int on) {
    char d[600], t[700];
    ava1_job_dir(cfg.jobs_dir, ID, d, sizeof d);
    snprintf(t, sizeof t, "%s/journal.tmp", d);
    return on ? mkdir(t, 0755) : rmdir(t);
}

/* `e` is offered, and stored, but its journal cannot be written: on the drive as after a power cut between the two. */
static const char *offer_without_journal(const ent_t *e, uint32_t n) {
    ava1_job_t *j;
    counts_reset();
    CHECK(journal_blocked(1) == 0);
    CHECK((j = open_job(0, NULL)) != NULL);
    manifest(j, e, n);
    WAIT(GET(n_maps) && GET(n_dones), 30000);
    CHECK(GET(map_status) == AVA1_ERR_IO && GET(done_status) == AVA1_ERR_IO);
    ava1_job_put(j);
    CHECK(journal_blocked(0) == 0);
    return NULL;
}

/* TREE2 goes into the folder that is there: nothing is staged beside it. */
static const char *send_tree2(void) {
    ava1_job_t *j;
    TRY(offer(TREE2, 4, &j));
    CHECK(!there(".ava-part"));
    send_small(j, 0, 'b', 4000);
    send_small(j, 1, 'N', 4000);
    send_small(j, 2, 'P', 4000);
    send_root(j, 3, 262144);
    send_chunk(j, 3, 262144);
    WAIT(GET(n_dones), 30000);
    CHECK(GET(done_status) == AVA1_STATUS_OK);
    ava1_job_put(j);
    CHECK(is_file("b", 'b', 4000) && is_file("n", 'N', 4000) && is_file("sce_sys/param.json", 'P', 4000));
    CHECK(there("/z") && there("/own") && !there(".ava-part") && !there("/z.ava-part"));
    return NULL;
}

/* A file of the user's own in the finished folder: it stays. */
static const char *own_file(void) {
    char p[600];
    FILE *f;
    snprintf(p, sizeof p, "%s/own", root);
    CHECK((f = fopen(p, "w")) != NULL);
    fclose(f);
    return NULL;
}

/* A finished folder is sent again with changes and the journal cannot be written at that moment. Every later
 * run once staged the whole folder again and ended ERR_EXISTS, for good. */
static const char *a_finished_folder_whose_change_was_not_journaled(void) {
    TRY(send_tree());
    TRY(own_file());
    restart();
    TRY(offer_without_journal(TREE2, 4));
    TRY(send_tree2());
    restart(); /* and it is a finished job like any other */
    TRY(offer_without_journal(TREE, 3));
    restart(); /* the same, with the node started again in between */
    return send_tree2();
}

/* The same without a stored manifest (it cannot be read, or memory ran out loading it). */
static const char *a_finished_folder_whose_manifest_is_gone(void) {
    char d[600], p[700];
    TRY(send_tree());
    TRY(own_file());
    ava1_data_stop();
    ava1_job_dir(cfg.jobs_dir, ID, d, sizeof d);
    snprintf(p, sizeof p, "%s/manifest", d);
    CHECK(unlink(p) == 0);
    restart();
    return send_tree2();
}

/* An unfinished folder that has to start over stays staged, and nothing of the earlier runs is delivered with it. */
static const char *a_staged_folder_that_starts_over_leaves_nothing_behind(void) {
    static const ent_t first[3] = { { "a", 4000, 5 }, { "b", 4000, 5 }, { "c", 4000, 5 } };
    static const ent_t second[3] = { { "a", 4000, 5 }, { "b", 4000, 5 }, { "e", 4000, 5 } };
    static const ent_t third[2] = { { "b", 4000, 5 }, { "e", 4000, 5 } };
    ava1_job_t *j;
    TRY(offer(first, 3, &j));
    send_small(j, 0, 'A', 4000);
    send_small(j, 1, 'B', 4000);
    WAIT(j->files_done == 2, 30000);
    ava1_job_put(j);
    restart();
    TRY(offer_without_journal(second, 3));
    restart();
    TRY(offer(third, 2, &j));
    CHECK(there(".ava-part") && !there("/b") && !j->files_done);
    send_small(j, 0, 'b', 4000);
    send_small(j, 1, 'E', 4000);
    WAIT(GET(n_dones), 30000);
    CHECK(GET(done_status) == AVA1_STATUS_OK);
    ava1_job_put(j);
    CHECK(is_file("b", 'b', 4000) && is_file("e", 'E', 4000) && !there(".ava-part"));
    CHECK(!there("/a"));
    return NULL;
}

/* A folder that could not take its place (something was in the way) and is then sent with changes goes into
 * that place, and the copy that waited beside it does not stay for good. */
static const char *a_refused_folder_sent_with_changes_leaves_no_copy(void) {
    ava1_job_t *j;
    TRY(offer(TREE, 3, &j));
    TRY(own_file());
    send_small(j, 0, 'B', 4000);
    send_small(j, 1, 'P', 4000);
    send_root(j, 2, 262144);
    send_chunk(j, 2, 262144);
    WAIT(GET(n_dones), 30000);
    CHECK(GET(done_status) == AVA1_ERR_EXISTS && there(".ava-part"));
    ava1_job_put(j);
    restart();
    return send_tree2();
}

const char *ava1_test_recv_case(int n, const char *base) {
    static const char *(*const cases[])(void) = {
        recovery_keeps_the_log,
        failed_recovery_refuses_the_open,
        manifest_change_with_every_descriptor_taken,
        manifest_change_while_a_write_fails,
        a_settled_merge_is_not_parked,
        a_root_of_the_old_session_does_not_block_the_new,
        an_edited_file_is_not_written_over,
        deleted_from_a_merge,
        deleted_then_again,
        deleted_whole,
        deleted_while_listed,
        changed_after_the_end,
        part_deleted_midway,
        discard_holds_the_job,
        copy_with_the_smallest_grant,
        once_only_is_kept,
        a_merged_game_leaves_no_held_file,
        a_game_whose_landing_sync_failed_is_still_released,
        a_changed_manifest_without_its_journal_fails,
        a_failed_job_ends_with_its_workers_waiting,
        files_in_flight_and_then_dropped_are_not_delivered,
        a_folder_that_became_a_file,
        a_log_that_cannot_be_read_now_is_kept,
        a_duplicate_does_not_rewrite_a_file_being_synced,
        a_compaction_without_memory_keeps_the_longer_journal,
        a_batch_the_sweep_queue_has_no_room_for_fails,
        a_sweep_that_cannot_note_a_folder_is_tried_again,
        files_of_failed_sweeps_keep_their_place,
        a_finished_folder_whose_change_was_not_journaled,
        a_finished_folder_whose_manifest_is_gone,
        a_staged_folder_that_starts_over_leaves_nothing_behind,
        a_refused_folder_sent_with_changes_leaves_no_copy,
    };
    int (*was)(ava1_job_t *, int, uint32_t) = ava1_apply_fault;
    const char *r;
    ID[3] = (uint8_t)(n + 1);
    memset(&cfg, 0, sizeof cfg);
    snprintf(cfg.jobs_dir, sizeof cfg.jobs_dir, "%s/jobs", base);
    snprintf(root, sizeof root, "%s/dst", base);
    (void)mkdir(cfg.jobs_dir, 0755);
    cfg.may_write = yes;
    cfg.may_read = may_read;
    cfg.same_device = same;
    cfg.sweep_age_ms = n == 3 ? 600000 : 60000;
    if (n == 4 || (n >= 7 && n <= 13) || n == 27) cfg.sweep_age_ms = 0;
    if (n == 14) cfg.budget = 8u << 20;
    if (n == 15) cfg.park_ms = 300000;
    if (n == 19 || n == 23) cfg.log_small = AVA1_LOG_SMALL_OFF;
    cfg.recover_every_ms = 1000;
    if (n == 1) cfg.recover_every_ms = 600000; /* only the boot pass and the JobOpen recover */
    SET(fail_sweep_of, -2);
    SET(slow_no_space, 0);
    SET(fail_landing_sync, 0);
    SET(fail_log_read, 0);
    SET(no_memory_for, -1);
    SET(hold_sweeps, 0);
    SET(ava1_apply_hold_batches, 0);
    counts_reset();
    ava1_apply_fault = fault;
    if (ava1_data_start(&cfg) != 0) return "the data layer did not start";
    r = cases[n]();
    SET(fail_sweep_of, -2);
    SET(slow_no_space, 0);
    SET(fail_landing_sync, 0);
    SET(fail_log_read, 0);
    SET(no_memory_for, -1);
    SET(hold_sweeps, 0);
    SET(ava1_apply_hold_batches, 0);
    ava1_data_stop();
    SET(ava1_data_test_fd_budget, 0);
    ava1_apply_fault = was;
    return r;
}
