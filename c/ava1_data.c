#include "ava1_data.h"

#include <errno.h>
#include <stdarg.h>
#include <fcntl.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <unistd.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "ava1_apply.h"
#include "ava1_copy.h"
#include "ava1_op.h"
#include "ava1_parked.h"
#include "ava1_events.h"
#include "ava1_frame.h"
#include "ava1_job.h"
#include "ava1_platform.h"
#include "ava1_recv.h"
#include "ava1_send.h"
#include "ava1_thread.h"

#define IN_MAX (32u << 20)       /* control bytes one job's inbox holds */
#define OPEN_CTL_MAX (16u << 20) /* control bytes queued behind one JobOpen still opening */

uint32_t ava1_data_test_open_delay_ms;
uint32_t ava1_data_test_open_work_delay_ms;
uint32_t ava1_data_test_map_delay_ms;
uint32_t ava1_data_test_ack_delay_ms;
uint32_t ava1_data_test_attach_delay_ms;
int ava1_data_test_ack_fail;
int ava1_data_test_feeder_fail;
uint32_t ava1_data_test_feed_delay_ms;
uint32_t ava1_data_test_ctl_delay_ms;
uint32_t ava1_data_test_feed_check_delay_ms, ava1_data_test_reprep_delay_ms, ava1_data_test_remap_delay_ms;
int ava1_data_test_reserve_fail;
int ava1_data_test_lane_alloc_fail;
int ava1_data_test_fb_force;

/* Tests only: the slow work behind a JobOpen waits this long, so a test can land a
 * pipelined cap refusal inside the open's window (between the two refusal checks). */
void ava1_test_set_open_work_delay_ms(uint32_t ms) { ava1_data_test_open_work_delay_ms = ms; }

static struct {
    ava1_data_cfg_t cfg;
    pthread_mutex_t mu;
    pthread_cond_t cv;
    uint64_t budget_used;
    uint64_t admitted; /* lane bytes between their header and on_lane */
    int bg;            /* ava1_data_spawn threads running */
    int fb;            /* Received waiting-sends spawned (bounded, see RECV_FB_MAX) */
    _Atomic int running;
    pthread_t house, recover;
    int boot_recovered; /* the start-time recovery pass has run (recover_main) */
} D = { .mu = PTHREAD_MUTEX_INITIALIZER, .cv = PTHREAD_COND_INITIALIZER };

const ava1_data_cfg_t *ava1_data_cfg(void) { return &D.cfg; }

uint64_t ava1_budget_take(uint64_t want, uint64_t min) {
    uint64_t g;
    pthread_mutex_lock(&D.mu);
    g = D.cfg.budget > D.budget_used ? D.cfg.budget - D.budget_used : 0;
    if (g > want) g = want;
    if (g < min) g = 0;
    D.budget_used += g;
    pthread_mutex_unlock(&D.mu);
    return g;
}

void ava1_budget_give(uint64_t n) {
    pthread_mutex_lock(&D.mu);
    D.budget_used -= n < D.budget_used ? n : D.budget_used;
    pthread_mutex_unlock(&D.mu);
}

typedef struct {
    void *(*fn)(void *);
    void *arg;
} bg_t;

static void *bg_main(void *p) {
    bg_t b = *(bg_t *)p;
    free(p);
    b.fn(b.arg);
    pthread_mutex_lock(&D.mu);
    D.bg--;
    pthread_cond_broadcast(&D.cv);
    pthread_mutex_unlock(&D.mu);
    return NULL;
}

int ava1_data_spawn(void *(*fn)(void *), void *arg) {
    bg_t *b = malloc(sizeof *b);
    if (!b) return -1;
    b->fn = fn;
    b->arg = arg;
    pthread_mutex_lock(&D.mu);
    D.bg++;
    pthread_mutex_unlock(&D.mu);
    if (ava1_thread_start(bg_main, b, NULL) != 0) {
        free(b);
        pthread_mutex_lock(&D.mu);
        D.bg--;
        pthread_cond_broadcast(&D.cv);
        pthread_mutex_unlock(&D.mu);
        return -1;
    }
    return 0;
}

static uint64_t g_unswept_total;
void ava1_unswept_add(int64_t delta) {
    if (delta >= 0) {
        __atomic_add_fetch(&g_unswept_total, (uint64_t)delta, __ATOMIC_RELAXED);
    } else { /* never below zero, whatever the order the claims and releases land in */
        uint64_t cur = __atomic_load_n(&g_unswept_total, __ATOMIC_RELAXED), sub = (uint64_t)(-delta), want;
        do {
            want = cur >= sub ? cur - sub : 0;
        } while (!__atomic_compare_exchange_n(&g_unswept_total, &cur, want, 0, __ATOMIC_RELAXED, __ATOMIC_RELAXED));
    }
}
uint64_t ava1_unswept_total(void) { return __atomic_load_n(&g_unswept_total, __ATOMIC_RELAXED); }

/* 1 once the start-time recovery pass (recover_main) has run; a JobOpen for a job with a log is BUSY before. */
int ava1_data_boot_recovered(void) { return __atomic_load_n(&D.boot_recovered, __ATOMIC_SEQ_CST); }

int ava1_data_running(void) { return D.running; }

uint64_t ava1_data_arriving(ava1_job_t *j, uint64_t *frames) {
    uint8_t sid[16];
    pthread_mutex_lock(&j->cmu);
    memcpy(sid, j->sid, 16);
    pthread_mutex_unlock(&j->cmu);
    return ava1_server_data_rx(sid, frames);
}

unsigned ava1_house_ticks;

/* A job thread that is busy for long (it reads a big file that is there already, removes a tree, makes thousands of folders)
 * says nothing meanwhile, and a sender that hears nothing for ten minutes gives up (SPEC.md §11.7). So this thread says that
 * the job goes on, as long as it does: work that hangs on a dead drive stays as silent as it is. */
#define BEAT_MS 250u /* SPEC.md §16.9 */

typedef struct {
    uint8_t id[AVA1_MAX_JOBS][16];
    uint64_t now;
    int n;
} beats_t;

static void beat_each(ava1_job_t *j, void *ctx) {
    beats_t *b = ctx;
    const uint64_t last = __atomic_load_n(&j->status_ms, __ATOMIC_RELAXED), work = __atomic_load_n(&j->work, __ATOMIC_RELAXED);
    if (j->kind != AVA1_JOB_UPLOAD || !j->attached || j->finished || j->stopping || !last || b->now < last + BEAT_MS || work == j->work_told)
        return;
    j->work_told = work;
    memcpy(b->id[b->n++], j->id, 16);
}

static void beat_jobs(void) {
    beats_t b;
    int i;
    b.n = 0;
    b.now = ava1_mono_ms();
    ava1_job_foreach(beat_each, &b);
    for (i = 0; i < b.n; i++) {
        uint8_t body[256], sid[16];
        ava1_job_t *j = ava1_job_find(b.id[i]);
        size_t n;
        if (!j) continue;
        pthread_mutex_lock(&j->cmu);
        memcpy(sid, j->sid, 16);
        pthread_mutex_unlock(&j->cmu);
        if ((n = ava1_apply_status_try(j, body, sizeof body)) != 0) { /* never waits: neither for the job nor for its peer */
            __atomic_store_n(&j->status_ms, b.now, __ATOMIC_RELAXED);
            (void)ava1_server_post(sid, 0, AVA1_TYPE_STATUS, AVA1_FLAG_IGNORABLE, 0, body, n);
        }
        ava1_job_put_nowait(j);
    }
}

static void *house_main(void *arg) {
    (void)arg;
    while (D.running) {
        __atomic_add_fetch(&ava1_house_ticks, 1, __ATOMIC_RELAXED);
        ava1_job_reap(ava1_mono_ms());
        beat_jobs();
        ava1_send_forget_walks(0);
        ava1_platform_sleep_ms(100);
    }
    return NULL;
}

/* A reaped settling job, or one a crash left, has its log recovered here: the only copy of its files must
 * never wait for the next helper start. A thread of its own, so a slow recovery (a sweep that keeps failing,
 * a large log) never delays the reaper. */
static void *recover_main(void *arg) {
    uint64_t last;
    (void)arg;
    /* A helper that died (or was stopped) with files not yet durable in place finishes them now: the
     * start's pass, here and not on the thread that starts the listeners (a large log made the main
     * thread, and with it the legacy ports and AVA1, wait). A JobOpen does not wait for it: the job settles its
     * own log then. */
    if (D.cfg.jobs_dir[0]) (void)ava1_recv_recover_pass(D.cfg.jobs_dir, D.cfg.recover_max);
    __atomic_store_n(&D.boot_recovered, 1, __ATOMIC_SEQ_CST);
    last = ava1_mono_ms();
    while (D.running) {
        uint64_t now = ava1_mono_ms();
        if (D.cfg.jobs_dir[0] && now - last >= D.cfg.recover_every_ms) {
            (void)ava1_recv_recover_pass(D.cfg.jobs_dir, D.cfg.recover_max);
            last = ava1_mono_ms();
        }
        ava1_platform_sleep_ms(50);
    }
    return NULL;
}

uint32_t ava1_data_test_fd_budget;
uint32_t ava1_data_test_cal_peak;
uint32_t ava1_data_test_fd_probes;
static uint32_t g_fd_budget = 512 - 128;
static uint32_t g_fd_set; /* cfg.fd_limit's budget; 0 = g_fd_budget */
static uint32_t g_pend_open, g_pend_peak;
static int g_fd_logged;

/* RLIMIT_NOFILE is not always the real ceiling (a console's kernel tables can stop
 * earlier): open /dev/null until something refuses. Returns how many opened. */
#define FD_PROBE_MAX 4096
static uint32_t fd_probe(int *stop_errno) {
    int *fds = malloc(FD_PROBE_MAX * sizeof *fds);
    uint32_t n = 0;
    ava1_data_test_fd_probes++;
    *stop_errno = 0;
    if (!fds) { *stop_errno = ENOMEM; return 0; }
    while (n < FD_PROBE_MAX) {
        int fd = open("/dev/null", O_RDONLY);
        if (fd < 0) { *stop_errno = errno; break; }
        fds[n++] = fd;
    }
    {
        uint32_t i;
        for (i = 0; i < n; i++) close(fds[i]);
    }
    free(fds);
    return n;
}

static int g_fd_probed;

static uint32_t fd_share(uint64_t limit) { return limit > 144 ? (uint32_t)(limit - 128) : 16; }

static void fd_limit_init(void) {
    struct rlimit rl;
    /* Once per process: the probe below opens descriptors until the kernel refuses, and any other thread
     * opening or accepting in that window fails. ava1_fd_limits_probe() runs it early, before the listeners
     * have threads; a later data-layer start reuses the answer. */
    if (g_fd_probed) return;
    g_fd_probed = 1;
    uint64_t soft = 512;
    int have = getrlimit(RLIMIT_NOFILE, &rl) == 0;
    if (have) {
        rlim_t hard = rl.rlim_max, want = rl.rlim_cur;
        if (!g_fd_logged)
            fprintf(stderr, "[ava1] RLIMIT_NOFILE soft=%llu hard=%llu\n", (unsigned long long)rl.rlim_cur,
                    (unsigned long long)rl.rlim_max);
        {
            struct rlimit up = rl;
            up.rlim_cur = hard > 65536 ? 65536 : hard;
            if (up.rlim_cur > rl.rlim_cur) {
                int ok = setrlimit(RLIMIT_NOFILE, &up) == 0;
                if (ok) want = up.rlim_cur;
                if (!g_fd_logged)
                    fprintf(stderr, "[ava1] raising RLIMIT_NOFILE soft to %llu: %s\n", (unsigned long long)up.rlim_cur,
                            ok ? "ok" : strerror(errno));
            }
        }
        if (getrlimit(RLIMIT_NOFILE, &rl) == 0) want = rl.rlim_cur;
        soft = want == RLIM_INFINITY || want > 1000000 ? 1000000 : (uint64_t)want;
    } else if (!g_fd_logged) {
        fprintf(stderr, "[ava1] getrlimit(RLIMIT_NOFILE) failed: %s; assuming 512\n", strerror(errno));
    }
    g_fd_budget = fd_share(soft);
    {
        int e;
        uint32_t got = fd_probe(&e);
        uint32_t cap = fd_share(got);
        if (!g_fd_logged)
            fprintf(stderr, "[ava1] fd probe: %u opened, stopped by %s%s\n", got, e ? strerror(e) : "the probe bound",
                    e ? "" : " (4096)");
        if (e && cap < g_fd_budget) g_fd_budget = cap;
        else if (!e && got == FD_PROBE_MAX && g_fd_budget > FD_PROBE_MAX - 128) g_fd_budget = FD_PROBE_MAX - 128;
    }
    if (!g_fd_logged) fprintf(stderr, "[ava1] open-file budget %u\n", g_fd_budget);
    g_fd_logged = 1;
}

void ava1_fd_limits_probe(void) { fd_limit_init(); }

uint32_t ava1_fd_budget(void) {
    uint32_t t = __atomic_load_n(&ava1_data_test_fd_budget, __ATOMIC_SEQ_CST);
    return t ? t : g_fd_set ? g_fd_set : g_fd_budget;
}

uint32_t ava1_pend_share(void) {
    uint32_t s = ava1_fd_budget() / 2;
    return s < 4 ? 4 : s;
}

int ava1_pend_full(void) { return __atomic_load_n(&g_pend_open, __ATOMIC_SEQ_CST) >= ava1_pend_share(); }

int ava1_pend_reserve(int (*stopping)(void *), void (*idle)(void *), void *arg) {
    for (;;) {
        uint32_t cur = __atomic_load_n(&g_pend_open, __ATOMIC_SEQ_CST);
        while (cur < ava1_pend_share()) {
            if (__atomic_compare_exchange_n(&g_pend_open, &cur, cur + 1, 0, __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST)) {
                uint32_t pk = __atomic_load_n(&g_pend_peak, __ATOMIC_SEQ_CST);
                while (cur + 1 > pk &&
                       !__atomic_compare_exchange_n(&g_pend_peak, &pk, cur + 1, 0, __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST)) {}
                return 1;
            }
        }
        if (stopping && stopping(arg)) return 0;
        if (idle) idle(arg);
        else ava1_platform_sleep_ms(2);
    }
}

void ava1_pend_release(uint32_t n) {
    uint32_t cur = __atomic_load_n(&g_pend_open, __ATOMIC_SEQ_CST);
    while (n) {
        uint32_t take = cur < n ? cur : n;
        if (__atomic_compare_exchange_n(&g_pend_open, &cur, cur - take, 0, __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST)) break;
    }
}

/* Descriptors held by large files (each open one holds a part file and, from two groups up, an
 * outboard) until the file commits. They used to be uncapped: a first group that spanned thousands
 * of files kept two descriptors per file and used the whole table (about 600 on the console), so
 * every accept() and open() failed. A quarter of the budget, all jobs
 * together; the pending small files take half, and the rest covers the writers' transient dups,
 * the journals, the pack logs and the sockets. */
static uint32_t g_lf_open, g_lf_peak;

uint32_t ava1_lf_share(void) {
    uint32_t s = ava1_fd_budget() / 4;
    return s < 8 ? 8 : s;
}

uint32_t ava1_lf_job_share(void) {
    uint32_t s = ava1_lf_share() / 2;
    return s < 4 ? 4 : s;
}

int ava1_lf_try_reserve(uint32_t n) {
    uint32_t cur = __atomic_load_n(&g_lf_open, __ATOMIC_SEQ_CST);
    while (cur + n <= ava1_lf_share()) {
        if (__atomic_compare_exchange_n(&g_lf_open, &cur, cur + n, 0, __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST)) {
            uint32_t pk = __atomic_load_n(&g_lf_peak, __ATOMIC_SEQ_CST);
            while (cur + n > pk &&
                   !__atomic_compare_exchange_n(&g_lf_peak, &pk, cur + n, 0, __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST)) {}
            return 1;
        }
    }
    return 0;
}

/* A reserve that cannot refuse (a commit's reopen): counted, so the peak shows an overshoot. */
void ava1_lf_force_reserve(uint32_t n) {
    uint32_t now = __atomic_add_fetch(&g_lf_open, n, __ATOMIC_SEQ_CST);
    uint32_t pk = __atomic_load_n(&g_lf_peak, __ATOMIC_SEQ_CST);
    while (now > pk && !__atomic_compare_exchange_n(&g_lf_peak, &pk, now, 0, __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST)) {}
}

void ava1_lf_release(uint32_t n) {
    uint32_t cur = __atomic_load_n(&g_lf_open, __ATOMIC_SEQ_CST);
    while (n) {
        uint32_t take = cur < n ? cur : n;
        if (__atomic_compare_exchange_n(&g_lf_open, &cur, cur - take, 0, __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST)) break;
    }
}

uint32_t ava1_lf_peak(void) { return __atomic_load_n(&g_lf_peak, __ATOMIC_SEQ_CST); }
void ava1_lf_peak_reset(void) { __atomic_store_n(&g_lf_peak, __atomic_load_n(&g_lf_open, __ATOMIC_SEQ_CST), __ATOMIC_SEQ_CST); }

/* Pending-fd reservations held right now (tests: a failed batch must give every one back). */
uint32_t ava1_pend_in_use(void) { return __atomic_load_n(&g_pend_open, __ATOMIC_SEQ_CST); }

uint32_t ava1_pend_peak(void) { return __atomic_load_n(&g_pend_peak, __ATOMIC_SEQ_CST); }
void ava1_pend_peak_reset(void) { __atomic_store_n(&g_pend_peak, __atomic_load_n(&g_pend_open, __ATOMIC_SEQ_CST), __ATOMIC_SEQ_CST); }

void ava1_rpc_msg(uint8_t *out, size_t cap, size_t *out_len, const char *fmt, ...) {
    va_list ap;
    int n;
    *out_len = 0;
    if (!cap) return;
    va_start(ap, fmt);
    n = vsnprintf((char *)out, cap, fmt, ap);
    va_end(ap);
    if (n < 0) return;
    ava1_text_clean((char *)out);
    *out_len = (size_t)n >= cap ? cap - 1 : (size_t)n;
}

int ava1_rpc_text(uint8_t *out, size_t cap, size_t *out_len, const char *fmt, ...) {
    static const char cause[] = "reply truncated";
    va_list ap;
    int n;
    *out_len = 0;
    if (!cap) return AVA1_ERR_INTERNAL;
    va_start(ap, fmt);
    n = vsnprintf((char *)out, cap, fmt, ap);
    va_end(ap);
    if (n < 0 || (size_t)n >= cap) {
        size_t c = sizeof cause - 1 < cap ? sizeof cause - 1 : cap;
        memcpy(out, cause, c);
        *out_len = c;
        return AVA1_ERR_INTERNAL;
    }
    *out_len = (size_t)n;
    return AVA1_STATUS_OK;
}

const char *ava1_log_small_flag_path = AVA1_LOG_SMALL_OFF_FLAG;
int ava1_data_log_small_flagged(void) {
    return ava1_log_small_flag_path != NULL && access(ava1_log_small_flag_path, F_OK) == 0;
}
int ava1_data_log_small(void) { return D.cfg.log_small != AVA1_LOG_SMALL_OFF && !ava1_data_log_small_flagged(); }

int ava1_data_start(const ava1_data_cfg_t *cfg) {
    if (D.running) return -EBUSY; /* one housekeeping thread; a second start changes nothing */
    D.cfg = *cfg;
    if (!D.cfg.budget) D.cfg.budget = 96u << 20;
    ava1_frame_pool_set_budget(D.cfg.budget); /* idle pool memory never exceeds the admit budget */
    if (!D.cfg.workers_start) D.cfg.workers_start = 4;
    if (!D.cfg.workers_min) D.cfg.workers_min = 2;
    if (!D.cfg.workers_max) D.cfg.workers_max = 16;
    /* job->workers[] holds 16; min <= start <= max */
    if (D.cfg.workers_max > 16) D.cfg.workers_max = 16;
    if (D.cfg.workers_min > D.cfg.workers_max) D.cfg.workers_min = D.cfg.workers_max;
    if (D.cfg.workers_start > D.cfg.workers_max) D.cfg.workers_start = D.cfg.workers_max;
    if (D.cfg.workers_start < D.cfg.workers_min) D.cfg.workers_start = D.cfg.workers_min;
    if (!D.cfg.cutoff) D.cfg.cutoff = 256u << 10;
    if (!D.cfg.pack_segment) D.cfg.pack_segment = AVA1_PACK_SEGMENT;
    if (!D.cfg.unswept_max) D.cfg.unswept_max = AVA1_UNSWEPT_MAX;
    if (!D.cfg.sweep_age_ms) D.cfg.sweep_age_ms = AVA1_SWEEP_AGE_MS;
    if (!D.cfg.unswept_total) D.cfg.unswept_total = AVA1_UNSWEPT_TOTAL;
    if (!D.cfg.recover_every_ms) D.cfg.recover_every_ms = 10000u;
    if (!D.cfg.recover_max) D.cfg.recover_max = 4u;
    /* What the time before this start still holds is given back later, by the job or the reader that holds it: counted
     * anew from zero, the counts would go below zero then, and every frame after that be refused. With no job left
     * there is nothing to come. (A reader gives back what it admitted in any case.) */
    if (ava1_job_none()) {
        D.budget_used = 0;
        __atomic_store_n(&g_pend_open, 0, __ATOMIC_SEQ_CST);
    }
    g_fd_set = D.cfg.fd_limit ? fd_share(D.cfg.fd_limit) : 0;
    if (!g_fd_set) fd_limit_init();
    __atomic_store_n(&ava1_data_test_fd_budget, 0, __ATOMIC_SEQ_CST);
    __atomic_store_n(&g_unswept_total, 0, __ATOMIC_RELAXED); /* a new data layer holds no job's log bytes */
    ava1_data_test_open_delay_ms = ava1_data_test_map_delay_ms = ava1_data_test_feed_delay_ms = ava1_data_test_ctl_delay_ms = 0;
    ava1_data_test_feed_check_delay_ms = ava1_data_test_reprep_delay_ms = ava1_data_test_remap_delay_ms = 0;
    ava1_data_test_open_work_delay_ms = ava1_data_test_ack_delay_ms = ava1_data_test_attach_delay_ms = 0;
    ava1_data_test_ack_fail = ava1_data_test_feeder_fail = 0;
    ava1_data_test_reserve_fail = ava1_data_test_lane_alloc_fail = ava1_data_test_fb_force = 0;
    __atomic_store_n(&D.boot_recovered, D.cfg.jobs_dir[0] ? 0 : 1, __ATOMIC_SEQ_CST);
    D.running = 1;
    if (ava1_thread_start(house_main, NULL, &D.house) != 0) {
        D.running = 0;
        return -EAGAIN;
    }
    if (ava1_thread_start(recover_main, NULL, &D.recover) != 0) {
        D.running = 0;
        pthread_join(D.house, NULL);
        return -EAGAIN;
    }
    return 0;
}

static void flush_one(ava1_job_t *j, void *ctx) {
    uint32_t k;
    (void)ctx;
    if (j->jnl.fd >= 0) (void)fsync(j->jnl.fd);
    if (pthread_mutex_trylock(&j->mu) == 0) { /* psegs may be reallocated under it */
        for (k = 0; k < j->npsegs; k++)
            if (j->psegs[k].fd >= 0 && !j->psegs[k].removed) (void)fsync(j->psegs[k].fd);
        pthread_mutex_unlock(&j->mu);
    }
}

void ava1_data_flush_for_exit(void) { ava1_job_foreach(flush_one, NULL); }

void ava1_data_stop(void) {
    if (!D.running) return;
    D.running = 0;
    pthread_mutex_lock(&D.mu); /* JobOpens in progress, last puts: they end on their own */
    while (D.bg) pthread_cond_wait(&D.cv, &D.mu);
    pthread_mutex_unlock(&D.mu);
    pthread_join(D.house, NULL);
    pthread_join(D.recover, NULL);
    pthread_mutex_lock(&D.mu); /* what the last reap let go of */
    while (D.bg) pthread_cond_wait(&D.cv, &D.mu);
    pthread_mutex_unlock(&D.mu);
    ava1_job_free_all();
    ava1_send_forget_hashes();
    ava1_send_forget_walks(1);
    ava1_apply_rb_keep_clear(); /* a restart reads everything back again */
}

/* ---- messages ---------------------------------------------------------------------- */

/* For hooks (reader threads): queued on the connection, never waiting for the socket. */
static void post_error(const uint8_t sid[16], uint16_t lane, uint16_t code, const char *msg) {
    ava1_error_t e;
    uint8_t b[256];
    ava1_w_t w;
    memset(&e, 0, sizeof e);
    e.code = code;
    e.message = (const uint8_t *)msg;
    e.message_len = (uint16_t)strlen(msg);
    ava1_w_init(&w, b, sizeof b);
    if (ava1_error_encode(&e, &w) == 0) (void)ava1_server_post(sid, lane, AVA1_TYPE_ERROR, 0, 0, b, w.len);
}

static void post_unknown_map(const uint8_t sid[16], const uint8_t job[16]) {
    static const char why[] = "no such job here: open it";
    ava1_job_map_t m;
    uint8_t b[128];
    ava1_w_t w;
    memset(&m, 0, sizeof m);
    memcpy(m.job_id, job, 16);
    m.status = AVA1_ERR_UNKNOWN_JOB;
    m.last = 1;
    m.has_message = 1;
    m.message = (const uint8_t *)why;
    m.message_len = (uint16_t)(sizeof why - 1);
    ava1_w_init(&w, b, sizeof b);
    if (ava1_job_map_encode(&m, &w) == 0) (void)ava1_server_post(sid, 0, AVA1_TYPE_JOB_MAP, 0, 0, b, w.len);
}

/* Received goes out the moment a lane frame is in memory (SPEC.md §12.3), so it cannot
 * wait for a job thread. A burst of tiny frames could otherwise fill the connection's
 * bounded post queue (which closes the connection when full), so once the queue runs low
 * the ack is handed to a short-lived thread that waits for the socket instead — the
 * queue's writer and that thread serialise on the connection's writer lock. */
#define RECV_POST_FLOOR 8 /* free post-queue entries below which a Received waits */
#define RECV_FB_MAX 32    /* such waiting sends in flight, all sessions together */
#define RECV_FB_POLL_MS 10   /* one sleep of a capped spawn's slot wait */
#define RECV_FB_WAIT_MS 1000 /* a capped spawn waits this long for a slot before posting */

typedef struct {
    uint8_t sid[16];
    size_t len;
    uint8_t body[];
} recv_send_t;

static void *recv_send_main(void *arg) {
    recv_send_t *r = arg;
    (void)ava1_server_send(r->sid, 0, AVA1_TYPE_RECEIVED, 0, 0, r->body, r->len);
    pthread_mutex_lock(&D.mu);
    D.fb--;
    pthread_mutex_unlock(&D.mu);
    free(r);
    return NULL;
}

/* The waiting send for one Received, on a spawned thread. 0, or -1 when the spawn failed
 * (the caller posts instead). When every waiting-send slot is busy the caller waits a
 * bounded moment for one to free up: the post queue must not take the overflow, or a few
 * milliseconds of peer slowness fill it and break the connection. The wait is monotonic
 * (a settimeofday jump must not stretch or cut it short) and never touches the wall
 * clock. */
static int recv_send_spawn(const uint8_t sid[16], const uint8_t *body, size_t len) {
    recv_send_t *r;
    r = malloc(sizeof *r + len);
    if (!r) return -1;
    memcpy(r->sid, sid, 16);
    r->len = len;
    memcpy(r->body, body, len);
    pthread_mutex_lock(&D.mu);
    {
        uint64_t end = ava1_mono_ms() + RECV_FB_WAIT_MS;
        while (D.fb >= RECV_FB_MAX && ava1_mono_ms() < end) {
            pthread_mutex_unlock(&D.mu);
            ava1_platform_sleep_ms(RECV_FB_POLL_MS);
            pthread_mutex_lock(&D.mu);
        }
    }
    if (D.fb >= RECV_FB_MAX) {
        /* No slot after the bound: a peer this slow is as good as gone, and the
         * caller's post closes the connection on a full queue. */
        pthread_mutex_unlock(&D.mu);
        free(r);
        return -1;
    }
    D.fb++;
    pthread_mutex_unlock(&D.mu);
    if (ava1_data_spawn(recv_send_main, r) != 0) {
        pthread_mutex_lock(&D.mu);
        D.fb--;
        pthread_mutex_unlock(&D.mu);
        free(r);
        return -1;
    }
    return 0;
}

static void post_received(const uint8_t sid[16], const uint8_t job[16], uint16_t lane, uint32_t seq) {
    ava1_received_t r;
    uint8_t b[64];
    ava1_w_t w;
    memset(&r, 0, sizeof r);
    memcpy(r.job_id, job, 16);
    r.lane = lane;
    r.seq = seq;
    ava1_w_init(&w, b, sizeof b);
    if (ava1_received_encode(&r, &w) == 0) {
        if (ava1_data_test_fb_force || ava1_server_post_room(sid) < RECV_POST_FLOOR) {
            if (recv_send_spawn(sid, b, w.len) == 0) return;
        }
        (void)ava1_server_post(sid, 0, AVA1_TYPE_RECEIVED, 0, 0, b, w.len);
    }
}

/* A Credit for `job` straight to the session (not through the job's emitter: the caller has
 * already counted it, see the Resume case of route). */
static void post_credit(const uint8_t sid[16], const uint8_t job[16], uint64_t n) {
    ava1_credit_t c;
    uint8_t b[64];
    ava1_w_t w;
    memset(&c, 0, sizeof c);
    memcpy(c.job_id, job, 16);
    c.bytes = n;
    ava1_w_init(&w, b, sizeof b);
    if (ava1_credit_encode(&c, &w) == 0) (void)ava1_server_post(sid, 0, AVA1_TYPE_CREDIT, 0, 0, b, w.len);
}

void ava1_data_untold(ava1_job_t *j) {
    uint8_t sid[16];
    int attached;
    pthread_mutex_lock(&j->cmu);
    attached = j->attached;
    memcpy(sid, j->sid, 16);
    pthread_mutex_unlock(&j->cmu);
    if (attached) ava1_server_hangup(sid);
    else if (j->kind == AVA1_JOB_COPY) ava1_data_fail_soon(j, AVA1_ERR_INTERNAL, "out of memory");
}

/* JobOpenAck: a refusal carries why. `post` for hooks; otherwise the waiting send. */
static int send_ack(const uint8_t sid[16], const ava1_job_open_ack_t *ack, const char *msg, int post) {
    ava1_job_open_ack_t a = *ack;
    char text[161];
    uint8_t b[256];
    ava1_w_t w;
    if (msg && *msg) {
        snprintf(text, sizeof text, "%s", msg);
        ava1_text_clean(text);
        a.has_message = 1;
        a.message = (const uint8_t *)text;
        a.message_len = (uint16_t)strlen(text);
    }
    ava1_w_init(&w, b, sizeof b);
    if (ava1_job_open_ack_encode(&a, &w) != 0) return AVA1_E_SPACE;
    return post ? ava1_server_post(sid, 0, AVA1_TYPE_JOB_OPEN_ACK, 0, 0, b, w.len)
                : ava1_server_send(sid, 0, AVA1_TYPE_JOB_OPEN_ACK, 0, 0, b, w.len);
}

/* The answer names the attempt it answers (JobOpen.run, SPEC.md §11.3). */
static void answers(ava1_job_open_ack_t *a, const ava1_job_open_t *q) {
    a->has_run = q->has_run;
    a->run = q->run;
}

static void refuse_open(const uint8_t sid[16], const uint8_t *open, size_t len, uint16_t status, const char *msg) {
    ava1_job_open_ack_t a;
    ava1_job_open_t q;
    if (ava1_job_open_decode(open, len, &q) != 0) return; /* checked by the reader */
    memset(&a, 0, sizeof a);
    memcpy(a.job_id, q.job_id, 16);
    a.status = status;
    answers(&a, &q);
    (void)send_ack(sid, &a, msg, 1);
}

/* A network job's emitter (job threads, workers, the feeder, the open thread: never a
 * reader). The destination is read under cmu, so a re-attach switches it safely; the
 * function itself never changes. The map lets held lane frames go once it is sent.
 *
 * A map, and a JobDone that says all is there, are about the file list they answer. A session that has taken the job
 * over since sent its own list, and gets the answer to that one: it would take this for it, and never send a file its
 * list has and the earlier one had not. */
static void net_emit(ava1_job_t *j, uint8_t type, uint8_t flags, const uint8_t *body, size_t len) {
    uint8_t sid[16];
    uint64_t gen;
    int attached, map_ok = 0, answers = 0;
    if (type == AVA1_TYPE_JOB_MAP) {
        ava1_job_map_t m;
        map_ok = ava1_job_map_decode(body, len, &m) == 0 && m.status == AVA1_STATUS_OK && m.last;
        answers = 1;
        if (map_ok && ava1_data_test_map_delay_ms) ava1_platform_sleep_ms(ava1_data_test_map_delay_ms);
    } else if (type == AVA1_TYPE_JOB_DONE) {
        ava1_job_done_t d;
        answers = ava1_job_done_decode(body, len, &d) == 0 && d.status == AVA1_STATUS_OK;
    }
    pthread_mutex_lock(&j->cmu);
    gen = j->att_gen;
    attached = j->attached && (!answers || j->answer_gen == gen);
    memcpy(sid, j->sid, 16);
    pthread_mutex_unlock(&j->cmu);
    if (!attached || ava1_server_send(sid, 0, type, flags, 0, body, len) != 0 || !map_ok) return;
    pthread_mutex_lock(&j->cmu);
    if (j->attached && j->att_gen == gen) {
        j->ready = 1;
        pthread_cond_broadcast(&j->ccv);
    }
    pthread_mutex_unlock(&j->cmu);
}

static void send_credit(ava1_job_t *j, const uint8_t *sid, uint64_t n) {
    ava1_credit_t c;
    uint8_t b[64];
    ava1_w_t w;
    memset(&c, 0, sizeof c);
    memcpy(c.job_id, j->id, 16);
    c.bytes = n;
    ava1_w_init(&w, b, sizeof b);
    if (ava1_credit_encode(&c, &w) != 0) return;
    if (sid) (void)ava1_server_send(sid, 0, AVA1_TYPE_CREDIT, 0, 0, b, w.len);
    else ava1_job_emit(j, AVA1_TYPE_CREDIT, 0, b, w.len); /* a job on this node (JOB_COPY) */
}

void ava1_data_give_credit(ava1_job_t *j, uint64_t least) {
    uint8_t sid[16];
    uint64_t n = 0;
    int net = 0;
    /* In one step with the session it is for: a new one's grant holds what was freed before it (ava1_job_attach), so
     * credit taken here and sent to it later would be given twice. */
    pthread_mutex_lock(&j->mu);
    if (j->credit_back && j->credit_back >= least && !j->rb_pacing) {
        pthread_mutex_lock(&j->cmu);
        net = j->emit == net_emit;
        if (!net || (j->attached && j->att_granted)) {
            n = j->credit_back;
            j->credit_back = 0;
            if (net) {
                j->w_avail += n; /* before it is sent: the sender may use it at once */
                memcpy(sid, j->sid, 16);
            }
        }
        pthread_mutex_unlock(&j->cmu);
    }
    pthread_mutex_unlock(&j->mu);
    if (n) send_credit(j, net ? sid : NULL, n);
}

/* A frame that is not applied gives its bytes back to the session it was charged to, if that is still the job's. */
static void refund(ava1_job_t *j, const ava1_inframe_t *f, int tell) {
    uint8_t sid[16];
    int ok;
    pthread_mutex_lock(&j->cmu);
    ok = j->attached && j->att_gen == f->gen;
    if (ok) j->w_avail += f->len;
    memcpy(sid, j->sid, 16);
    pthread_mutex_unlock(&j->cmu);
    if (ok && tell) send_credit(j, sid, f->len);
}

/* A failure found off the job thread: recorded like a worker's (a nonzero final_status
 * on an unfinished job) and ended by the job thread, so JobDone has one emitter and never
 * overtakes a Durable it is still sending. */
void ava1_data_fail_soon(ava1_job_t *j, uint16_t status, const char *what) {
    pthread_mutex_lock(&j->mu);
    if (!j->finished && !j->final_status) {
        j->final_status = status;
        snprintf(j->message, sizeof j->message, "%s", what);
    }
    pthread_mutex_unlock(&j->mu);
}

/* ---- the feeder: a receiver job's frames, off the reader threads ------------------ */

static void free_frame(ava1_inframe_t *f) {
    if (f->cap) (void)ava1_frame_free(f->body, f->cap);
    else free(f->body);
    free(f);
}

static void feed_control(ava1_job_t *j, ava1_inframe_t *f) {
    switch (f->type) {
    case AVA1_TYPE_MANIFEST_PAGE: {
        ava1_manifest_page_t p;
        int rc = ava1_manifest_page_decode(f->body, f->len, &p) == 0 ? ava1_recv_page(j, &p, f->gen) : AVA1_E_PROTO;
        if (rc == AVA1_E_BADPATH) ava1_data_fail_soon(j, AVA1_ERR_PATH, "the manifest has a path that is not allowed");
        else if (rc == AVA1_E_IO) ava1_data_fail_soon(j, AVA1_ERR_INTERNAL, "out of memory for the manifest");
        else if (rc != 0) ava1_data_fail_soon(j, AVA1_ERR_PROTOCOL, "a manifest page does not follow the rules");
        break;
    }
    case AVA1_TYPE_MANIFEST_END: {
        ava1_manifest_end_t e;
        if (ava1_manifest_end_decode(f->body, f->len, &e) == 0) (void)ava1_recv_end(j, &e, f->gen);
        break;
    }
    case AVA1_TYPE_RESUME: {
        ava1_resume_t r;
        if (ava1_resume_decode(f->body, f->len, &r) == 0) (void)ava1_recv_resume(j, r.manifest_hash, f->gen);
        break;
    }
    case AVA1_TYPE_FILE_ROOT: {
        ava1_file_root_t r;
        int rc = ava1_file_root_decode(f->body, f->len, &r) == 0 ? ava1_apply_root(j, r.file_id, r.root) : AVA1_E_PROTO;
        if (rc == AVA1_E_PROTO) ava1_data_fail_soon(j, AVA1_ERR_PROTOCOL, "a FileRoot names no file");
        else if (rc != 0) ava1_data_fail_soon(j, AVA1_ERR_INTERNAL, "out of memory");
        break;
    }
    default:
        break;
    }
}

/* The feeder has queued (or dropped) the frame it checked against m. */
static void feed_done(ava1_job_t *j) {
    pthread_mutex_lock(&j->mu);
    j->feeding--;
    pthread_cond_broadcast(&j->cv);
    pthread_mutex_unlock(&j->mu);
}

void ava1_data_feed_hold(ava1_job_t *j, int hold) {
    pthread_mutex_lock(&j->mu);
    j->feed_hold = hold;
    if (!hold) pthread_cond_broadcast(&j->cv); /* a FileRoot waits for the end of a hold (ava1_apply_root) */
    while (hold && j->feeding) pthread_cond_wait(&j->cv, &j->mu);
    pthread_mutex_unlock(&j->mu);
}

/* Caller holds cmu. A lane frame of an earlier run of this job on the same session, still on its way when this run began:
 * its ids are those of that run's file list (SPEC.md §12.3). The counter wraps: earlier is the half of the numbers before. */
static int of_an_earlier_run(const ava1_job_t *j, uint32_t seq) {
    return j->has_first_seq && (uint32_t)(seq - j->first_seq) > UINT32_MAX / 2u;
}

/* One held lane frame to the apply engine (SPEC.md §12.2: the cutoff decides how a file
 * travels; the engine checks the rest). Takes the frame. */
static void feed_lane(ava1_job_t *j, ava1_inframe_t *f) {
    const uint64_t cutoff = D.cfg.cutoff;
    const char *bad = NULL;
    int ok, rc = 0;
    pthread_mutex_lock(&j->cmu);
    ok = !of_an_earlier_run(j, f->seq);
    pthread_mutex_unlock(&j->cmu);
    if (!ok) {
        refund(j, f, 0); /* its sender does not count it: it is told nothing */
        free_frame(f);
        return;
    }
    pthread_mutex_lock(&j->mu);
    ok = j->prepared && !j->feed_hold && !j->finished && !j->stopping;
    if (ok) j->feeding++; /* the job thread does not replace m until this frame is queued (feed_done) */
    if (ok && f->type == AVA1_TYPE_CHUNK) {
        ava1_chunk_t c;
        if (ava1_chunk_decode(f->body, f->len, &c) != 0) bad = "a malformed Chunk";
        else if (c.file_id < j->m.n && j->m.e[c.file_id].size < cutoff) bad = "a Chunk for a file below the cutoff";
    } else if (ok) {
        ava1_bundle_t b;
        ava1_r_t it;
        ava1_bundle_record_t r;
        if (ava1_bundle_decode(f->body, f->len, &b) != 0) {
            bad = "a malformed Bundle";
        } else {
            ava1_r_init(&it, b.records, b.records_len);
            while (!bad && ava1_bundle_record_next(&it, &r) == 1)
                if (r.file_id < j->m.n && j->m.e[r.file_id].size >= cutoff) bad = "a BundleRecord for a file at or above the cutoff";
        }
    }
    pthread_mutex_unlock(&j->mu);
    if (!ok) { /* ended: the frame goes; a job being re-prepared gets its sender the bytes back */
        int fin;
        pthread_mutex_lock(&j->mu);
        fin = j->finished || j->stopping;
        pthread_mutex_unlock(&j->mu);
        if (!fin) refund(j, f, 1);
        free_frame(f);
        return;
    }
    if (bad) {
        feed_done(j);
        free_frame(f);
        ava1_data_fail_soon(j, AVA1_ERR_PROTOCOL, bad);
        return;
    }
    if (ava1_data_test_feed_check_delay_ms) ava1_platform_sleep_ms(ava1_data_test_feed_check_delay_ms);
    pthread_mutex_lock(&j->mu);
    /* A new session's grant counts what is reserved when it is made: a frame of the one before is reserved before that
     * or not at all, or the two together would be more than the job may hold. */
    ok = ava1_data_ctl_current(j, f->gen);
    if (ok) rc = ava1_data_test_reserve_fail || j->outstanding + f->len > j->credit ? -1 : 0;
    if (ok && rc == 0) j->outstanding += f->len;
    pthread_mutex_unlock(&j->mu);
    if (!ok) {
        feed_done(j);
        free_frame(f);
        return;
    }
    if (rc != 0) {
        /* Received already told the sender the frame is here. A live job that cannot take
         * it has lost the frame for good (the sender got its ack), so it ends loudly; an
         * ended job's reserve fails by design and the frame just goes. */
        int fin;
        pthread_mutex_lock(&j->mu);
        fin = j->finished || j->stopping;
        pthread_mutex_unlock(&j->mu);
        feed_done(j);
        if (!fin) ava1_data_fail_soon(j, AVA1_ERR_PROTOCOL, "a data frame beyond the granted credit");
        free_frame(f);
        return;
    }
    if (f->type == AVA1_TYPE_CHUNK) {
        ava1_chunk_t c;
        (void)ava1_chunk_decode(f->body, f->len, &c);
        rc = ava1_apply_chunk_checked(j, f->body, f->len, f->cap, c.file_id, c.offset, c.data, c.data_len,
                                      c.has_cvs ? c.cvs : NULL, c.cvs_len);
    } else {
        ava1_bundle_t b;
        (void)ava1_bundle_decode(f->body, f->len, &b);
        rc = ava1_apply_bundle_pooled(j, f->body, f->len, f->cap, &b);
    }
    free(f); /* the body is the engine's now */
    feed_done(j);
    if (rc == AVA1_E_PROTO) ava1_data_fail_soon(j, AVA1_ERR_PROTOCOL, "a data frame does not fit the manifest");
    else if (rc != 0) ava1_data_fail_soon(j, AVA1_ERR_INTERNAL, "out of memory");
}

/* Control frames in order; a FileRoot names a file of the map, so it (and what follows
 * it) waits for the map like lane frames do. Lane frames go once the map is out. */
static void *feed_main(void *arg) {
    ava1_job_t *j = arg;
    pthread_mutex_lock(&j->cmu);
    for (;;) {
        ava1_inframe_t *f = NULL, *held = NULL;
        int over, oom;
        uint16_t over_status;
        while (!j->feed_stop && !j->in_overflow && !j->in_oom &&
               !(j->held_head && j->ready) &&
               !(j->in_head && (j->ready || j->in_head->type != AVA1_TYPE_FILE_ROOT)))
            pthread_cond_wait(&j->ccv, &j->cmu);
        if (j->feed_stop) break;
        over = j->in_overflow;
        over_status = j->in_over_status;
        j->in_overflow = 0;
        j->in_over_status = 0;
        oom = j->in_oom;
        j->in_oom = 0;
        if (j->in_head && (j->ready || j->in_head->type != AVA1_TYPE_FILE_ROOT)) {
            f = j->in_head;
            j->in_head = f->next;
            if (!j->in_head) j->in_tail = NULL;
            j->in_bytes -= f->len;
        } else if (j->ready) {
            held = j->held_head;
            j->held_head = j->held_tail = NULL;
        }
        pthread_mutex_unlock(&j->cmu);
        if (f) ava1_ctl_give(f->len); /* no longer queued: the global control cap */
        if (held && ava1_data_test_feed_delay_ms) ava1_platform_sleep_ms(ava1_data_test_feed_delay_ms);
        if (over)
            ava1_data_fail_soon(j, over_status ? over_status : AVA1_ERR_PROTOCOL, "too many control messages are waiting");
        if (oom) ava1_data_fail_soon(j, AVA1_ERR_INTERNAL, "out of memory");
        if (f) {
            if (ava1_data_test_ctl_delay_ms) ava1_platform_sleep_ms(ava1_data_test_ctl_delay_ms);
            if (ava1_data_ctl_current(j, f->gen)) feed_control(j, f);
            free_frame(f);
        }
        while (held) {
            ava1_inframe_t *n = held->next;
            /* A re-attach may have run while this batch was taken: its frames name the old
             * session's manifest, so they go (the new one's grant already has their bytes). */
            if (!ava1_data_ctl_current(j, held->gen)) free_frame(held);
            else feed_lane(j, held);
            held = n;
        }
        pthread_mutex_lock(&j->cmu);
    }
    pthread_mutex_unlock(&j->cmu);
    return NULL;
}

/* A FileRoot, ManifestEnd or Resume has a fixed size, but its control frame may be 64 KiB: what
 * waits in an inbox is the message re-encoded (unknown ext fields dropped, as the decoder drops
 * them), not the frame. One that does not decode is kept empty: it fails to decode again where
 * it is taken, as before. Other frames are kept as they came. */
static size_t compact_ctl(uint8_t type, const uint8_t **body, size_t len, uint8_t *buf, size_t cap) {
    ava1_w_t w;
    int rc = -1;
    ava1_w_init(&w, buf, cap);
    if (type == AVA1_TYPE_FILE_ROOT) {
        ava1_file_root_t r;
        rc = ava1_file_root_decode(*body, len, &r) == 0 ? ava1_file_root_encode(&r, &w) : -1;
    } else if (type == AVA1_TYPE_MANIFEST_END) {
        ava1_manifest_end_t e;
        rc = ava1_manifest_end_decode(*body, len, &e) == 0 ? ava1_manifest_end_encode(&e, &w) : -1;
    } else if (type == AVA1_TYPE_RESUME) {
        ava1_resume_t r;
        rc = ava1_resume_decode(*body, len, &r) == 0 ? ava1_resume_encode(&r, &w) : -1;
    } else {
        return len;
    }
    *body = buf;
    return rc == 0 ? w.len : 0;
}

static void inbox_add(ava1_job_t *j, uint8_t type, const uint8_t *body, size_t len) {
    uint8_t small[128];
    ava1_inframe_t *f;
    uint8_t *b;
    len = compact_ctl(type, &body, len, small, sizeof small);
    f = calloc(1, sizeof *f);
    b = malloc(len ? len : 1);
    if (!f || !b) {
        free(f);
        free(b);
        f = NULL;
    } else {
        memcpy(b, body, len);
        f->type = type;
        f->len = len;
        f->body = b;
    }
    pthread_mutex_lock(&j->cmu);
    j->frames_in++; /* a root or a page is the sender making progress */
    if (!f) {
        j->in_oom = 1; /* the frame is lost: the job ends INTERNAL, and a new try goes on */
    } else if (j->in_bytes + len > IN_MAX) {
        j->in_overflow = 1; /* its own inbox full: the job ends PROTOCOL */
    } else if (ava1_ctl_take(len) != 0) {
        /* The global control cap (all jobs together): refuse with ERR_BUSY. */
        j->in_overflow = 1;
        j->in_over_status = AVA1_ERR_BUSY;
    } else {
        f->gen = j->att_gen;
        if (j->in_tail) j->in_tail->next = f;
        else j->in_head = f;
        j->in_tail = f;
        j->in_bytes += len;
        f = NULL;
    }
    pthread_cond_broadcast(&j->ccv);
    pthread_mutex_unlock(&j->cmu);
    if (f) free_frame(f);
}

/* Caller holds cmu. The control inbox, emptied; free with inbox_free once cmu is released. */
static ava1_inframe_t *inbox_take_locked(ava1_job_t *j) {
    ava1_inframe_t *drop = j->in_head;
    j->in_head = j->in_tail = NULL;
    j->in_bytes = 0;
    return drop;
}

static void inbox_free(ava1_inframe_t *drop) {
    while (drop) {
        ava1_inframe_t *n = drop->next;
        ava1_ctl_give(drop->len);
        free_frame(drop);
        drop = n;
    }
}

void ava1_data_inbox_void(ava1_job_t *j) {
    ava1_inframe_t *drop;
    pthread_mutex_lock(&j->cmu);
    drop = inbox_take_locked(j);
    j->att_gen++; /* and the one the feeder has in hand */
    pthread_mutex_unlock(&j->cmu);
    inbox_free(drop);
}

int ava1_data_ctl_current(ava1_job_t *j, uint64_t gen) {
    int ok;
    if (!gen) return 1;
    pthread_mutex_lock(&j->cmu);
    ok = j->att_gen == gen;
    pthread_mutex_unlock(&j->cmu);
    return ok;
}

void ava1_data_granted(ava1_job_t *j, const uint8_t sid[16]) {
    pthread_mutex_lock(&j->cmu);
    if (memcmp(j->sid, sid, 16) == 0) j->att_granted = 1; /* else another has the job since, and its answer is still to come */
    pthread_mutex_unlock(&j->cmu);
}

int ava1_job_attach(ava1_job_t *j, const uint8_t sid[16], uint64_t *grant) {
    uint16_t lanes[AVA1_MAX_LANES];
    int nl = ava1_server_lanes(sid, lanes), start = 0;
    ava1_inframe_t *drop, *ctl, *f;
    if (ava1_job_attach_sid(j, sid) != 0) return -1;
    pthread_mutex_lock(&j->mu);
    pthread_mutex_lock(&j->cmu);
    j->emit = net_emit;
    /* Frames held for an earlier session name what its map said: they go, and the new
     * session's frames wait for its own map. */
    /* So do control frames the feeder had not reached: a FileRoot left at the head would wait for the new map
     * with the new session's ManifestEnd, which that map needs, queued behind it. */
    ctl = inbox_take_locked(j);
    drop = j->held_head;
    j->held_head = j->held_tail = NULL;
    if (grant) {
        /* The allowance starts anew (SPEC.md §11.5), exactly what is free at this moment: what was freed before is in it,
         * what is freed after it is given on top (ava1_data_give_credit). */
        *grant = j->credit > j->outstanding ? j->credit - j->outstanding : 0;
        j->credit_back = 0;
        j->w_avail = *grant;
        if (*grant > j->w_grant) j->w_grant = *grant;
    }
    if (!j->on_frame && !j->feeder_started) start = j->feeder_started = 1;
    pthread_mutex_unlock(&j->cmu);
    pthread_mutex_unlock(&j->mu);
    j->lanes = (uint8_t)nl;
    inbox_free(ctl);
    while (drop) {
        f = drop->next;
        free_frame(drop);
        drop = f;
    }
    if (start && (ava1_data_test_feeder_fail || ava1_thread_start(feed_main, j, &j->feeder) != 0)) {
        pthread_mutex_lock(&j->cmu);
        j->feeder_started = 0;
        pthread_mutex_unlock(&j->cmu);
        /* The caller answers the session with BUSY: the job must not stay attached to a
         * session its sender believes never opened it. */
        ava1_job_park(j);
        return -1;
    }
    return 0;
}

/* ---- JobOpen ----------------------------------------------------------------------- */

static pthread_mutex_t g_open_mu = PTHREAD_MUTEX_INITIALIZER; /* one ava1_recv_open at a time */

/* A JobOpen in progress and the control frames for its job that arrived meanwhile: they
 * are applied after it, in order, by its thread. */
typedef struct opening_t {
    int used;
    int refused; /* a pipelined frame was not queued: open_now refuses the JobOpen */
    uint16_t refuse_status;
    char refuse_msg[64];
    uint8_t id[16], sid[16], peer[32];
    ava1_inframe_t *head, *tail;
    size_t bytes;
    int cancels; /* of the frames that wait, those by which the user cancels: the open in progress came before them */
} opening_t;

static struct {
    pthread_mutex_t mu;
    opening_t o[AVA1_MAX_JOBS];
} O = { .mu = PTHREAD_MUTEX_INITIALIZER };

/* 1 for a JobCancel by which its user ends the job. */
static int user_cancels(uint8_t type, const uint8_t *body, size_t len) {
    ava1_job_cancel_t c;
    return type == AVA1_TYPE_JOB_CANCEL && ava1_job_cancel_decode(body, len, &c) == 0 && c.reason == AVA1_ERR_CANCELLED;
}

int ava1_open_cancelled(const uint8_t id[16], const uint8_t sid[16]) {
    int i, n = 0;
    pthread_mutex_lock(&O.mu);
    for (i = 0; i < AVA1_MAX_JOBS; i++) n |= O.o[i].used && O.o[i].cancels > 0 && memcmp(O.o[i].id, id, 16) == 0 && memcmp(O.o[i].sid, sid, 16) == 0;
    pthread_mutex_unlock(&O.mu);
    return n;
}

typedef struct {
    const uint8_t *id;
    int leaving;
    struct {
        uint8_t id[16];
        char *root, *src; /* src: of a move, which is taken out of the tree too */
        ava1_place_t root_place, src_place;
    } *v;
    int n, nomem;
} root_q_t;

/* Nothing of the job is written, or removed, any more. `leaving`: and no file of it is made again should it be gone, which
 * the log of an ended upload does until each is durable in its place. Once true it stays true, without the job's lock too. */
static int at_rest(const ava1_job_t *j, int leaving) {
    return j->finished && (j->kind != AVA1_JOB_COPY || (j->final_status == AVA1_STATUS_OK ? !j->copy_move || j->copy_delete_done : j->copy_cleared)) &&
           !(leaving && j->unswept_n);
}

/* Under the table lock (ava1_job_foreach), so the paths are only copied here: comparing them asks the drive, which
 * may have to wake up, and every frame's job lookup waits for this lock. A job's root is written once, by
 * ava1_recv_open, which runs under g_open_mu like this check. */
static void root_each(ava1_job_t *j, void *ctx) {
    root_q_t *q = ctx;
    if (memcmp(j->id, q->id, 16) == 0 || (j->kind != AVA1_JOB_UPLOAD && j->kind != AVA1_JOB_COPY) || at_rest(j, q->leaving)) return;
    memcpy(q->v[q->n].id, j->id, 16);
    q->v[q->n].root_place = j->root_place;
    q->v[q->n].src_place = j->src_place;
    if (!(q->v[q->n].root = strdup(j->root))) q->nomem = 1;
    if (j->kind == AVA1_JOB_COPY && j->copy_move && !(q->v[q->n].src = strdup(j->src))) q->nomem = 1;
    q->n++;
}

/* Another job that has not ended writes to `root`: two jobs must not
 * stage, lock or rename the same destination. Parked jobs count: they can resume. `leaving`: `root` is to be taken away
 * (the source of a move). `at`: where it leads, looked up before: this is under g_open_mu, where every other open waits, and
 * the drives of the other jobs are not asked. */
static int root_in_use(const uint8_t id[16], const char *root, const ava1_place_t *at, int leaving) {
    root_q_t q;
    int i, busy;
    memset(&q, 0, sizeof q);
    q.id = id;
    q.leaving = leaving;
    if (!(q.v = calloc(AVA1_MAX_JOBS, sizeof *q.v))) return 1; /* it cannot be looked at */
    ava1_job_foreach(root_each, &q);
    busy = q.nomem; /* it could not be looked at */
    for (i = 0; i < q.n; i++) {
        ava1_job_t *j = NULL;
        if (!busy && (ava1_places_touch(q.v[i].root, &q.v[i].root_place, root, at) ||
                      (q.v[i].src && ava1_places_touch(q.v[i].src, &q.v[i].src_place, root, at))))
            j = ava1_job_find(q.v[i].id); /* NULL: it has left the table since, see below */
        if (j) {
            pthread_mutex_lock(&j->mu);
            /* A cancelled upload still has its files open until its threads have ended; a cancelled copy's are being
             * removed until it is cleared. */
            busy = !at_rest(j, leaving) && !(j->kind == AVA1_JOB_COPY && j->copy_cleared);
            pthread_mutex_unlock(&j->mu);
            ava1_job_put_nowait(j);
        }
        free(q.v[i].root);
        free(q.v[i].src);
    }
    free(q.v);
    return busy || ava1_job_root_retiring(id, root, at);
}

ava1_job_t *ava1_data_hold(const uint8_t id[16], const char *root, int alone) {
    static const uint8_t no_owner[32]; /* like recovery's: a JobOpen for it is answered BUSY */
    ava1_job_t *h = NULL;
    ava1_place_t at;
    ava1_place_of(root, &at);
    if (alone) pthread_mutex_lock(&g_open_mu); /* else not: a job's thread asks, and who holds it may wait for that thread */
    if ((!alone || !root_in_use(id, root, &at, 0)) && (h = ava1_job_create(id, no_owner)) != NULL) {
        snprintf(h->root, sizeof h->root, "%s", root);
        h->root_place = at;
        h->kind = AVA1_JOB_UPLOAD; /* last: others look at the root only once the kind is set */
    }
    if (alone) pthread_mutex_unlock(&g_open_mu);
    return h;
}

/* The job's last run was cancelled a moment ago and is letting go of its files: its next one waits for that, a little. */
static void let_go(const uint8_t id[16]) {
    int i;
    for (i = 0; i < 150 && ava1_job_retiring(id) && D.running; i++) ava1_platform_sleep_ms(20);
}

typedef struct {
    char (*roots)[AVA1_MAX_PATH + 1];
    unsigned max, n;
} upload_roots_t;

/* Under the table lock and g_open_mu (ava1_data_upload_roots): kind and root are written by
 * ava1_recv_open under g_open_mu, `attached` under the table lock, so both reads are stable. */
static void upload_root_each(ava1_job_t *j, void *ctx) {
    static const uint8_t zero_owner[32];
    upload_roots_t *r = ctx;
    size_t len;
    if (r->n >= r->max || j->kind != AVA1_JOB_UPLOAD || !j->attached) return; /* parked: nobody is sending */
    if (memcmp(j->owner, zero_owner, 32) == 0) return; /* a start-time recovery placeholder */
    if (j->finished || j->stopping) return;
    len = strnlen(j->root, AVA1_MAX_PATH);
    if (!len) return;
    memcpy(r->roots[r->n], j->root, len);
    r->roots[r->n][len] = '\0';
    r->n++;
}

int ava1_data_upload_roots(char (*roots)[AVA1_MAX_PATH + 1], unsigned max) {
    upload_roots_t r;
    r.roots = roots;
    r.max = max;
    r.n = 0;
    pthread_mutex_lock(&g_open_mu);
    ava1_job_foreach(upload_root_each, &r);
    pthread_mutex_unlock(&g_open_mu);
    return (int)r.n;
}

/* Consumes `o`'s refusal flag under O.mu. The slot cannot be reused while its open runs
 * (the drain that frees it follows open_now), so the flag always belongs to this open.
 * 1 = a pipelined frame was not queued; `status`/`msg` carry why. */
static int opening_refused(opening_t *o, uint16_t *status, char *msg, size_t cap) {
    int refused;
    pthread_mutex_lock(&O.mu);
    refused = o->refused;
    o->refused = 0;
    *status = o->refuse_status;
    o->refuse_status = 0;
    snprintf(msg, cap, "%s", o->refuse_msg);
    o->refuse_msg[0] = 0;
    pthread_mutex_unlock(&O.mu);
    return refused;
}

/* The job that was just opened is not its session's (ava1_job_attach has parked it): it has left the table since. By a job.cancel, its
 * sender is told that, or it would begin the job again. */
static void not_attached(ava1_job_t *j, ava1_job_open_ack_t *ack, char *msg, size_t cap) {
    const int cancelled = j->cancelled;
    ava1_job_put(j);
    ack->status = cancelled ? AVA1_ERR_CANCELLED : AVA1_ERR_BUSY;
    snprintf(msg, cap, cancelled ? "the job was cancelled" : "the job could not be attached");
}

/* Runs on the open thread: the work behind a JobOpen (stat, mkdir, journal replay, thread
 * starts) never runs on a reader. */
static void open_now(opening_t *o, const uint8_t sid[16], const uint8_t peer[32], const uint8_t *body,
                     size_t len) {
    ava1_job_open_t q;
    ava1_job_open_ack_t ack;
    char root[AVA1_MAX_PATH + 1], msg[160] = "", refuse_msg[64] = "";
    uint16_t refuse_status = 0;
    ava1_job_t *j = NULL;
    if (ava1_data_test_open_delay_ms) ava1_platform_sleep_ms(ava1_data_test_open_delay_ms);
    if (ava1_job_open_decode(body, len, &q) != 0) return; /* checked by the reader */
    /* A frame pipelined behind this open did not fit the global control cap (or could not
     * be queued): the open is refused instead of letting a partial conversation through.
     * Consumed before the work, so a refused open does none of it, and again after it:
     * the flag can also be set while the work runs. */
    if (o && opening_refused(o, &refuse_status, refuse_msg, sizeof refuse_msg)) {
        refuse_open(sid, body, len, refuse_status ? refuse_status : AVA1_ERR_BUSY,
                    refuse_msg[0] ? refuse_msg : "the job could not be opened");
        return;
    }
    memset(&ack, 0, sizeof ack);
    memcpy(ack.job_id, q.job_id, 16);
    if (!D.running) {
        ack.status = AVA1_ERR_BUSY;
        snprintf(msg, sizeof msg, "the console is stopping");
    } else if (q.root_len > AVA1_MAX_PATH || memchr(q.root, 0, q.root_len)) {
        ack.status = AVA1_ERR_PATH;
        snprintf(msg, sizeof msg, "the destination is not a valid path");
    } else if (q.kind == AVA1_JOB_DOWNLOAD) {
        int tries;
        memcpy(root, q.root, q.root_len);
        root[q.root_len] = 0;
        if (!ava1_server_alive(sid)) return; /* as an upload's below: never take a job over for a dead session */
        /* No g_open_mu (a large walk would serialize every upload open) and no
         * root_in_use (there is no destination lock for a read). */
        for (tries = 0; tries < 2 && !j; tries++) {
            j = ava1_send_open(&q, peer, sid, &ack, msg, sizeof msg);
            /* It ended meanwhile, or the download was cancelled: nobody is left to answer, and a new run of the same job
             * on this session must not take the answer for its own. One that numbers its runs does not, and is told. */
            if (!j && ((ack.status == AVA1_ERR_CANCELLED && !q.has_run) || !ava1_server_alive(sid))) return;
            if (!j) break;
            pthread_mutex_lock(&j->cmu);
            j->emit = net_emit; /* C3: before it can matter */
            j->emit_ctx = NULL;
            pthread_mutex_unlock(&j->cmu);
            if (ava1_job_attach(j, sid, NULL) != 0) {
                not_attached(j, &ack, msg, sizeof msg);
                j = NULL;
                if (ack.status == AVA1_ERR_CANCELLED) break;
            }
        }
    } else if (q.kind == AVA1_JOB_UPLOAD) {
        ava1_recv_spec_t s;
        ava1_place_t at;
        int tries;
        memcpy(root, q.root, q.root_len);
        root[q.root_len] = 0;
        memset(&s, 0, sizeof s);
        memcpy(s.id, q.job_id, 16);
        memcpy(s.owner, peer, 32);
        s.kind = q.kind;
        s.policy = q.policy;
        s.flags = q.flags;
        s.root = root;
        s.emit = net_emit;
        s.sid = sid;
        let_go(q.job_id);
        ava1_place_of(root, &at); /* here, and not under the lock: a drive may have to wake up first */
        s.place = &at;
        pthread_mutex_lock(&g_open_mu);
        if (ava1_data_test_open_work_delay_ms) ava1_platform_sleep_ms(ava1_data_test_open_work_delay_ms);
        /* This session may have ended while its open waited for its turn, and the same device's next one may
         * have opened the job since: taking it over now would park it under the dead session and drop the
         * manifest the new one sent. A session that ends after this check has no successor yet whose open ran:
         * that one waits for g_open_mu. */
        if (!ava1_server_alive(sid)) {
            pthread_mutex_unlock(&g_open_mu);
            ava1_log_event("open-dropped: its session had ended");
            return;
        }
        if (root_in_use(q.job_id, root, &at, 0)) {
            ack.status = AVA1_ERR_BUSY;
            snprintf(msg, sizeof msg, "another transfer is writing to this destination");
        } else {
            /* Attach right after the open; a job the reaper unlisted in between (it was
             * parked long enough) is opened again, from its journal. */
            for (tries = 0; tries < 2 && !j; tries++) {
                j = ava1_recv_open(&s, &ack, msg, sizeof msg);
                if (j && ava1_data_test_attach_delay_ms) ava1_platform_sleep_ms(ava1_data_test_attach_delay_ms);
                if (j && ava1_job_attach(j, sid, &ack.credit) != 0) {
                    not_attached(j, &ack, msg, sizeof msg);
                    j = NULL;
                    if (ack.status == AVA1_ERR_CANCELLED) break;
                } else if (!j) {
                    break;
                }
            }
        }
        pthread_mutex_unlock(&g_open_mu);
    } else {
        ack.status = AVA1_ERR_PROTOCOL;
        snprintf(msg, sizeof msg, "unknown job kind");
    }
    /* A refusal that landed while the work ran ends the open the same way one that landed
     * before it does: the ack is refused and the job just created goes — its sender
     * believes the open failed, so the job must not stay attached to it (its journal
     * stays: a later JobOpen resumes). */
    if (o && opening_refused(o, &refuse_status, refuse_msg, sizeof refuse_msg)) {
        ack.status = refuse_status ? refuse_status : AVA1_ERR_BUSY;
        snprintf(msg, sizeof msg, "%s", refuse_msg[0] ? refuse_msg : "the job could not be opened");
        if (j) {
            ava1_job_free_one(j->id);
            ava1_job_put(j);
            j = NULL;
        }
    }
    if (j) {
        ava1_log_job_event(ack.status == AVA1_STATUS_OK ? "open" : "open-refused", j, ack.status);
    } else {
        char ev[96];
        snprintf(ev, sizeof ev, "open-refused job=%02x%02x%02x%02x kind=%u status=%u", q.job_id[0], q.job_id[1],
                 q.job_id[2], q.job_id[3], (unsigned)q.kind, (unsigned)ack.status);
        ava1_log_event(ev);
    }
    answers(&ack, &q);
    /* Any send failure means the session is gone or breaking: a job left attached to it
     * would never be reached (and never reaped), so park it. */
    if (j && ava1_data_test_ack_delay_ms) ava1_platform_sleep_ms(ava1_data_test_ack_delay_ms);
    if ((ava1_data_test_ack_fail ? ava1_data_test_ack_fail : send_ack(sid, &ack, j ? "" : msg, 0)) != 0 && j)
        ava1_job_park_session(sid); /* the session ended while we opened: on_session_end missed it */
    if (j) ava1_data_granted(j, sid);
    /* Its file list follows the answer: what comes before that is of an earlier run of the job, to who reads it. */
    if (j && j->on_frame && ack.status == AVA1_STATUS_OK) ava1_send_start(j);
    if (j) ava1_job_put(j);
}

/* ---- the data plane's RPC methods (SPEC.md §13.5) --------------------------------- */

/* Status carries the local job's progress and how it ended (ext: state, current). */
static int encode_status(ava1_job_t *j, uint8_t *out, size_t cap, size_t *out_len) {
    ava1_status_t st;
    ava1_w_t w;
    char text[sizeof j->message];
    int rc;
    if (j->kind == AVA1_JOB_OPKIND) return ava1_op_encode_status(j, out, cap, out_len);
    memset(&st, 0, sizeof st);
    pthread_mutex_lock(&j->mu);
    memcpy(st.job_id, j->id, 16);
    st.files_done = j->files_done;
    /* A sender's manifest is its own walk (it never arrives in pages). */
    st.files_total = j->have_manifest || j->kind == AVA1_JOB_DOWNLOAD ? j->m.files : j->m_in.files;
    st.bytes_received = j->bytes_received;
    st.bytes_durable = j->bytes_durable;
    st.bytes_total = j->have_manifest || j->kind == AVA1_JOB_DOWNLOAD ? j->m.bytes : j->m_in.bytes;
    st.workers = j->want_workers;
    if (j->unswept_n) {
        st.has_unswept = 1;
        st.unswept = j->unswept_n;
    }
    if (j->sweep_err) { /* the files cannot be made durable: the sender must hear it */
        st.has_code = 1;
        st.code = AVA1_ERR_IO;
    }
    if (!st.has_code && j->finished && !ava1_copy_ending(j) && j->final_status != AVA1_STATUS_OK) { /* how a failed job ended */
        st.has_code = 1;
        st.code = j->final_status;
    }
    st.has_state = 1;
    st.state = !j->finished || ava1_copy_ending(j)
                   ? 0 : (j->final_status == AVA1_STATUS_OK ? 1 : 2);
    if (j->kind == AVA1_JOB_COPY && j->copy_move && j->finished && !j->copy_delete_done) {
        static const char deleting[] = "deleting source";
        st.has_current = 1;
        st.current = (const uint8_t *)deleting;
        st.current_len = sizeof deleting - 1;
    } else if (j->message[0]) {
        snprintf(text, sizeof text, "%s", j->message);
        ava1_text_clean(text);
        st.has_current = 1;
        st.current = (const uint8_t *)text;
        st.current_len = (uint16_t)strlen(text);
    }
    ava1_w_init(&w, out, cap);
    rc = ava1_status_encode(&st, &w);
    pthread_mutex_unlock(&j->mu);
    *out_len = w.len;
    return rc == 0 ? AVA1_STATUS_OK : AVA1_ERR_INTERNAL;
}

/* ---- jobs that are beginning ---------------------------------------------------- */

/* Before a copy or a send to another console is a job its source is listed, which takes minutes for a big folder on a slow
 * drive. Meanwhile it is known by its id here: a job.cancel for it is not lost, and a job.status does not say that there is no
 * such job, which a caller takes for "cancelled". */
typedef struct {
    int used, cancelled;
    uint8_t id[16], by[32];
} beginning_t;

static struct {
    pthread_mutex_t mu;
    beginning_t e[AVA1_MAX_JOBS];
} B = { .mu = PTHREAD_MUTEX_INITIALIZER };

/* The entry, or NULL when there are too many. */
static beginning_t *begin(const uint8_t id[16], const uint8_t by[32]) {
    beginning_t *b = NULL;
    int i;
    pthread_mutex_lock(&B.mu);
    for (i = 0; i < AVA1_MAX_JOBS && !b; i++)
        if (!B.e[i].used) b = &B.e[i];
    if (b) {
        b->used = 1;
        b->cancelled = 0;
        memcpy(b->id, id, 16);
        memcpy(b->by, by, 32);
    }
    pthread_mutex_unlock(&B.mu);
    return b;
}

/* It is a job now, or will not be one. 1 when it was cancelled before. */
static int begun(beginning_t *b) {
    int cancelled;
    pthread_mutex_lock(&B.mu);
    cancelled = b->cancelled;
    b->used = 0;
    pthread_mutex_unlock(&B.mu);
    return cancelled;
}

/* 1 when something is beginning under this id (`by`: for this peer; NULL: whoever it is for). */
static int beginning(const uint8_t id[16], const uint8_t *by, int cancel) {
    int i, n = 0;
    pthread_mutex_lock(&B.mu);
    for (i = 0; i < AVA1_MAX_JOBS; i++) {
        beginning_t *b = &B.e[i];
        if (!b->used || memcmp(b->id, id, 16) != 0 || (by && memcmp(b->by, by, 32) != 0)) continue;
        if (cancel) b->cancelled = 1;
        n = 1;
    }
    pthread_mutex_unlock(&B.mu);
    return n;
}

int ava1_beginning_cancelled(const uint8_t id[16]) {
    int i, n = 0;
    pthread_mutex_lock(&B.mu);
    for (i = 0; i < AVA1_MAX_JOBS; i++) n |= B.e[i].used && B.e[i].cancelled && memcmp(B.e[i].id, id, 16) == 0;
    pthread_mutex_unlock(&B.mu);
    return n;
}

static int beginning_status(const uint8_t id[16], uint8_t *out, size_t cap, size_t *out_len) {
    static const char listing[] = "listing the source";
    ava1_status_t st;
    ava1_w_t w;
    memset(&st, 0, sizeof st);
    memcpy(st.job_id, id, 16);
    st.has_state = 1;
    st.has_current = 1;
    st.current = (const uint8_t *)listing;
    st.current_len = sizeof listing - 1;
    ava1_w_init(&w, out, cap);
    if (ava1_status_encode(&st, &w) != 0) return AVA1_ERR_INTERNAL;
    *out_len = w.len;
    return AVA1_STATUS_OK;
}

/* ---- console to console (SPEC.md §18) ------------------------------------------- */

#define C2C_LANES 4

typedef struct {
    ava1_job_t *j;
    uint8_t sid[16];
    char host[64];
    uint16_t port;
} c2c_run_t;

static void c2c_cancel_peer(const uint8_t sid[16], const uint8_t job[16]) {
    ava1_job_cancel_t c;
    uint8_t b[64];
    ava1_w_t w;
    memset(&c, 0, sizeof c);
    memcpy(c.job_id, job, 16);
    c.reason = AVA1_ERR_CANCELLED;
    ava1_w_init(&w, b, sizeof b);
    if (ava1_job_cancel_encode(&c, &w) == 0) (void)ava1_server_send(sid, 0, AVA1_TYPE_JOB_CANCEL, 0, 0, b, w.len);
}

/* Watches one send to another console until it ends: a link that drops fails the job (the
 * engine decides whether to try again or carry it itself), a cancel here cancels it there,
 * and the session goes with the job. */
static void *c2c_main(void *arg) {
    c2c_run_t *r = arg;
    ava1_job_t *j = r->j;
    uint64_t again_ms = 0;
    for (;;) {
        uint16_t up[AVA1_MAX_LANES];
        int fin, stop, replaced;
        ava1_job_t *listed = ava1_job_find(j->id);
        replaced = listed && listed != j;
        pthread_mutex_lock(&j->mu);
        fin = j->finished;
        stop = j->stopping || listed != j;
        pthread_mutex_unlock(&j->mu);
        if (listed) ava1_job_put(listed);
        if (fin) break;
        if (stop) {
            /* Replaced (the relay took the job over, under the same id) only hangs up: the job
             * on the other console is the relay's now, and must not be cancelled. */
            if (!replaced) c2c_cancel_peer(r->sid, j->id);
            break;
        }
        if (!ava1_server_alive(r->sid)) ava1_data_fail_soon(j, AVA1_ERR_IO, "the connection to the other console dropped");
        else if (ava1_server_lanes(r->sid, up) < C2C_LANES && ava1_mono_ms() >= again_ms) {
            (void)ava1_server_dial_lanes(r->sid, r->host, r->port, C2C_LANES); /* one broke: nobody else opens it again */
            again_ms = ava1_mono_ms() + 1000;
        }
        ava1_platform_sleep_ms(200);
    }
    ava1_platform_sleep_ms(200); /* the last frames (a JobDone, a JobCancel) go out before the hangup */
    ava1_server_hangup(r->sid);
    ava1_job_put(j);
    free(r);
    return NULL;
}

/* job.c2c.send: dial the other console with its ticket, open the job there as an upload and
 * send it like a download. Answers with the job's Status once it runs. */
static int c2c_send(const uint8_t *body, uint32_t len, const uint8_t peer[32], uint8_t *out, size_t cap,
                    size_t *out_len) {
    ava1_c2c_send_t c;
    ava1_job_open_t o, q;
    ava1_job_open_ack_t ack;
    char host[64], src[AVA1_MAX_PATH + 1], dest[AVA1_MAX_PATH + 1], msg[160] = "", why[200] = "";
    uint8_t sid[16], b[AVA1_MAX_PATH + 128];
    struct stat st;
    ava1_w_t w;
    ava1_job_t *j;
    c2c_run_t *r = NULL;
    int rc;
    if (ava1_c2c_send_decode(body, len, &c) != 0) return AVA1_ERR_PROTOCOL;
    if (c.host_len == 0 || c.host_len >= sizeof host || c.src_len == 0 || c.src_len > AVA1_MAX_PATH ||
        c.dest_len == 0 || c.dest_len > AVA1_MAX_PATH || memchr(c.host, 0, c.host_len) || memchr(c.src, 0, c.src_len) ||
        memchr(c.dest, 0, c.dest_len))
        return AVA1_ERR_PATH;
    memcpy(host, c.host, c.host_len);
    host[c.host_len] = 0;
    memcpy(src, c.src, c.src_len);
    src[c.src_len] = 0;
    memcpy(dest, c.dest, c.dest_len);
    dest[c.dest_len] = 0;
    if (!D.running) return AVA1_ERR_BUSY;
    /* An absolute source with no "..", as for a download (ava1_send_open) and an upload. */
    if (src[0] != '/' || !ava1_path_ok((const uint8_t *)src + 1, c.src_len - 1)) {
        ava1_rpc_msg(out, cap, out_len, "the source is not a valid path");
        return AVA1_ERR_PATH;
    }
    /* may_read first: a denied path must not tell whether it exists. */
    if (!D.cfg.may_read || !D.cfg.may_read(src, (c.flags & AVA1_JF_UNSAFE_READ) != 0)) {
        ava1_rpc_msg(out, cap, out_len, "reading %s is not allowed", src);
        return AVA1_ERR_PATH;
    }
    if (stat(src, &st) != 0) {
        ava1_rpc_msg(out, cap, out_len, "%s: %s", src, strerror(errno));
        return AVA1_ERR_PATH;
    }
    /* A retry of the same job replaces the earlier send (its watcher hangs up), but only a send
     * this device started: any other job under this id is left alone. */
    if ((j = ava1_job_find(c.job_id)) != NULL) {
        int mine;
        pthread_mutex_lock(&j->mu);
        mine = j->c2c && memcmp(j->c2c_by, peer, 32) == 0;
        pthread_mutex_unlock(&j->mu);
        if (mine) ava1_recv_cancel(j);
        ava1_job_put(j);
        if (!mine) {
            ava1_rpc_msg(out, cap, out_len, "another job is running under this id");
            return AVA1_ERR_BUSY;
        }
    }
    if (ava1_server_dial(host, c.port, c.key, c.token, c.job_id, C2C_LANES, sid, why, sizeof why) != 0) {
        ava1_rpc_msg(out, cap, out_len, "%s", why);
        return AVA1_ERR_IO;
    }
    if (ava1_beginning_cancelled(c.job_id)) {
        ava1_server_hangup(sid);
        return AVA1_ERR_CANCELLED;
    }
    memset(&o, 0, sizeof o);
    memcpy(o.job_id, c.job_id, 16);
    o.kind = AVA1_JOB_DOWNLOAD;
    o.flags = c.flags & AVA1_JF_UNSAFE_READ;
    o.root = (const uint8_t *)src;
    o.root_len = (uint16_t)strlen(src);
    o.has_credit = 1; /* no window until the other console's JobOpenAck grants one */
    o.credit = 0;
    if (!(j = ava1_send_open(&o, c.key, NULL, &ack, msg, sizeof msg))) {
        ava1_server_hangup(sid);
        ava1_rpc_msg(out, cap, out_len, "%s", msg[0] ? msg : "the send could not start");
        return ack.status ? ack.status : AVA1_ERR_INTERNAL;
    }
    pthread_mutex_lock(&j->mu);
    j->c2c = 1;
    memcpy(j->c2c_by, peer, 32);
    pthread_mutex_unlock(&j->mu);
    /* The open goes out before the job is attached: its manifest pages follow it on the same
     * connection, so the other console reads them in order. */
    memset(&q, 0, sizeof q);
    memcpy(q.job_id, c.job_id, 16);
    q.kind = AVA1_JOB_UPLOAD;
    q.policy = AVA1_POLICY_REPLACE;
    q.flags = S_ISDIR(st.st_mode) ? 0 : AVA1_JF_SINGLE_FILE;
    q.root = (const uint8_t *)dest;
    q.root_len = (uint16_t)strlen(dest);
    ava1_w_init(&w, b, sizeof b);
    rc = ava1_job_open_encode(&q, &w);
    if (rc == 0) rc = ava1_server_send(sid, 0, AVA1_TYPE_JOB_OPEN, 0, 0, b, w.len);
    if (rc == 0) {
        pthread_mutex_lock(&j->cmu);
        j->emit = net_emit;
        j->emit_ctx = NULL;
        pthread_mutex_unlock(&j->cmu);
        rc = ava1_job_attach(j, sid, NULL);
        if (rc == 0) ava1_data_granted(j, sid); /* its list may follow the JobOpen */
    }
    if (rc == 0) r = calloc(1, sizeof *r);
    if (!r) {
        ava1_recv_cancel(j);
        ava1_job_put(j);
        ava1_server_hangup(sid);
        ava1_rpc_msg(out, cap, out_len, "the other console stopped answering");
        return AVA1_ERR_IO;
    }
    ava1_send_start(j);
    rc = encode_status(j, out, cap, out_len);
    r->j = j; /* the watcher takes our reference */
    memcpy(r->sid, sid, 16);
    snprintf(r->host, sizeof r->host, "%s", host);
    r->port = c.port;
    if (ava1_data_spawn(c2c_main, r) != 0) {
        ava1_recv_cancel(j);
        c2c_cancel_peer(sid, j->id);
        ava1_job_put(j);
        ava1_server_hangup(sid);
        free(r);
        *out_len = 0;
        return AVA1_ERR_INTERNAL;
    }
    return rc;
}

/* job.cancel ends a job behind its peer's back: the session it is attached to is told, or its
 * sender would wait on a job that is gone (the session itself stays up). A receiver ends it
 * with JobDone (SPEC.md §11.7), a sender with JobCancel. A send to another console is its
 * watcher's to end (c2c_main), and a copy has no peer. */
static void tell_cancelled(ava1_job_t *j) {
    uint8_t b[96];
    ava1_w_t w;
    int fin, c2c;
    if (j->kind == AVA1_JOB_COPY) return;
    pthread_mutex_lock(&j->mu);
    fin = j->finished || j->stopping;
    c2c = j->c2c;
    pthread_mutex_unlock(&j->mu);
    if (fin || c2c) return;
    ava1_w_init(&w, b, sizeof b);
    if (j->on_frame) {
        ava1_job_cancel_t c;
        memset(&c, 0, sizeof c);
        memcpy(c.job_id, j->id, 16);
        c.reason = AVA1_ERR_CANCELLED;
        if (ava1_job_cancel_encode(&c, &w) == 0) ava1_job_emit(j, AVA1_TYPE_JOB_CANCEL, 0, b, w.len);
    } else {
        static const char why[] = "cancelled on the console";
        ava1_job_done_t d;
        memset(&d, 0, sizeof d);
        memcpy(d.job_id, j->id, 16);
        d.status = AVA1_ERR_CANCELLED;
        pthread_mutex_lock(&j->mu);
        d.files = j->files_done;
        d.bytes = j->bytes_durable;
        pthread_mutex_unlock(&j->mu);
        d.has_message = 1;
        d.message = (const uint8_t *)why;
        d.message_len = sizeof why - 1;
        if (ava1_job_done_encode(&d, &w) == 0) ava1_job_emit(j, AVA1_TYPE_JOB_DONE, 0, b, w.len);
    }
}

/* JOB_CANCEL's effect on a job the caller holds a reference to. */
static void cancel_job(ava1_job_t *j) {
    if (j->kind == AVA1_JOB_OPKIND) ava1_op_cancel(j); /* an operation: stays listed, finished */
    else {
        j->cancelled = 1; /* no session has it yet: its open answers so (open_now) */
        tell_cancelled(j);
        ava1_recv_cancel(j); /* stops it and unlists it: the journal stays */
    }
}

/* c2c.send: c2c_send, with the id known from its beginning on. */
static int c2c_begin(const uint8_t *body, uint32_t len, const uint8_t peer[32], uint8_t *out, size_t cap, size_t *out_len) {
    ava1_c2c_send_t c;
    beginning_t *b;
    int rc;
    if (ava1_c2c_send_decode(body, len, &c) != 0) return AVA1_ERR_PROTOCOL;
    if (!(b = begin(c.job_id, peer))) return AVA1_ERR_BUSY;
    rc = c2c_send(body, len, peer, out, cap, out_len);
    if (begun(b)) {
        ava1_job_t *j = rc == AVA1_STATUS_OK ? ava1_job_find(c.job_id) : NULL;
        if (j) { /* between the last look and the job */
            cancel_job(j);
            ava1_job_put(j);
        }
        *out_len = 0;
        return AVA1_ERR_CANCELLED;
    }
    return rc;
}

int ava1_job_cancel_any(const uint8_t id[16]) {
    const int begins = beginning(id, NULL, 1);
    ava1_job_t *j = ava1_job_find(id);
    if (!j) return begins ? AVA1_STATUS_OK : AVA1_ERR_UNKNOWN_JOB;
    cancel_job(j);
    ava1_job_put_nowait(j); /* its threads may wait for a drive, and what it left take minutes to remove: nobody waits for that */
    return AVA1_STATUS_OK;
}

/* The local copy or move `id` of this device has ended well and left the table since (its client was away for longer than that
 * keeps it). Its Status then, from its journal: 1, or 0. `c`: only when it is this very one. */
static int copy_ended(const uint8_t id[16], const ava1_job_copy_t *c, const uint8_t peer[32], uint8_t *out, size_t cap, size_t *out_len) {
    char dir[512], src[AVA1_MAX_PATH + 1] = "";
    uint8_t *buf = malloc(AVA1_MAX_PATH + 256), *blob;
    ava1_jnl_open_t o;
    ava1_mstore_t m;
    ava1_status_t st;
    ava1_w_t w;
    size_t len;
    int ok;
    ava1_job_dir(D.cfg.jobs_dir, id, dir, sizeof dir);
    if (c && c->src_len <= AVA1_MAX_PATH) memcpy(src, c->src, c->src_len);
    ok = buf && D.cfg.jobs_dir[0] && ava1_jnl_peek_open(dir, buf, AVA1_MAX_PATH + 256, &o) == 0 && o.kind == AVA1_JOB_COPY && o.has_owner &&
         memcmp(o.owner, peer, 32) == 0 && (!c || (o.root_len == c->dest_len && memcmp(o.root, c->dest, o.root_len) == 0)) && ava1_jnl_ended_ok(dir) == 1 &&
         !ava1_copy_moving(dir, src[0] ? src : NULL); /* else its source is still to be deleted: the client issues it again, and that goes on */
    free(buf);
    if (!ok) return 0;
    memset(&st, 0, sizeof st);
    memcpy(st.job_id, id, 16);
    st.has_state = 1;
    st.state = 1;
    memset(&m, 0, sizeof m);
    if (ava1_manifest_file_read(dir, &blob, &len) == 0) {
        if (ava1_mstore_from_blob(&m, blob, len) == 0) {
            st.files_done = st.files_total = m.files;
            st.bytes_received = st.bytes_durable = st.bytes_total = m.bytes;
        }
        free(blob);
        ava1_mstore_free(&m);
    }
    ava1_w_init(&w, out, cap);
    if (ava1_status_encode(&st, &w) != 0) return 0;
    *out_len = w.len;
    return 1;
}

int ava1_data_rpc(uint16_t method, const uint8_t *body, uint32_t len, uint8_t *out, size_t cap,
                  size_t *out_len) {
    const uint8_t *peer = ava1_server_rpc_peer();
    *out_len = 0;
    switch (method) {
    case AVA1_METHOD_JOB_COPY: {
        ava1_job_copy_t c;
        ava1_mstore_t prepared = { 0 };
        ava1_place_t ps, pd;
        char dest[AVA1_MAX_PATH + 1], src[AVA1_MAX_PATH + 1];
        char msg[160] = "";
        uint16_t st = AVA1_ERR_PATH;
        ava1_job_t *j;
        beginning_t *b;
        int rc, prewalked = 0;
        if (ava1_job_copy_decode(body, len, &c) != 0) return AVA1_ERR_PROTOCOL;
        if (!(b = begin(c.job_id, peer))) return AVA1_ERR_BUSY;
        /* The directory walk may take seconds on a large source. Do it before taking
         * g_open_mu, which also serialises upload JobOpen. Listed jobs need no walk. */
        j = ava1_job_find(c.job_id);
        if (j) ava1_job_put(j);
        else {
            let_go(c.job_id);
            rc = ava1_copy_walk(&c, &prepared, msg, sizeof msg);
            if (rc != AVA1_STATUS_OK) {
                ava1_mstore_free(&prepared);
                if (begun(b)) return AVA1_ERR_CANCELLED;
                /* A move that ended has no source any more, as it should be. */
                if (rc == AVA1_ERR_PATH && (c.flags & AVA1_JF_MOVE) && copy_ended(c.job_id, &c, peer, out, cap, out_len)) return AVA1_STATUS_OK;
                if (msg[0]) ava1_rpc_msg(out, cap, out_len, "%s", msg);
                return rc;
            }
            prewalked = 1;
        }
        memcpy(dest, c.dest, c.dest_len <= AVA1_MAX_PATH ? c.dest_len : 0);
        dest[c.dest_len <= AVA1_MAX_PATH ? c.dest_len : 0] = 0;
        memcpy(src, c.src, c.src_len <= AVA1_MAX_PATH ? c.src_len : 0);
        src[c.src_len <= AVA1_MAX_PATH ? c.src_len : 0] = 0; /* an embedded NUL only shortens it: copy_open refuses the path */
        if (prewalked && !(c.flags & AVA1_JF_OVERWRITE) && dest[0] == '/' && !ava1_copy_roots_touch(src, dest)) ava1_copy_make_room(dest, c.job_id); /* here: it can take minutes */
        ava1_place_of(src, &ps);
        ava1_place_of(dest, &pd);
        /* The open lock is what makes the destination check race-free: ava1_recv_open
         * writes j->root under it (open_now, same rule). */
        pthread_mutex_lock(&g_open_mu);
        if (c.dest_len <= AVA1_MAX_PATH) {
            /* A move also takes its source out of the tree: no running writer (upload or
             * copy) may be writing into it, nor another move reading from it. */
            if (root_in_use(c.job_id, dest, &pd, 0) || ((c.flags & AVA1_JF_MOVE) && src[0] && root_in_use(c.job_id, src, &ps, 1))) {
                pthread_mutex_unlock(&g_open_mu);
                ava1_mstore_free(&prepared);
                (void)begun(b);
                ava1_rpc_msg(out, cap, out_len, "another transfer is writing there, or has not finished its files yet; try again");
                return AVA1_ERR_BUSY;
            }
            if (ava1_beginning_cancelled(c.job_id)) {
                j = NULL;
                st = AVA1_ERR_CANCELLED;
            } else
            j = ava1_copy_open(&c, peer, prewalked ? &prepared : NULL, &st, msg, sizeof msg);
        } else {
            j = NULL;
        }
        pthread_mutex_unlock(&g_open_mu);
        ava1_mstore_free(&prepared);
        if (begun(b) && j) { /* between the look above and the job: nobody else will cancel it */
            cancel_job(j);
            ava1_job_put(j);
            return AVA1_ERR_CANCELLED;
        }
        if (!j) { /* why, in words, as job.discard says it */
            if (cap && msg[0]) {
                snprintf((char *)out, cap, "%s", msg);
                *out_len = strlen((char *)out);
            }
            return st;
        }
        rc = encode_status(j, out, cap, out_len);
        ava1_job_put(j);
        return rc;
    }
    case AVA1_METHOD_JOB_STATUS:
    case AVA1_METHOD_JOB_CANCEL: {
        ava1_job_ref_t r;
        ava1_job_t *j;
        int st = AVA1_STATUS_OK, copy = 0, i;
        if (ava1_job_ref_decode(body, len, &r) != 0) return AVA1_ERR_PROTOCOL;
        {
            /* A cancel marks what is beginning first, and then looks for the job: whatever becomes one between the two sees the mark, and
             * a second listing under the same id stops too. A status looks at the jobs again after that list, for the same reason. */
            const int begins = beginning(r.job_id, peer, method == AVA1_METHOD_JOB_CANCEL);
            j = ava1_job_find(r.job_id);
            if (!j && begins) {
                if (method == AVA1_METHOD_JOB_CANCEL) return AVA1_STATUS_OK;
                return beginning_status(r.job_id, out, cap, out_len);
            }
            if (!j && !(j = ava1_job_find(r.job_id)))
                return method == AVA1_METHOD_JOB_STATUS && copy_ended(r.job_id, NULL, peer, out, cap, out_len) ? AVA1_STATUS_OK : AVA1_ERR_UNKNOWN_JOB;
        }
        /* A transfer (an upload, a download, a send to another console) answers any paired device,
         * so another one can watch or take it over (#444, CAP_SHARED_JOBS); an operation or a local
         * copy only its owner. Only a fully paired session reaches an RPC. */
        if (memcmp(j->owner, peer, 32) != 0 && !(j->c2c && memcmp(j->c2c_by, peer, 32) == 0) &&
            (!ava1_server_has_cap(AVA1_CAP_SHARED_JOBS) || (j->kind != AVA1_JOB_UPLOAD && j->kind != AVA1_JOB_DOWNLOAD))) {
            ava1_job_put(j);
            return AVA1_ERR_UNKNOWN_JOB;
        }
        if (method == AVA1_METHOD_JOB_STATUS) {
            int fin = j->kind == AVA1_JOB_OPKIND && ava1_op_finished_before(j); /* before encoding */
            int over = j->kind == AVA1_JOB_COPY && j->finished && !ava1_copy_ending(j);
            st = encode_status(j, out, cap, out_len);
            if (st == AVA1_STATUS_OK && j->kind == AVA1_JOB_OPKIND) ava1_op_status_delivered(j, fin);
            if (st == AVA1_STATUS_OK && over) j->end_told = 1; /* it stays listed, until the table is full */
        } else {
            copy = j->kind == AVA1_JOB_COPY;
            cancel_job(j);
        }
        ava1_job_put_nowait(j); /* the last one joins its threads and removes what is unfinished */
        /* A copy's unfinished files go with it, and who asks looks for them next. Not for ever: its drive may not answer. */
        for (i = 0; copy && i < 400 && ava1_job_retiring(r.job_id) && D.running; i++) ava1_platform_sleep_ms(20);
        return st;
    }
    case AVA1_METHOD_JOB_RUN:
        return ava1_op_run_rpc(body, len, peer, out, cap, out_len);
    case AVA1_METHOD_JOB_LIST:
        return ava1_op_list_rpc(peer, out, cap, out_len);
    case AVA1_METHOD_DISK_CALIBRATE:
        return ava1_calibrate(body, len, out, cap, out_len);
    case AVA1_METHOD_C2C_ALLOW: {
        ava1_c2c_allow_t a;
        ava1_c2c_ticket_t t;
        char root[AVA1_MAX_PATH + 1];
        ava1_w_t w;
        if (ava1_c2c_allow_decode(body, len, &a) != 0) return AVA1_ERR_PROTOCOL;
        if (a.root_len == 0 || a.root_len > AVA1_MAX_PATH || memchr(a.root, 0, a.root_len)) return AVA1_ERR_PATH;
        memcpy(root, a.root, a.root_len);
        root[a.root_len] = 0;
        memset(&t, 0, sizeof t);
        /* The job will be the asking device's own: it reads its status and resumes it either way. */
        if (ava1_server_c2c_allow(a.key, a.job_id, peer, root, t.token) != 0) return AVA1_ERR_INTERNAL;
        ava1_w_init(&w, out, cap);
        if (ava1_c2c_ticket_encode(&t, &w) != 0) return AVA1_ERR_INTERNAL;
        *out_len = w.len;
        return AVA1_STATUS_OK;
    }
    case AVA1_METHOD_C2C_SEND:
        return c2c_begin(body, len, peer, out, cap, out_len);
    case AVA1_METHOD_JOB_PARKED:
        return ava1_parked_list(peer, body, len, out, cap, out_len);
    case AVA1_METHOD_JOB_DISCARD:
        return ava1_parked_discard(peer, body, len, out, cap, out_len);
    default:
        return -1; /* not ours: the embedder's handler runs (ava1_glue.c) */
    }
}

/* ---- control frames ---------------------------------------------------------------- */

uint32_t ava1_data_test_cancel_delay_ms; /* tests: the cancel's thread is slow to start */
static void *cancel_main(void *arg) {
    ava1_job_t *j = arg;
    if (ava1_data_test_cancel_delay_ms) ava1_platform_sleep_ms(ava1_data_test_cancel_delay_ms);
    ava1_recv_cancel(j); /* stops it (the journal stays); may join its threads */
    ava1_job_put(j);
    return NULL;
}

static int route(const uint8_t sid[16], const uint8_t peer[32], uint8_t type, const uint8_t *body, size_t len);

static void download_cancelled(const uint8_t sid[16], const uint8_t peer[32], const uint8_t *body, size_t len) {
    ava1_job_cancel_t c;
    if (ava1_job_cancel_decode(body, len, &c) == 0) ava1_send_cancelled(&c, sid, peer);
}

static void *open_main(void *arg) {
    opening_t *o = arg;
    uint8_t sid[16], peer[32];
    memcpy(sid, o->sid, 16);
    memcpy(peer, o->peer, 32);
    for (;;) {
        ava1_inframe_t *f;
        pthread_mutex_lock(&O.mu);
        f = o->head;
        if (f) {
            o->head = f->next;
            if (!o->head) o->tail = NULL;
            o->bytes -= f->len;
            o->cancels -= user_cancels(f->type, f->body, f->len);
        } else {
            o->used = 0; /* from here on, frames for this job go to it directly */
        }
        pthread_mutex_unlock(&O.mu);
        if (!f) break;
        if (f->type == AVA1_TYPE_JOB_OPEN) {
            open_now(o, sid, peer, f->body, f->len);
        } else if (f->type == AVA1_TYPE_RESUME) {
            /* It takes the job over, as a JobOpen does: never for a session that has ended (open_now). */
            pthread_mutex_lock(&g_open_mu);
            if (ava1_server_alive(sid)) {
                (void)route(sid, peer, f->type, f->body, f->len);
                if (!ava1_server_alive(sid)) ava1_job_park_session(sid); /* it ended meanwhile, before the job was its */
            }
            pthread_mutex_unlock(&g_open_mu);
        } else {
            (void)route(sid, peer, f->type, f->body, f->len);
        }
        ava1_ctl_give(f->len); /* no longer queued: the global control cap */
        free_frame(f);
    }
    return NULL;
}

/* Caller holds O.mu. 0, -1 = no memory, -2 = past the global control cap (or the queue's
 * own bound). On -2 nothing was charged. */
static int open_append(opening_t *o, uint8_t type, const uint8_t *body, size_t len) {
    ava1_inframe_t *f;
    if (o->bytes + len > OPEN_CTL_MAX || ava1_ctl_take(len) != 0) return -2;
    if (!(f = calloc(1, sizeof *f))) {
        ava1_ctl_give(len);
        return -1;
    }
    if (!(f->body = malloc(len ? len : 1))) {
        ava1_ctl_give(len);
        free(f);
        return -1;
    }
    memcpy(f->body, body, len);
    f->type = type;
    f->len = len;
    if (o->tail) o->tail->next = f;
    else o->head = f;
    o->tail = f;
    o->bytes += len;
    o->cancels += user_cancels(type, body, len);
    return 0;
}

/* ---- control frames ---------------------------------------------------------------- */

/* A control frame for an existing job (any thread; it never waits on the job). */
static int route(const uint8_t sid[16], const uint8_t peer[32], uint8_t type, const uint8_t *body, size_t len) {
    ava1_job_t *j = ava1_job_find(body);
    int rc = 0;
    if (!j) {
        if (type == AVA1_TYPE_RESUME) post_unknown_map(sid, body); /* SPEC.md §11.5: open it */
        return 0;                                                  /* a late frame for a job that is gone */
    }
    if (memcmp(j->owner, peer, 32) != 0) { /* never another device's job */
        if (type == AVA1_TYPE_RESUME) post_unknown_map(sid, body);
        ava1_job_put_nowait(j);
        return 0;
    }
    if (type == AVA1_TYPE_RESUME) ava1_log_job_event("resume", j, AVA1_STATUS_OK);
    if (j->on_frame) { /* a sender job: the receiving peer's acks and map */
        if (type != AVA1_TYPE_RESUME) { /* a late frame of an ended session is not about this one's job */
            int other;
            pthread_mutex_lock(&j->cmu);
            other = j->attached && memcmp(j->sid, sid, 16) != 0;
            pthread_mutex_unlock(&j->cmu);
            if (other) {
                ava1_job_put_nowait(j);
                return 0;
            }
        }
        /* A Resume re-attaches it: the new session's lanes that came up before the attach
         * never told the job, so its writers start here (as after a JobOpen's attach). */
        if (type == AVA1_TYPE_RESUME && ava1_job_attach(j, sid, NULL) == 0) {
            ava1_data_granted(j, sid); /* there is no answer to wait for */
            ava1_send_start(j);
        }
        rc = j->on_frame(j, type, body, len);
        ava1_job_put_nowait(j);
        return rc;
    }
    switch (type) {
    case AVA1_TYPE_RESUME:
        /* ava1_job_attach uses ava1_job_attach_sid: the in-hand equivalent of
         * ava1_job_find_attach (the same listed check under the same lock), since this
         * frame already holds the job's reference. */
        {
            /* SPEC.md §11.5: a Resume restarts the window like a JobOpen's ack does — the
             * sender's allowance is exactly what is free now (the grant minus what the job
             * still holds), sent as a Credit. */
            uint64_t grant;
            if (ava1_job_attach(j, sid, &grant) != 0) {
                post_unknown_map(sid, body);
            } else {
                if (grant) post_credit(sid, j->id, grant);
                ava1_data_granted(j, sid);
                inbox_add(j, type, body, len);
            }
        }
        break;
    case AVA1_TYPE_JOB_CANCEL: {
        /* A cancel reaches a parked job or one attached to the session it came on: a late one
         * from an earlier session (a direct send the relay has since taken over) must not
         * stop the job another session now drives. */
        int other;
        pthread_mutex_lock(&j->cmu);
        other = j->attached && memcmp(j->sid, sid, 16) != 0;
        pthread_mutex_unlock(&j->cmu);
        if (!other) {
            ava1_job_cancel_t c; /* its sender gave up on a block or file that never arrived right (SPEC.md §13.6) */
            if (ava1_job_cancel_decode(body, len, &c) == 0 && c.reason == AVA1_ERR_VERIFY)
                ava1_log_job_event("damaged-gave-up", j, AVA1_ERR_VERIFY);
        }
        if (!other && j->kind != AVA1_JOB_COPY) j->stopping = 1; /* now, not on the thread: a JobOpen right behind this must not take the job up */
        if (!other && ava1_data_spawn(cancel_main, j) == 0) return 0; /* the thread has our reference */
        break;
    }
    case AVA1_TYPE_MANIFEST_PAGE:
    case AVA1_TYPE_MANIFEST_END:
    case AVA1_TYPE_FILE_ROOT: {
        /* Only the session the job is attached to may feed it: another session's
         * pipelined pages (say, after a refused open for another destination) must not
         * reach this job's manifest. */
        int mine;
        pthread_mutex_lock(&j->cmu);
        mine = j->attached && memcmp(j->sid, sid, 16) == 0;
        pthread_mutex_unlock(&j->cmu);
        if (mine) inbox_add(j, type, body, len);
        break;
    }
    case AVA1_TYPE_SKIP_PROGRESS: {
        /* SPEC.md §12.8: the sender is reading past data this job already holds (a solid
         * archive decoded from its start on resume). It is progress for the watchdog, and
         * nothing else: no inbox entry, no reply. Only from the session the job is
         * attached to. */
        pthread_mutex_lock(&j->cmu);
        if (j->attached && memcmp(j->sid, sid, 16) == 0) j->frames_in++;
        pthread_mutex_unlock(&j->cmu);
        break;
    }
    default:
        break; /* nothing else is for a receiver */
    }
    ava1_job_put_nowait(j);
    return 0;
}

/* A malformed frame of the job conversation closes the session (as any malformed frame). */
static int well_formed(uint8_t type, const uint8_t *body, size_t len) {
    union {
        ava1_job_open_t o;
        ava1_manifest_page_t p;
        ava1_manifest_end_t e;
        ava1_resume_t r;
        ava1_file_root_t f;
        ava1_job_cancel_t c;
        ava1_skip_progress_t s;
        ava1_source_changed_t h;
    } u;
    switch (type) {
    case AVA1_TYPE_JOB_OPEN: return ava1_job_open_decode(body, len, &u.o) == 0;
    case AVA1_TYPE_MANIFEST_PAGE: return ava1_manifest_page_decode(body, len, &u.p) == 0;
    case AVA1_TYPE_MANIFEST_END: return ava1_manifest_end_decode(body, len, &u.e) == 0;
    case AVA1_TYPE_RESUME: return ava1_resume_decode(body, len, &u.r) == 0;
    case AVA1_TYPE_FILE_ROOT: return ava1_file_root_decode(body, len, &u.f) == 0;
    case AVA1_TYPE_JOB_CANCEL: return ava1_job_cancel_decode(body, len, &u.c) == 0;
    case AVA1_TYPE_SKIP_PROGRESS: return ava1_skip_progress_decode(body, len, &u.s) == 0;
    case AVA1_TYPE_SOURCE_CHANGED: return ava1_source_changed_decode(body, len, &u.h) == 0; /* the sender's own to tell */
    default: return 1;
    }
}

/* Reader thread: decode, route, queue. Nothing here waits for a job or a disk. */
static int data_on_control(const uint8_t sid[16], const uint8_t peer[32], uint8_t type, uint8_t flags,
                           const uint8_t *body, size_t len) {
    int i, slot = -1, rc = 0, queued = 0;
    (void)flags;
    if (!D.running) return 0;
    if (len < 16 || !well_formed(type, body, len)) {
        ava1_server_end_note(AVA1_END_PROTOCOL, 0, "a malformed data-plane control frame");
        return 1;
    }
    pthread_mutex_lock(&O.mu);
    for (i = 0; i < AVA1_MAX_JOBS; i++) {
        opening_t *o = &O.o[i];
        if (o->used && memcmp(o->id, body, 16) == 0 && memcmp(o->sid, sid, 16) == 0) {
            rc = open_append(o, type, body, len);
            if (rc == -2) { /* the global control cap: the open itself will be refused BUSY */
                o->refused = 1;
                o->refuse_status = AVA1_ERR_BUSY;
                snprintf(o->refuse_msg, sizeof o->refuse_msg, "too many control messages are queued");
            } else if (rc == -1) { /* no memory for a pipelined frame: refused INTERNAL */
                o->refused = 1;
                o->refuse_status = AVA1_ERR_INTERNAL;
                snprintf(o->refuse_msg, sizeof o->refuse_msg, "out of memory");
            }
            queued = 1;
            break;
        }
        if (!o->used && slot < 0) slot = i;
    }
    if (queued && type == AVA1_TYPE_JOB_CANCEL) download_cancelled(sid, peer, body, len); /* its folder is being listed */
    if (!queued && (type == AVA1_TYPE_JOB_OPEN || type == AVA1_TYPE_RESUME)) {
        const int resume = type == AVA1_TYPE_RESUME;
        if (slot < 0) {
            pthread_mutex_unlock(&O.mu);
            if (resume) post_unknown_map(sid, body); /* it opens the job then */
            else refuse_open(sid, body, len, AVA1_ERR_BUSY, "too many jobs are opening");
            return 0;
        }
        memset(&O.o[slot], 0, sizeof O.o[slot]);
        memcpy(O.o[slot].id, body, 16);
        memcpy(O.o[slot].sid, sid, 16);
        memcpy(O.o[slot].peer, peer, 32);
        rc = open_append(&O.o[slot], type, body, len);
        if (rc != 0) {
            pthread_mutex_unlock(&O.mu);
            if (resume) post_unknown_map(sid, body);
            else refuse_open(sid, body, len, rc == -2 ? AVA1_ERR_BUSY : AVA1_ERR_INTERNAL,
                        rc == -2 ? "too many control messages are queued" : "out of memory");
            return 0;
        }
        O.o[slot].used = 1;
        pthread_mutex_unlock(&O.mu);
        if (ava1_data_spawn(open_main, &O.o[slot]) != 0) {
            size_t give;
            pthread_mutex_lock(&O.mu);
            give = O.o[slot].bytes;
            O.o[slot].bytes = 0;
            while (O.o[slot].head) {
                ava1_inframe_t *f = O.o[slot].head;
                O.o[slot].head = f->next;
                free_frame(f);
            }
            O.o[slot].used = 0;
            pthread_mutex_unlock(&O.mu);
            if (give) ava1_ctl_give(give);
            if (resume) post_unknown_map(sid, body);
            else refuse_open(sid, body, len, AVA1_ERR_INTERNAL, "cannot start a thread");
        }
        return 0;
    }
    pthread_mutex_unlock(&O.mu);
    if (queued) return 0; /* queued, or the refusal flag is set for the open thread */
    return route(sid, peer, type, body, len);
}

/* ---- lanes ------------------------------------------------------------------------- */

typedef struct {
    const uint8_t *sid;
    uint64_t bound;
    int any;
} bound_t;

static void bound_each(ava1_job_t *j, void *ctx) {
    bound_t *b = ctx;
    uint64_t g;
    if (!j->attached || memcmp(j->sid, b->sid, 16) != 0) return;
    pthread_mutex_lock(&j->cmu);
    g = j->w_grant;
    pthread_mutex_unlock(&j->cmu);
    b->any = 1;
    if (g > b->bound) b->bound = g;
}

/* Before the body is read. The header names no job (the id is inside the sealed body), so
 * the bound here is the largest credit any job of this session was granted; the exact
 * per-job check follows in on_lane, before anything is done with the frame. The global
 * budget bounds what all readers hold at once. */
static int data_admit(const uint8_t sid[16], uint16_t lane, size_t len) {
    bound_t b;
    int ok;
    if (!D.running) {
        ava1_server_end_note(AVA1_END_DATA_REFUSED, 0, "the data layer is not running");
        return 1;
    }
    memset(&b, 0, sizeof b);
    b.sid = sid;
    ava1_job_foreach(bound_each, &b);
    if (b.any && len > b.bound) {
        ava1_server_end_note(AVA1_END_CREDIT, 0, "a frame larger than any credit granted");
        post_error(sid, lane, AVA1_ERR_CREDIT, "a frame larger than the credit granted");
        return 1;
    }
    pthread_mutex_lock(&D.mu);
    ok = D.admitted + len <= D.cfg.budget;
    if (ok) D.admitted += len;
    pthread_mutex_unlock(&D.mu);
    if (!ok) {
        ava1_server_end_note(AVA1_END_CREDIT, 0, "too much data in flight (the data budget is spent)");
        post_error(sid, lane, AVA1_ERR_CREDIT, "too much data in flight");
    }
    return ok ? 0 : 1;
}

/* A lane data frame, in memory. Credit is charged to its job, Received goes out at once
 * (SPEC.md §12.3), and the frame waits in the job until its feeder takes it. */
static int data_on_lane(const uint8_t sid[16], uint16_t lane, uint8_t type, uint32_t seq, uint8_t *body,
                        size_t len) {
    ava1_job_t *j;
    ava1_inframe_t *f;
    int take, over = 0;
    pthread_mutex_lock(&D.mu);
    D.admitted -= len;
    pthread_mutex_unlock(&D.mu);
    if (!body) return 0;
    if (len < 16 || (type != AVA1_TYPE_CHUNK && type != AVA1_TYPE_BUNDLE) || !(j = ava1_job_find(body))) {
        (void)ava1_frame_free(body, ava1_frame_cap(len));
        return 0; /* a frame for a job that is gone: its credit died with it */
    }
    f = calloc(1, sizeof *f);
    if (ava1_data_test_lane_alloc_fail) {
        free(f);
        f = NULL;
    }
    pthread_mutex_lock(&j->cmu);
    if (!f) {
        /* No memory for the frame: Received has not gone out (it is posted only after the
         * alloc succeeds), but the job still cannot recover the frame, so it ends (the
         * feeder records the failure: readers never take j->mu). */
        j->in_oom = 1;
        pthread_cond_broadcast(&j->ccv);
        pthread_mutex_unlock(&j->cmu);
        (void)ava1_frame_free(body, ava1_frame_cap(len));
        ava1_job_put_nowait(j);
        return 0;
    }
    take = j->attached && memcmp(j->sid, sid, 16) == 0 && !j->on_frame && !(j->ready && of_an_earlier_run(j, seq));
    if (take && len > j->w_avail) {
        over = 1;
        take = 0;
    }
    if (take) {
        j->w_avail -= len;
        j->frames_in++;
        f->gen = j->att_gen;
    }
    pthread_mutex_unlock(&j->cmu);
    if (!take) {
        free(f);
        (void)ava1_frame_free(body, ava1_frame_cap(len));
        ava1_job_put_nowait(j);
        if (!over) return 0;
        ava1_server_end_note(AVA1_END_CREDIT, 0, "a frame over its job's credit");
        post_error(sid, lane, AVA1_ERR_CREDIT, "the frame exceeds the credit granted");
        return 1; /* SPEC.md §12.4: the lane closes; the session and the job stay */
    }
    post_received(sid, j->id, lane, seq); /* before any disk work */
    f->type = type;
    f->lane = lane;
    f->seq = seq;
    f->len = len;
    f->body = body;
    f->cap = ava1_frame_cap(len);
    pthread_mutex_lock(&j->cmu);
    take = j->att_gen == f->gen; /* else the job has a new session since: this one's frames are gone, too */
    if (take) {
        if (j->held_tail) j->held_tail->next = f;
        else j->held_head = f;
        j->held_tail = f;
        if (j->ready) pthread_cond_broadcast(&j->ccv);
    }
    pthread_mutex_unlock(&j->cmu);
    if (!take) free_frame(f);
    ava1_job_put_nowait(j);
    return 0;
}

typedef struct {
    const uint8_t *sid;
    uint16_t lane;
    int up;
} lane_ev_t;

/* Under the table lock: counters and the sender's hook only (it marks state). */
static void lane_each(ava1_job_t *j, void *ctx) {
    lane_ev_t *e = ctx;
    if (!j->attached || memcmp(j->sid, e->sid, 16) != 0) return;
    if (e->up) ++j->lanes;
    else if (j->lanes) --j->lanes;
    if (j->on_lane_change) j->on_lane_change(j, e->lane, e->up);
}

static void data_on_lane_change(const uint8_t sid[16], uint16_t lane, int up) {
    lane_ev_t e = { sid, lane, up };
    ava1_job_foreach(lane_each, &e);
}

static void data_on_session_end(const uint8_t sid[16]) { ava1_job_park_session(sid); }

static const ava1_data_hooks_t HOOKS = {
    data_on_control, data_admit, data_on_lane, data_on_lane_change, data_on_session_end,
};

const ava1_data_hooks_t *ava1_data_hooks(void) { return &HOOKS; }
