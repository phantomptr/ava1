#include "ava1_job.h"
#include "ava1_frame.h"

#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "ava1_apply.h"
#include "ava1_copy.h"
#include "ava1_data.h"
#include "ava1_internal.h"
#include "ava1_op.h"
#include "ava1_platform.h"
#include "ava1_thread.h"

static struct {
    pthread_mutex_t mu;
    ava1_job_t *jobs[AVA1_MAX_JOBS];
    /* Ids that left the table but whose destroy may still be running (threads joined,
     * journal closed): a create of the same id must not touch the job's directory until
     * the destroy finished. Cleared when the job's last reference is dropped. */
    uint8_t retiring[2 * AVA1_MAX_JOBS][16];
    /* Its destination while its destroy still has files open there (an upload) or clears it (a cancelled copy); or NULL */
    char *retiring_root[2 * AVA1_MAX_JOBS];
    ava1_place_t retiring_place[2 * AVA1_MAX_JOBS];
    uint8_t retiring_copy[2 * AVA1_MAX_JOBS]; /* it is a copy's */
    unsigned retiring_n;
} T = { .mu = PTHREAD_MUTEX_INITIALIZER };

/* Caller holds T.mu. */
static void retiring_add(const ava1_job_t *j) {
    const uint8_t *id = j->id;
    unsigned i;
    for (i = 0; i < T.retiring_n; i++)
        if (memcmp(T.retiring[i], id, 16) == 0) return;
    /* Full: unreachable by construction. `create` lists a job only while fewer than
     * AVA1_MAX_JOBS ids are retiring (an eviction included, see there), and at most
     * AVA1_MAX_JOBS jobs are listed, so at most 2 * AVA1_MAX_JOBS - 1 ids ever retire at once. */
    if (T.retiring_n < 2 * AVA1_MAX_JOBS) {
        T.retiring_copy[T.retiring_n] = j->kind == AVA1_JOB_COPY;
        T.retiring_place[T.retiring_n] = j->root_place;
        T.retiring_root[T.retiring_n] = (j->discard_parts || j->kind == AVA1_JOB_UPLOAD) && j->root[0] ? strdup(j->root) : NULL;
        memcpy(T.retiring[T.retiring_n++], id, 16);
    }
}

/* Caller holds T.mu. */
static void retiring_clear(const uint8_t id[16]) {
    unsigned i;
    for (i = 0; i < T.retiring_n; i++)
        if (memcmp(T.retiring[i], id, 16) == 0) {
            free(T.retiring_root[i]);
            T.retiring_root[i] = T.retiring_root[--T.retiring_n];
            T.retiring_copy[i] = T.retiring_copy[T.retiring_n];
            T.retiring_place[i] = T.retiring_place[T.retiring_n];
            memcpy(T.retiring[i], T.retiring[T.retiring_n], 16);
            return;
        }
}

int ava1_job_root_of(const uint8_t id[16], int *copy, char *out, size_t cap) {
    const char *root = NULL;
    unsigned i;
    int n = 0;
    pthread_mutex_lock(&T.mu);
    for (i = 0; !root && i < AVA1_MAX_JOBS; i++)
        if (T.jobs[i] && memcmp(T.jobs[i]->id, id, 16) == 0) {
            root = T.jobs[i]->root;
            *copy = T.jobs[i]->kind == AVA1_JOB_COPY;
        }
    for (i = 0; !root && i < T.retiring_n; i++)
        if (memcmp(T.retiring[i], id, 16) == 0) {
            root = T.retiring_root[i];
            *copy = T.retiring_copy[i];
        }
    if (root && root[0]) n = snprintf(out, cap, "%s", root);
    pthread_mutex_unlock(&T.mu);
    return n > 0 && (size_t)n < cap;
}

int ava1_job_retiring(const uint8_t id[16]) {
    unsigned i;
    int hit = 0;
    pthread_mutex_lock(&T.mu);
    for (i = 0; i < T.retiring_n && !hit; i++) hit = memcmp(T.retiring[i], id, 16) == 0;
    pthread_mutex_unlock(&T.mu);
    return hit;
}

int ava1_job_root_retiring(const uint8_t id[16], const char *root, const ava1_place_t *at) {
    struct {
        char *root;
        ava1_place_t place;
    } *r;
    unsigned i, n = 0;
    int hit = 0;
    /* Compared without the lock: that may ask the drive, which may have to wake up, and every frame's job lookup waits
     * for this lock. */
    pthread_mutex_lock(&T.mu);
    r = T.retiring_n ? malloc(T.retiring_n * sizeof *r) : NULL;
    if (T.retiring_n && !r) hit = 1; /* no memory to look: in use */
    for (i = 0; r && i < T.retiring_n; i++) {
        if (!T.retiring_root[i] || memcmp(T.retiring[i], id, 16) == 0) continue;
        r[n].place = T.retiring_place[i];
        if (!(r[n++].root = strdup(T.retiring_root[i]))) hit = 1;
    }
    pthread_mutex_unlock(&T.mu);
    for (i = 0; i < n; i++) {
        if (!hit) hit = ava1_places_touch(r[i].root, &r[i].place, root, at);
        free(r[i].root);
    }
    free(r);
    return hit;
}

/* Control-frame bytes queued for jobs, all jobs together. */
static uint64_t g_ctl;

int ava1_ctl_take(size_t len) {
    uint64_t cap = ava1_data_cfg()->ctl_cap ? ava1_data_cfg()->ctl_cap : AVA1_CTL_CAP;
    uint64_t cur = __atomic_load_n(&g_ctl, __ATOMIC_RELAXED);
    for (;;) {
        if (cur + len > cap) return -1;
        if (__atomic_compare_exchange_n(&g_ctl, &cur, cur + len, 0, __ATOMIC_RELAXED, __ATOMIC_RELAXED))
            return 0;
    }
}

void ava1_ctl_give(size_t len) { (void)__atomic_sub_fetch(&g_ctl, len, __ATOMIC_RELAXED); }

ava1_job_t *ava1_job_find(const uint8_t id[16]) {
    ava1_job_t *j = NULL;
    int i;
    pthread_mutex_lock(&T.mu);
    for (i = 0; i < AVA1_MAX_JOBS; i++)
        if (T.jobs[i] && memcmp(T.jobs[i]->id, id, 16) == 0) {
            j = T.jobs[i];
            j->refs++;
            break;
        }
    pthread_mutex_unlock(&T.mu);
    return j;
}

/* An upload or download that ended and has nothing left to settle: what it still holds (its threads, its
 * slot) serves only a late Status or a reopen, and a reopen replays its journal (an upload) or starts over (a
 * download). A copy, an operation and a send to another console keep their own rules: their status is read
 * by job id after they end. `concluded_ms` (set after `finished`, once the job's JobDone is out: its last commit
 * and journal append are behind it) and `unswept_n` are read without j->mu, as in the reaper. */
/* A session that opened an ended job again is told how it ended once its file list is here, and that may take longer
 * than an ended job stays. Bounded: a session that never sends its list is not waited for. */
static int owes_answer(ava1_job_t *j, uint64_t now_ms, uint64_t most) {
    int owes;
    pthread_mutex_lock(&j->cmu);
    owes = j->kind == AVA1_JOB_UPLOAD && j->attached && j->answer_gen != j->att_gen && now_ms < j->att_ms + most;
    pthread_mutex_unlock(&j->cmu);
    return owes;
}

static int transfer_ended(const ava1_job_t *j) {
    return (j->kind == AVA1_JOB_UPLOAD || j->kind == AVA1_JOB_DOWNLOAD) && !j->c2c &&
           j->concluded_ms && !j->unswept_n &&
           /* durable-by-log: settled too, or its last Status{unswept=0} (which the sender waits for) and
            * the pack segments' removal are still to come between unswept_n reaching 0 and `settled` */
           (!j->npsegs || j->settled);
}

/* The caller read `now` before it had the table: a job stamped since is 0 ms old, not 2^64. */
static uint64_t parked_for(uint64_t now, uint64_t at) { return now > at ? now - at : 0; }

/* A local copy that ended, and whose client knows that or has not asked for it in a minute. */
#define COPY_UNASKED_MS 60000u
static int copy_over(const ava1_job_t *j, uint64_t now) {
    return j->kind == AVA1_JOB_COPY && j->finished && !ava1_copy_ending(j) && !j->unswept_n &&
           (j->end_told || j->op_delivered || parked_for(now, j->parked_at_ms) > COPY_UNASKED_MS);
}

/* Caller holds T.mu, and the table is full: the ended transfer or copy nobody else holds (only the table's
 * reference) that ended longest ago, or -1. A session runs job after job (the Files screen sends, or copies, a pick of
 * files one job each, #475), so its ended jobs must make room for the next one rather than answer BUSY. */
static int evictable_locked(void) {
    const uint64_t now = ava1_mono_ms();
    uint64_t at = 0;
    int i, best = -1;
    for (i = 0; i < AVA1_MAX_JOBS; i++) {
        ava1_job_t *j = T.jobs[i];
        const int copy = j && copy_over(j, now);
        /* A download no session drives: nothing of it is lost, its next JobOpen starts it over in any case (take_id). */
        const int left = j && j->kind == AVA1_JOB_DOWNLOAD && !j->c2c && !j->attached && j->parked_at_ms;
        uint64_t ended;
        if (!j || j->refs != 1 || (!copy && !left && (!transfer_ended(j) || owes_answer(j, now, AVA1_PARK_MS)))) continue;
        ended = copy || left ? j->parked_at_ms : j->concluded_ms;
        if (best >= 0 && ended >= at) continue;
        best = i;
        at = ended;
    }
    return best;
}

static void unlist(ava1_job_t *j);

static ava1_job_t *create(const uint8_t id[16], const uint8_t owner[32], const uint8_t *sid) {
    ava1_job_t *j = calloc(1, sizeof *j);
    ava1_job_t *evicted = NULL;
    int i, slot = -1;
    if (!j) return NULL;
    memcpy(j->id, id, 16);
    memcpy(j->owner, owner, 32);
    j->refs = 2; /* the table's and the caller's */
    j->jnl.fd = -1;
    ava1_disk_read(&j->disk);
    j->log_small = ava1_data_log_small(); /* once: a job is consistently logged or consistently per-file */
    if (sid) {
        memcpy(j->sid, sid, 16);
        j->attached = 1;
    } else {
        j->parked_at_ms = ava1_mono_ms(); /* nobody holds it yet: it ages like a parked job */
    }
    pthread_mutex_init(&j->mu, NULL);
    pthread_mutex_init(&j->jnl_mu, NULL);
    pthread_mutex_init(&j->pack_mu, NULL);
    pthread_cond_init(&j->cv, NULL);
    pthread_cond_init(&j->rb_cv, NULL);
    pthread_mutex_init(&j->cmu, NULL);
    pthread_cond_init(&j->ccv, NULL);
    pthread_mutex_lock(&T.mu);
    for (i = 0; i < AVA1_MAX_JOBS; i++) {
        if (T.jobs[i] && memcmp(T.jobs[i]->id, id, 16) == 0) {
            slot = -2; /* raced with another create */
            break;
        }
        if (!T.jobs[i] && slot == -1) slot = i;
    }
    if (slot != -2)
        for (i = 0; i < (int)T.retiring_n; i++)
            if (memcmp(T.retiring[i], id, 16) == 0) {
                slot = -2; /* the previous job of this id is still being destroyed */
                break;
            }
    /* Too many ids retiring: refuse rather than let a create through whose own unlist the
     * retiring list might not have room for (the reopen guard is only complete while every
     * retiring id is listed). An eviction adds one, so it needs room for that one as well: a
     * victim is only destroyed when the create it makes room for goes through. */
    if (slot != -2 && T.retiring_n + (slot == -1) >= AVA1_MAX_JOBS) slot = -2;
    if (slot == -1 && (i = evictable_locked()) >= 0) {
        evicted = T.jobs[i];
        unlist(evicted); /* its id stays retiring until its destroy below has run */
        slot = i;
    }
    if (slot >= 0) T.jobs[slot] = j;
    pthread_mutex_unlock(&T.mu);
    /* The table's reference, the last one: destroyed (its idle threads joined) on a thread of its
     * own, so the JobOpen waiting here is not held up by it. */
    if (evicted) ava1_job_put_nowait(evicted);
    if (slot < 0) {
        pthread_mutex_destroy(&j->mu);
        pthread_mutex_destroy(&j->jnl_mu);
        pthread_mutex_destroy(&j->pack_mu);
        pthread_cond_destroy(&j->cv);
        pthread_cond_destroy(&j->rb_cv);
        pthread_mutex_destroy(&j->cmu);
        pthread_cond_destroy(&j->ccv);
        free(j);
        return NULL;
    }
    return j;
}

ava1_job_t *ava1_job_create(const uint8_t id[16], const uint8_t owner[32]) { return create(id, owner, NULL); }

ava1_job_t *ava1_job_create_attached(const uint8_t id[16], const uint8_t owner[32], const uint8_t *sid) {
    return create(id, owner, sid);
}

static int listed_locked(const ava1_job_t *j) {
    int i;
    for (i = 0; i < AVA1_MAX_JOBS; i++)
        if (T.jobs[i] == j) return 1;
    return 0;
}

/* Caller holds T.mu. */
static void attach_locked(ava1_job_t *j, const uint8_t sid[16]) {
    pthread_mutex_lock(&j->cmu);
    memcpy(j->sid, sid, 16);
    j->attached = 1;
    j->att_gen++; /* with the session, in one step: what is still on its way out is not for the new one */
    j->att_ms = ava1_mono_ms();
    j->att_granted = 0;
    j->ready = 0;
    pthread_mutex_unlock(&j->cmu);
    j->parked_at_ms = 0;
}

ava1_job_t *ava1_job_find_attach(const uint8_t id[16], const uint8_t sid[16]) {
    ava1_job_t *j = NULL;
    int i;
    pthread_mutex_lock(&T.mu);
    for (i = 0; i < AVA1_MAX_JOBS; i++)
        if (T.jobs[i] && memcmp(T.jobs[i]->id, id, 16) == 0) {
            j = T.jobs[i];
            j->refs++;
            attach_locked(j, sid);
            break;
        }
    pthread_mutex_unlock(&T.mu);
    return j;
}

int ava1_job_attach_sid(ava1_job_t *j, const uint8_t sid[16]) {
    int ok;
    pthread_mutex_lock(&T.mu);
    ok = listed_locked(j);
    if (ok) attach_locked(j, sid);
    pthread_mutex_unlock(&T.mu);
    return ok ? 0 : -1;
}

void ava1_job_foreach(void (*fn)(ava1_job_t *j, void *ctx), void *ctx) {
    int i;
    pthread_mutex_lock(&T.mu);
    for (i = 0; i < AVA1_MAX_JOBS; i++)
        if (T.jobs[i]) fn(T.jobs[i], ctx);
    pthread_mutex_unlock(&T.mu);
}

static void free_frames(ava1_inframe_t *f) {
    while (f) {
        ava1_inframe_t *n = f->next;
        if (f->cap) (void)ava1_frame_free(f->body, f->cap);
        else free(f->body);
        free(f);
        f = n;
    }
}

#define CLEAR_TRIES 30u /* 100 ms apart */

/* Stops threads, closes files, returns credit. Journal and job directory stay. */
static void job_destroy(ava1_job_t *j) {
    uint32_t i;
    ava1_work_t *w;
    j->leaving = 1;
    pthread_mutex_lock(&j->mu);
    j->stopping = 1;
    pthread_cond_broadcast(&j->cv);
    pthread_cond_broadcast(&j->rb_cv);
    pthread_mutex_unlock(&j->mu);
    if (j->feeder_started) { /* first: it may be handing work to the threads below */
        pthread_mutex_lock(&j->cmu);
        j->feed_stop = 1;
        pthread_cond_broadcast(&j->ccv);
        pthread_mutex_unlock(&j->cmu);
        pthread_join(j->feeder, NULL);
    }
    if (j->thread_started) pthread_join(j->thread, NULL);
    for (i = 0; i < j->nworkers; i++) pthread_join(j->workers[i], NULL);
    for (i = 0; i < j->rb_th_n; i++) pthread_join(j->rb_th[i], NULL); /* the job thread started them: joined above */
    /* The role's reader is the only thread left that can enqueue work (a copy's reader
     * applies what it reads): join it before the queue below is drained, or an
     * enqueue concurrent with the drain would append to a freed item. */
    if (j->role_free) j->role_free(j);
    while ((w = j->q_head) != NULL) {
        j->q_head = w->next;
        if (w->owned_cap) (void)ava1_frame_free(w->owned, w->owned_cap);
        else free(w->owned);
        free(w);
    }
    for (i = 0; i < j->pend_n; i++)
        if (j->pend_fd[i] >= 0) close(j->pend_fd[i]);
    ava1_pend_release(j->pend_n_fd);
    for (i = 0; i < j->npsegs; i++)
        if (j->psegs[i].fd >= 0) close(j->psegs[i].fd); /* the files stay: recovery sweeps them */
    if (!j->ub_excluded) ava1_unswept_add(-(int64_t)j->unswept_bytes); /* the cross-job cap no longer counts what this job held */
    free(j->psegs);
    free(j->usw);
    free(j->pend_loc);
    free(j->pend_small);
    free(j->batch_ids);
    free(j->pend_fd);
    free(j->pend_root);
    free(j->last_ranges);
    ava1_mstore_free(&j->m_in);
    /* A cancelled copy, or a failed one that could not be cleared yet: every thread is joined. */
    for (i = 0; j->discard_parts && ava1_copy_clear(j, i >= CLEAR_TRIES) != 0; i++) ava1_platform_sleep_ms(100);
    ava1_apply_rb_keep_save(j); /* every thread is joined: what was read back stays for a later run */
    if (j->lf) {
        for (i = 0; i < j->m.n; i++)
            if (j->lf[i]) {
                if (j->lf[i]->fd >= 0) close(j->lf[i]->fd);
                if (j->lf[i]->ob_fd >= 0) close(j->lf[i]->ob_fd);
                if (j->lf[i]->held) ava1_lf_release(j->lf[i]->held); /* its slots in the large-file budget */
                ava1_rset_clear(&j->lf[i]->written);
                ava1_rset_clear(&j->lf[i]->durable);
                ava1_rset_clear(&j->lf[i]->rb_todo);
                ava1_rset_clear(&j->lf[i]->rb_done);
                free(j->lf[i]);
            }
        free(j->lf);
    }
    free(j->lfl);
    free(j->lfo);
    ava1_tally_free(&j->bad_blocks);
    ava1_tally_free(&j->bad_files);
    ava1_jnl_close(&j->jnl);
    ava1_bits_free(&j->done);
    ava1_bits_free(&j->recheck);
    ava1_bits_free(&j->proven);
    ava1_mstore_free(&j->m);
    if (j->credit) ava1_budget_give(j->credit);
    free_frames(j->held_head);
    if (j->in_bytes) ava1_ctl_give(j->in_bytes); /* its inbox's frames were charged */
    free_frames(j->in_head);
    pthread_mutex_destroy(&j->mu);
    pthread_mutex_destroy(&j->jnl_mu);
    pthread_mutex_destroy(&j->pack_mu);
    pthread_cond_destroy(&j->cv);
    pthread_cond_destroy(&j->rb_cv);
    pthread_mutex_destroy(&j->cmu);
    pthread_cond_destroy(&j->ccv);
    free(j);
}

void ava1_job_put(ava1_job_t *j) {
    int last;
    pthread_mutex_lock(&T.mu);
    last = --j->refs == 0;
    pthread_mutex_unlock(&T.mu);
    if (last) {
        uint8_t id[16];
        memcpy(id, j->id, 16);
        job_destroy(j); /* threads joined, journal closed: only now may the id reopen */
        pthread_mutex_lock(&T.mu);
        retiring_clear(id);
        pthread_mutex_unlock(&T.mu);
    }
}

static void *put_main(void *arg) {
    ava1_job_put(arg);
    return NULL;
}

void ava1_job_put_nowait(ava1_job_t *j) {
    int done;
    pthread_mutex_lock(&T.mu);
    done = j->refs > 1;
    if (done) j->refs--;
    pthread_mutex_unlock(&T.mu);
    if (done) return;
    if (ava1_data_spawn(put_main, j) != 0) ava1_job_put(j); /* no thread: free it here */
}

void ava1_job_name(ava1_job_t *j, uint8_t kind, const char *root, const ava1_place_t *place) {
    pthread_mutex_lock(&T.mu);
    snprintf(j->root, sizeof j->root, "%s", root);
    j->root_place = *place;
    j->kind = kind; /* last: others look at the root only once this is set */
    pthread_mutex_unlock(&T.mu);
}

static void unlist(ava1_job_t *j) {
    int i;
    for (i = 0; i < AVA1_MAX_JOBS; i++)
        if (T.jobs[i] == j) {
            T.jobs[i] = NULL;
            retiring_add(j); /* the destroy may still be running: the id stays taken */
            return;
        }
}

void ava1_job_park(ava1_job_t *j) {
    uint64_t now = ava1_mono_ms();
    pthread_mutex_lock(&T.mu);
    pthread_mutex_lock(&j->cmu);
    j->attached = 0;
    pthread_mutex_unlock(&j->cmu);
    j->parked_at_ms = now;
    pthread_mutex_unlock(&T.mu);
}

void ava1_job_park_session(const uint8_t sid[16]) {
    int i;
    uint64_t now = ava1_mono_ms();
    pthread_mutex_lock(&T.mu);
    for (i = 0; i < AVA1_MAX_JOBS; i++) {
        ava1_job_t *j = T.jobs[i];
        if (j && j->attached && memcmp(j->sid, sid, 16) == 0) {
            pthread_mutex_lock(&j->cmu);
            j->attached = 0;
            pthread_mutex_unlock(&j->cmu);
            j->parked_at_ms = now;
        }
    }
    pthread_mutex_unlock(&T.mu);
}

void ava1_job_reap(uint64_t now_ms) {
    ava1_job_t *gone[AVA1_MAX_JOBS];
    int i, n = 0;
    uint64_t age = ava1_data_cfg()->park_ms ? ava1_data_cfg()->park_ms : AVA1_PARK_MS;
    uint64_t ended = ava1_data_cfg()->ended_ms ? ava1_data_cfg()->ended_ms : AVA1_ENDED_MS;
    uint64_t done_age = age < ended ? age : ended;
    pthread_mutex_lock(&T.mu);
    for (i = 0; i < AVA1_MAX_JOBS; i++) {
        ava1_job_t *j = T.jobs[i];
        int fin;
        /* Only a parked job can be collected: detached with a park stamp. A job created
         * detached is stamped at creation, so one nobody ever attaches ages too; a job
         * attached (find_attach, under this lock) has no stamp. `finished` is read without
         * j->mu: that lock can be held across disk I/O, and waiting for it under T.mu would
         * stall every reader thread's job lookup. It only ever goes 0 -> 1, so a stale read
         * reaps later. */
        if (!j) continue;
        /* Its folder is gone, or its drive was taken out or mounted again (ENODEV, parents_again in ava1_apply.c): this job can never
         * settle its last files. The recovery can: it asks where the drive is, and whether the folder was deleted. */
        if (j->kind == AVA1_JOB_UPLOAD && j->concluded_ms && j->unswept_n && j->sweep_err == ENODEV &&
            !owes_answer(j, now_ms, age)) {
            gone[n++] = j;
            unlist(j);
            continue;
        }
        if (j->attached) {
            /* An upload or download ends on the session that ran it, and that session goes on to the
             * next job: the ended one leaves the table ended_ms after it ended, as if its session had let go
             * of it (SPEC.md §11.7), not when the session ends (#475). */
            if (transfer_ended(j) && now_ms > j->concluded_ms + done_age && !owes_answer(j, now_ms, age)) {
                gone[n++] = j;
                unlist(j);
            }
            continue;
        }
        if (j->parked_at_ms == 0) continue;
        fin = j->finished;
        /* Files still settling (durable-by-log) keep their job alive for the full park age: it owns the
         * sweep, and the engine polls its Status for `unswept`. */
        if (fin && j->unswept_n && parked_for(now_ms, j->parked_at_ms) <= age) continue;
        /* past the park age a settling job is destroyed anyway (a stuck one must not hold a table slot
         * forever): its directory and log stay, and housekeeping's recovery pass finishes it. */
        /* The receiver marks finished before the copy role removes a move's source, or what a failed
         * copy left. It must remain listed throughout, however long that takes. */
        if (ava1_copy_ending(j)) continue;
        /* A local job (JOB_COPY) is a writer with no session. Its park stamp is set at
         * creation and again when it ends, so `!fin` protects a running copy (whose stamp is
         * the creation one) from the age rule, and the window the operator can query is the
         * full park age from the moment it ended. */
        /* An operation job (job.run, ava1_op.c) is the same: stamped when it ends, so its result
         * can be read for the full park age. */
        if (j->kind == AVA1_JOB_OPKIND
                ? (fin && parked_for(now_ms, j->parked_at_ms) > ava1_op_keep_job_ms(j))
                : j->kind == AVA1_JOB_COPY || j->c2c
                /* a copy the console page has seen finished (ava1_jobs_release_seen) keeps only the grace */
                ? (fin && parked_for(now_ms, j->parked_at_ms) >
                              (j->op_delivered ? ava1_op_keep_ms(1) : age))
                : (parked_for(now_ms, j->parked_at_ms) > age || (fin && parked_for(now_ms, j->parked_at_ms) > done_age))) {
            gone[n++] = j;
            unlist(j);
        }
    }
    pthread_mutex_unlock(&T.mu);
    /* The table's reference. Its threads are joined elsewhere: one may hang on a drive, and housekeeping must go on. */
    for (i = 0; i < n; i++) ava1_job_put_nowait(gone[i]);
}

int ava1_job_none(void) {
    unsigned i;
    int none;
    pthread_mutex_lock(&T.mu);
    none = T.retiring_n == 0;
    for (i = 0; i < AVA1_MAX_JOBS; i++) none = none && !T.jobs[i];
    pthread_mutex_unlock(&T.mu);
    return none;
}

unsigned ava1_job_count(void) {
    unsigned i, n = 0;
    pthread_mutex_lock(&T.mu);
    for (i = 0; i < AVA1_MAX_JOBS; i++)
        if (T.jobs[i]) n++;
    pthread_mutex_unlock(&T.mu);
    return n;
}

void ava1_job_free_all(void) {
    ava1_job_t *gone[AVA1_MAX_JOBS];
    int i, n = 0;
    pthread_mutex_lock(&T.mu);
    for (i = 0; i < AVA1_MAX_JOBS; i++)
        if (T.jobs[i]) {
            gone[n++] = T.jobs[i];
            T.jobs[i] = NULL;
            retiring_add(gone[n - 1]);
        }
    pthread_mutex_unlock(&T.mu);
    for (i = 0; i < n; i++) ava1_job_put(gone[i]);
}

void ava1_job_free_one(const uint8_t id[16]) {
    ava1_job_t *j = NULL;
    int i;
    pthread_mutex_lock(&T.mu);
    for (i = 0; i < AVA1_MAX_JOBS; i++)
        if (T.jobs[i] && memcmp(T.jobs[i]->id, id, 16) == 0) {
            j = T.jobs[i];
            T.jobs[i] = NULL;
            retiring_add(j); /* like unlist: the destroy may still be running */
            break;
        }
    pthread_mutex_unlock(&T.mu);
    if (j) ava1_job_put(j);
}

int ava1_job_retire(ava1_job_t *j) {
    int ok;
    pthread_mutex_lock(&T.mu);
    /* Listed, and held only by the table and the caller: nobody else can be running it. An
     * unlisted job's two references are the caller's and someone else's. */
    ok = listed_locked(j) && j->refs == 2;
    if (ok) {
        unlist(j);
        j->refs = 1;
    }
    pthread_mutex_unlock(&T.mu);
    if (!ok) {
        ava1_job_put(j);
        return -1;
    }
    ava1_job_put(j); /* the last reference: stops and joins its threads now */
    return 0;
}

int ava1_job_retire_ended(ava1_job_t *j) {
    int ok;
    pthread_mutex_lock(&T.mu);
    ok = listed_locked(j) && j->refs == 2 && transfer_ended(j);
    if (ok) {
        unlist(j);
        j->refs = 1;
    }
    pthread_mutex_unlock(&T.mu);
    if (!ok) return -1;
    ava1_job_put(j); /* the last reference: its threads are joined now */
    return 0;
}

int ava1_job_retire_parked(ava1_job_t *j) {
    int rc;
    pthread_mutex_lock(&T.mu);
    /* `attached` is written under this lock too, so no session can attach between the check
     * and the unlist; a durable-by-log job still settling owns its sweep and is not cut short. */
    if (j->attached && listed_locked(j)) rc = -1; /* a session drives it: it stays its owner's */
    else if (!listed_locked(j) || j->refs != 2 || j->unswept_n) rc = -2;
    else {
        unlist(j);
        j->refs = 1;
        rc = 0;
    }
    pthread_mutex_unlock(&T.mu);
    ava1_job_put(j); /* retired: the last reference, so its threads are joined now */
    return rc;
}

int ava1_job_evict_parked(void) {
    ava1_job_t *j = NULL;
    int i;
    pthread_mutex_lock(&T.mu);
    for (i = 0; i < AVA1_MAX_JOBS; i++) {
        ava1_job_t *k = T.jobs[i];
        if (!k || k->kind != AVA1_JOB_UPLOAD || k->attached || !k->parked_at_ms || k->refs != 1 || k->unswept_n || !k->credit) continue;
        if (!j || k->parked_at_ms < j->parked_at_ms) j = k;
    }
    if (j) unlist(j);
    pthread_mutex_unlock(&T.mu);
    if (!j) return 0;
    ava1_job_put_nowait(j); /* the table's reference, the last. Its threads are joined elsewhere (one may hang on a drive); then its budget is back */
    return 1;
}

int ava1_job_unlist(ava1_job_t *j, int parked_only) {
    int rc = 0;
    pthread_mutex_lock(&T.mu);
    if (!listed_locked(j)) rc = -2;
    else if (parked_only && j->attached) rc = -1; /* `attached` is written under T.mu */
    else {
        unlist(j);
        j->refs--; /* the table's: the caller still holds one */
    }
    pthread_mutex_unlock(&T.mu);
    return rc;
}

void ava1_job_emit(ava1_job_t *j, uint8_t type, uint8_t flags, const uint8_t *body, size_t len) {
    ava1_emit_fn fn;
    pthread_mutex_lock(&j->cmu);
    fn = j->emit;
    pthread_mutex_unlock(&j->cmu);
    if (fn) fn(j, type, flags, body, len);
}

/* ---- test driver ----------------------------------------------------------------- */

/* The retiring table full (AVA1_MAX_JOBS ids unlisted, every destroy still pending behind
 * a held reference): a create must refuse — pre-fix it succeeded and its own unlist would
 * have silently lost the reopen guard. 0, or the failed step. */
int ava1_test_retiring_full_blocks_create(void) {
    static const uint8_t OWNER[32] = { 1 };
    ava1_data_cfg_t dc;
    ava1_job_t *held[AVA1_MAX_JOBS];
    ava1_job_t *again;
    uint8_t id[16];
    int i, rc = 0;
    memset(&dc, 0, sizeof dc);
    snprintf(dc.jobs_dir, sizeof dc.jobs_dir, "%s", "/tmp/ava1-retiring-unused");
    memset(held, 0, sizeof held);
    if (ava1_data_start(&dc) != 0) return -100;
    /* 32 detached jobs (parked from creation), each held by the caller: once the reaper
     * unlists them all, every destroy is pending and the retiring table is full. */
    for (i = 0; i < AVA1_MAX_JOBS && !rc; i++) {
        memset(id, (int)(0x51u + i), 16);
        if (!(held[i] = ava1_job_create(id, OWNER))) rc = -1;
    }
    if (!rc) {
        ava1_job_reap(ava1_mono_ms() + 3600u * 1000u); /* unlists all 32: the table fills */
        memset(id, 0x71, 16);
        if ((again = ava1_job_create(id, OWNER))) {
            rc = -2; /* a create succeeded while its unlist could never be recorded */
            ava1_job_put(again);
        }
    }
    for (i = 0; i < AVA1_MAX_JOBS; i++)
        if (held[i]) ava1_job_put(held[i]); /* destroyed now: the table drains */
    if (!rc) {
        memset(id, 0x71, 16);
        if (!(again = ava1_job_create(id, OWNER))) rc = -3; /* the drained table takes it */
        else ava1_job_put(again);
    }
    ava1_data_stop();
    return rc;
}
