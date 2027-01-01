/* Console-local copy and move (SPEC.md §13.5). A copy is a receiver job that talks to
 * the in-process reader instead of a socket: ava1_recv_open prepares it exactly like an upload,
 * the reader feeds it Chunk/Bundle through ava1_apply_*, and the map it gets back is the
 * resume state. A move deletes the source after a verified Done. */
#include "ava1_copy.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "ava1_apply.h"
#include "ava1_data.h"
#include "ava1_internal.h"
#include "ava1_journal.h"
#include "ava1_platform.h"
#include "ava1_recv.h"
#include "ava1_send.h"   /* ava1_reader_t, ava1_read_files */
#include "ava1_thread.h"

typedef struct {
    ava1_bits_t skip;
    ava1_rset_t **durable;
    uint32_t n; /* entries of `durable`: the copied manifest's, which the job's own is only once adopted */
    int have_map, reader_started, move;
    time_t since; /* of a move taken up again: when it first began. 0: not known, or that run left files because they had changed */
    uint32_t changed_n; /* reader thread only: source files that changed while they were read */
    uint32_t *took;     /* of a move, per file: which version of it was read in this run (version_of); NOT_READ, or UNSURE */
    _Atomic int stop, reader_done;
    pthread_t reader;
} cp_t;

static cp_t *C_(ava1_job_t *j) { return (cp_t *)j->role; }

#define NOT_READ 0u
#define UNSURE 1u

/* One number for a version of a file: everything of it that a write changes, the change time included, which no program
 * sets back. The list's time is in whole seconds and can be. */
static uint32_t version_of(const struct stat *st) {
#ifdef __APPLE__
    const struct timespec m = st->st_mtimespec, c = st->st_ctimespec;
#else
    const struct timespec m = st->st_mtim, c = st->st_ctim;
#endif
    const uint64_t v[] = { (uint64_t)st->st_dev, (uint64_t)st->st_ino, (uint64_t)st->st_size, (uint64_t)m.tv_sec,
                           (uint64_t)m.tv_nsec,  (uint64_t)c.tv_sec,   (uint64_t)c.tv_nsec };
    uint64_t h = 14695981039346656037ull;
    size_t i;
    for (i = 0; i < sizeof v / sizeof *v; i++) {
        h = (h ^ v[i]) * 1099511628211ull;
        h ^= h >> 29;
    }
    h ^= h >> 32;
    return (uint32_t)h > UNSURE ? (uint32_t)h : (uint32_t)h + 2u;
}

uint32_t ava1_copy_test_walk_delay_ms;
int ava1_copy_test_walk_active;
uint32_t ava1_copy_test_delete_delay_ms;
int ava1_copy_test_delete_active;
int ava1_copy_test_crash_before_delete;

/* The journal of a move has its Done once the copy is safe, before the source is deleted. That this is over too, the absence of this
 * file in the job's folder says. It is made when the move begins, and its time tells when that was; in it is the mount point of the
 * drive with the source. */
static void moving_path(const char *dir, char *out, size_t cap) { snprintf(out, cap, "%s/moving", dir); }

int ava1_copy_moving(const char *dir, const char *src) {
    char p[600], mount[AVA1_MAX_PATH + 1];
    struct stat st;
    ssize_t n;
    int fd;
    moving_path(dir, p, sizeof p);
    if ((fd = open(p, O_RDONLY | O_NOFOLLOW)) < 0) return errno != ENOENT;
    n = pread(fd, mount, sizeof mount - 1, 0);
    close(fd);
    if (!src || n <= 0) return 1;
    mount[n] = 0;
    /* Is the source gone, or only the drive it is on? */
    return !(lstat(src, &st) != 0 && errno == ENOENT && (strcmp(mount, "/") == 0 || ava1_is_mount(mount)));
}

/* A move begins, or goes on: since when it has been one, or 0. */
static time_t move_began(const char *dir, const char *src) {
    char p[600], mount[AVA1_PATH_CAP];
    struct stat st;
    int fd;
    moving_path(dir, p, sizeof p);
    if ((fd = open(p, O_RDONLY | O_NOFOLLOW)) >= 0) {
        const time_t since = fstat(fd, &st) == 0 ? st.st_mtime : 0;
        close(fd);
        return since;
    }
    ava1_mount_of(src, mount, sizeof mount);
    if ((fd = open(p, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW, 0600)) < 0) return 0;
    if (pwrite(fd, mount, strlen(mount), 0) == (ssize_t)strlen(mount)) (void)fsync(fd); /* empty it says as much, but not where */
    close(fd);
    (void)ava1_sync_dir(dir);
    return 0;
}

static int walk_cancelled(void *id) { return ava1_beginning_cancelled(id); }

int ava1_copy_walk(const ava1_job_copy_t *c, ava1_mstore_t *out, char *msg, size_t cap) {
    const ava1_data_cfg_t *cfg = ava1_data_cfg();
    char src[AVA1_MAX_PATH + 1];
    struct stat st;
    if (c->flags & ~(AVA1_JF_MOVE | AVA1_JF_OVERWRITE | AVA1_JF_SINGLE_FILE | AVA1_JF_READBACK)) {
        snprintf(msg, cap, "unknown copy flags");
        return AVA1_ERR_PROTOCOL;
    }
    snprintf(msg, cap, "the source is not a valid path");
    if (c->src_len > AVA1_MAX_PATH || !c->src_len || memchr(c->src, 0, c->src_len)) return AVA1_ERR_PATH;
    memcpy(src, c->src, c->src_len);
    src[c->src_len] = 0;
    if (src[0] != '/' || !ava1_path_ok((const uint8_t *)src + 1, c->src_len - 1)) return AVA1_ERR_PATH;
    if (!cfg->may_read || !cfg->may_read(src, 0)) {
        snprintf(msg, cap, "reading %s is not allowed", src);
        return AVA1_ERR_PATH;
    }
    if (stat(src, &st) != 0) {
        snprintf(msg, cap, "cannot read %s: %s", src, strerror(errno));
        return AVA1_ERR_PATH;
    }
    if ((c->flags & AVA1_JF_SINGLE_FILE) && S_ISDIR(st.st_mode)) {
        snprintf(msg, cap, "single-file flag on a folder");
        return AVA1_ERR_PROTOCOL;
    }
    /* What a power cut left of an upload there is put right first, if it can be: a copy of half a file is no copy. And the files
     * of one that has just ended are made durable one by one, where one that is gone is made again: a move that takes them
     * away waits for that. */
    if (ava1_recv_settle(src, (c->flags & AVA1_JF_MOVE) != 0) != 0 && (c->flags & AVA1_JF_MOVE)) {
        snprintf(msg, cap, "files of an earlier transfer in the source are not finished yet; try again");
        return AVA1_ERR_BUSY;
    }
    msg[0] = 0;
    __atomic_store_n(&ava1_copy_test_walk_active, 1, __ATOMIC_RELEASE);
    uint32_t delay = __atomic_load_n(&ava1_copy_test_walk_delay_ms, __ATOMIC_ACQUIRE);
    if (delay) ava1_platform_sleep_ms(delay);
    uint8_t id[16];
    memcpy(id, c->job_id, 16);
    int rc = S_ISDIR(st.st_mode) ? ava1_mstore_walk_until(out, src, 0, cfg->refuse_link, walk_cancelled, id) : ava1_mstore_single(out, src);
    __atomic_store_n(&ava1_copy_test_walk_active, 0, __ATOMIC_RELEASE);
    if (rc != 0) ava1_mstore_why(out, src, msg, cap);
    return rc == 0 ? AVA1_STATUS_OK : AVA1_ERR_IO;
}

/* The in-process "network": apply the reader's message, waiting for credit, and while the job holds the
 * data back for its read-back (JF_READBACK pacing, ava1_apply.c), as a sender waits for the credit it holds. */
int ava1_copy_put(void *ctx, uint8_t type, uint8_t *msg, size_t len) {
    ava1_job_t *j = ctx;
    while (ava1_apply_paced(j) || ava1_apply_reserve(j, len) != 0) {
        int ending;
        pthread_mutex_lock(&j->mu);
        ending = C_(j)->stop || j->stopping || j->finished;
        pthread_mutex_unlock(&j->mu);
        if (ending) {
            free(msg);
            return -ECANCELED;
        }
        ava1_platform_sleep_ms(1);
    }
    if (type == AVA1_TYPE_CHUNK) {
        ava1_chunk_t c;
        if (ava1_chunk_decode(msg, len, &c) != 0) {
            ava1_apply_unreserve(j, len);
            free(msg);
            return -EIO;
        }
        return ava1_apply_chunk(j, msg, len, c.file_id, c.offset, c.data, c.data_len) == 0 ? 0 : -EIO;
    }
    {
        ava1_bundle_t b;
        if (ava1_bundle_decode(msg, len, &b) != 0) {
            ava1_apply_unreserve(j, len);
            free(msg);
            return -EIO;
        }
        return ava1_apply_bundle(j, msg, len, &b) == 0 ? 0 : -EIO;
    }
}

/* Without its root a file is never finished, and nobody would send it again. */
static void cp_root(void *ctx, uint32_t id, const uint8_t root[32]) {
    if (ava1_apply_root(ctx, id, root) != 0) ava1_data_fail_soon(ctx, AVA1_ERR_INTERNAL, "out of memory");
}

static void cp_changed(void *ctx, uint32_t id) {
    ava1_job_t *j = ctx;
    ava1_send_note_changed(j, id, C_(j)->changed_n++);
    if (C_(j)->took) C_(j)->took[id] = UNSURE;
}

static void cp_reads(void *ctx, uint32_t id, const char *path) {
    cp_t *c = C_((ava1_job_t *)ctx);
    struct stat st;
    if (c->took) c->took[id] = lstat(path, &st) == 0 ? version_of(&st) : UNSURE;
}

static void *cp_reader(void *arg) {
    ava1_job_t *j = arg;
    cp_t *c = C_(j);
    const ava1_data_cfg_t *cfg = ava1_data_cfg();
    ava1_reader_t r;
    uint64_t credit;
    int rc;
    memset(&r, 0, sizeof r);
    r.j = j;
    r.src_root = j->src;
    r.single = (j->flags & AVA1_JF_SINGLE_FILE) != 0;
    r.cutoff = cfg->cutoff ? cfg->cutoff : 256u << 10; /* must equal the receiver's */
    /* A chunk travels as one message with its header: one larger than the job's whole credit would wait for ever. */
    pthread_mutex_lock(&j->mu);
    credit = j->credit;
    pthread_mutex_unlock(&j->mu);
    for (r.chunk = 8u << 20; r.chunk > (1u << 20) && r.chunk + 256u > credit;) r.chunk /= 2;
    r.bundle = 1u << 20;
    r.skip = &c->skip;
    r.durable = c->durable;
    r.put = ava1_copy_put;
    r.root = cp_root;
    r.changed = cp_changed;
    r.reads = cp_reads;
    r.ctx = j;
    r.stop = &c->stop;
    rc = ava1_read_files(&r, NULL, 0);
    if (rc != 0 && rc != -ECANCELED) {
        char what[96];
        ava1_read_failed(&r, what, sizeof what);
        ava1_apply_fail(j, AVA1_ERR_IO, what, -rc, 0);
    }
    c->reader_done = 1; /* the last thing it does to the job */
    return NULL;
}

int ava1_copy_ending(const ava1_job_t *j) {
    if (j->kind != AVA1_JOB_COPY || !j->finished) return 0;
    return (j->copy_move && !j->copy_delete_done) ||
           (j->final_status != AVA1_STATUS_OK && !j->copy_cleared && !j->copy_told);
}

static void shut(int *fd) {
    if (*fd >= 0) close(*fd);
    *fd = -1;
}

/* Removes a file: 1 when it is there and could not go. */
static uint32_t still_there(const char *p) { return unlink(p) != 0 && errno != ENOENT && errno != ENOTDIR; }

/* A game's param files that a job into a folder that was there still holds back under their .ava-hold names. */
static uint32_t drop_held(const ava1_job_t *j) {
    char hold[AVA1_PATH_CAP];
    uint32_t i, left = 0;
    if (j->staged || (j->flags & AVA1_JF_SINGLE_FILE)) return 0;
    for (i = 0; i < j->m.n; i++) {
        if (j->m.e[i].kind != AVA1_ENTRY_FILE || !ava1_mstore_held(&j->m, ava1_mstore_path(&j->m, i))) continue;
        ava1_apply_path(j, i, 0, hold, sizeof hold);
        if (hold[0]) left += still_there(hold);
    }
    return left;
}

/* In a folder that was there (or for a single file) only the part files go, each preallocated to its file's size.
 * Files that were finished stay. How many could not go. */
static uint32_t clear_parts(ava1_job_t *j) {
    char part[AVA1_PATH_CAP], fin[AVA1_PATH_CAP], ob[600];
    uint32_t i, left = 0;
    for (i = 0; i < j->m.n; i++) {
        ava1_lfile_t *lf = j->lf ? j->lf[i] : NULL;
        /* `committed` does not say that the part file has its final name: a cancel or a failure can come between. */
        if (!lf || ava1_bits_get(&j->done, i)) continue;
        ava1_apply_path(j, i, 0, fin, sizeof fin);
        ava1_lf_close_fds(j, i, lf); /* or the space, and its slots, stay taken while the job is listed */
        ava1_apply_path(j, i, 1, part, sizeof part);
        if (part[0] && strcmp(part, fin) != 0) left += still_there(part);
        snprintf(ob, sizeof ob, "%s/%u.ob", j->dir, i);
        (void)unlink(ob);
    }
    return left;
}

/* What clear_tree found that no later try will change: the folder is another job's too, it is not what this job made,
 * or the drive it was on is gone. */
static int for_good(int rc) { return rc == -EBUSY || rc == -EXDEV || rc == -ENODEV; }

/* Removes a new folder's .ava-part, then the empty folder that held its place. 0 when they are gone, else -errno and
 * the journal must stay. */
static int clear_tree(const ava1_job_t *j, const char *part) {
    const char *self = strrchr(j->dir, '/');
    struct stat st;
    int rc = 0, held = lstat(j->root, &st) == 0, shared;
    if (!held && errno != ENOENT) return -EAGAIN; /* it cannot be seen now */
    /* An unfinished upload's journal may name the same folder: that upload can go on, so it is not ours alone. */
    shared = self ? ava1_part_shared(ava1_data_cfg()->jobs_dir, self + 1, part, 0) : 1;
    if (shared) return shared == AVA1_JNL_LATER ? -EAGAIN : -EBUSY;
    if (lstat(part, &st) != 0) rc = errno == ENOENT ? 0 : -EAGAIN;
    else if (!S_ISDIR(st.st_mode) || (j->base_dev && st.st_dev != j->base_dev)) rc = -EXDEV; /* not what this job made */
    else if (ava1_rm_tree(part) != 0) rc = -EAGAIN;
    if (rc) return rc;
    /* Without the folder that held its place the drive may have gone away, with the real one on it (a write since
     * then can have made the path anew). */
    if (!held) return j->base_dev ? -ENODEV : 0;
    /* our empty lock folder; one with something in it stays */
    return rmdir(j->root) == 0 || errno == ENOENT || errno == ENOTEMPTY || errno == EEXIST || errno == ENOTDIR ? 0 : -EAGAIN;
}

/* The job directory of a copy nobody goes on with. */
static int clear_dir(ava1_job_t *j) {
    int rc;
    ava1_jnl_close(&j->jnl);
    rc = ava1_rm_tree(j->dir);
    return rc != 0 && rc != -ENOENT;
}

int ava1_copy_clear(ava1_job_t *j, int last) {
    char part[AVA1_PATH_CAP];
    uint32_t i;
    int rc;
    if (j->kind != AVA1_JOB_COPY) return 0;
    if (j->landed || !j->have_manifest) {
        /* in its place, or nothing was written yet */
    } else if (!j->staged || (j->flags & AVA1_JF_SINGLE_FILE)) {
        if (!j->copy_cleared) {
            uint32_t left = clear_parts(j);
            /* What is finished but only durable in the log is swept first, or a sweep would bring a held file back. (Not
             * from job_destroy, which has let go of the log: whoever goes on with the job settles it.) */
            if (j->discard_parts == 1 && !j->leaving && ava1_pack_drain(j) != 0) left++;
            left += drop_held(j);
            if (left && !last) return 1;
        }
        /* cancelled: nobody goes on with it (after a failure the same id may). Part files of a run before this one may be known to the
         * list only: what was made just before a crash is in no journal. */
        if (j->discard_parts == 2) {
            const char *self = strrchr(j->dir, '/');
            ava1_jnl_close(&j->jnl); /* a Switch does not open it a second time */
            if (self && ava1_drop_unfinished(ava1_data_cfg()->jobs_dir, self + 1, 0, NULL) != 0 && !last) return 1;
            if (clear_dir(j) && !last) return 1;
        }
    } else if (j->copy_cleared) {
        return 0;
    } else if (j->dest_held) { /* else the folder that is there is somebody else's */
        for (i = 0; j->lf && i < j->m.n; i++)
            if (j->lf[i]) {
                ava1_lf_close_fds(j, i, j->lf[i]);
            }
        snprintf(part, sizeof part, "%s.ava-part", j->root);
        rc = j->copy_tree_gone ? 0 : clear_tree(j, part);
        j->copy_tree_gone = rc == 0;
        /* The journal goes with it, as it tells of files that are gone; else it stays: housekeeping tries again when it
         * is old. */
        if (rc == 0 && clear_dir(j)) rc = -EAGAIN;
        if (rc != 0 && !for_good(rc) && !last) return 1;
        if (rc != 0)
            fprintf(stderr, "[ava1] job %02x%02x%02x%02x: the unfinished copy %s stays: %s\n", j->id[0], j->id[1], j->id[2],
                    j->id[3], part, strerror(-rc));
    }
    j->copy_cleared = 1;
    return 0;
}

/* The copy has ended (job thread). When it failed, what it left goes now, not when the job leaves the table: the
 * drive may be full of it, and nobody takes it up again (a client's next try is a new job). */
#define TELL_MS 10000u
#define CLEAR_AGAIN_MS 200u
static void cp_over(ava1_job_t *j) {
    cp_t *c = C_(j);
    uint64_t t0 = ava1_mono_ms();
    int staged = j->staged && !(j->flags & AVA1_JF_SINGLE_FILE), quiet;
    uint32_t i;
    if (j->landed) {
        j->copy_cleared = 1;
        return;
    }
    c->stop = 1;
    pthread_mutex_lock(&j->mu);
    if (!j->discard_parts) j->discard_parts = 1;
    if (staged) { /* the workers need not finish what is thrown away */
        j->stopping = 1;
        pthread_cond_broadcast(&j->cv);
        pthread_cond_broadcast(&j->rb_cv);
    }
    pthread_mutex_unlock(&j->mu);
    for (;;) {
        pthread_mutex_lock(&j->mu);
        quiet = (!c->reader_started || c->reader_done) && !j->busy && !j->rb_live_run && (j->stopping || !j->q_len);
        pthread_mutex_unlock(&j->mu);
        if (quiet) break;
        if (ava1_mono_ms() - t0 > TELL_MS) j->copy_told = 1; /* a read that hangs must not hide the failure */
        ava1_platform_sleep_ms(5);
    }
    if (staged) {
        for (i = 0; i < j->pend_n; i++) shut(&j->pend_fd[i]);
        for (i = 0; i < j->npsegs; i++) shut(&j->psegs[i].fd);
    }
    /* What made the copy fail (no descriptor or memory left, a drive that does not answer) can be in the way of this too.
     * It is tried until it is done, or the empty folder would stay and every new copy to this place be refused; its
     * destination counts as in use until then. job_destroy ends it with a last try. */
    while (ava1_copy_clear(j, 0) != 0 && !j->leaving) {
        if (ava1_mono_ms() - t0 > TELL_MS) j->copy_told = 1;
        ava1_platform_sleep_ms(CLEAR_AGAIN_MS);
    }
}

static int same_bytes(const char *a, const char *b, uint64_t size) {
    const size_t part = 1u << 20;
    uint8_t *buf = malloc(2 * part);
    int fa = open(a, O_RDONLY | O_NOFOLLOW), fb = open(b, O_RDONLY | O_NOFOLLOW), same = buf && fa >= 0 && fb >= 0;
    uint64_t at = 0;
    while (same && at < size) {
        const size_t n = size - at < part ? (size_t)(size - at) : part;
        same = ava1_pread_all(fa, buf, n, at) == 0 && ava1_pread_all(fb, buf + part, n, at) == 0 && memcmp(buf, buf + part, n) == 0;
        at += n;
    }
    if (fa >= 0) close(fa);
    if (fb >= 0) close(fb);
    free(buf);
    return same;
}

/* The source file `p` of the list's entry `i` may go: it is the version that was read. When it is another one, or was written
 * to meanwhile, only if its copy has the same bytes. Of a file that an earlier run of this move read, the list's size and time
 * are all that is known. */
static int is_as_copied(ava1_job_t *j, uint32_t i, const char *p, const struct stat *st) {
    const uint32_t took = C_(j)->took ? C_(j)->took[i] : NOT_READ;
    char copy[AVA1_MAX_PATH * 2 + 8];
    if (!S_ISREG(st->st_mode) || st->st_size < 0 || (uint64_t)st->st_size != j->m.e[i].size) return 0;
    if (took == NOT_READ) {
        /* An earlier run has read it. Nobody has written to it since when its times are from before the move; else its time is no
         * proof: it has whole seconds only, and can be set. */
        const time_t since = C_(j)->since;
        if (since && st->st_mtime + 2 < since && st->st_ctime + 2 < since) return (uint64_t)st->st_mtime == j->m.e[i].mtime;
    } else if (took == version_of(st)) {
        return 1;
    }
    if (j->flags & AVA1_JF_SINGLE_FILE) snprintf(copy, sizeof copy, "%s", j->root);
    else if (snprintf(copy, sizeof copy, "%s/%s", j->root, ava1_mstore_path(&j->m, i)) >= (int)sizeof copy) return 0;
    return same_bytes(p, copy, j->m.e[i].size);
}

/* Deletes the source file `p`, which was as `st` says when it was checked. That may have taken long, as its bytes are compared:
 * it is looked at again right before, and one that somebody has saved meanwhile stays. */
static int delete_checked(const char *p, const struct stat *st) {
    struct stat now;
    if (lstat(p, &now) != 0) return errno == ENOENT ? 0 : -1;
    if (now.st_ino != st->st_ino || now.st_dev != st->st_dev || now.st_size != st->st_size || version_of(&now) != version_of(st)) return -1;
    return unlink(p);
}

/* Delete only the files the manifest saw. A changed file stays at the source; an
 * unlink failure is reported to job.status rather than silently called success. */
static int delete_source(ava1_job_t *j) {
    char p[AVA1_MAX_PATH * 2 + 8];
    struct stat st;
    uint32_t i;
    int left = 0;
    __atomic_store_n(&ava1_copy_test_delete_active, 1, __ATOMIC_RELEASE);
    uint32_t delay = __atomic_load_n(&ava1_copy_test_delete_delay_ms, __ATOMIC_ACQUIRE);
    if (delay) ava1_platform_sleep_ms(delay);
    if (!(j->flags & AVA1_JF_SINGLE_FILE)) {
        /* Directory mode; the per-file checks below do the deletion. */
    } else {
        if (lstat(j->src, &st) == 0) {
            if (j->m.n != 1 || !is_as_copied(j, 0, j->src, &st) || delete_checked(j->src, &st) != 0) left++;
        } else if (errno != ENOENT) left++;
        __atomic_store_n(&ava1_copy_test_delete_active, 0, __ATOMIC_RELEASE);
        return left;
    }
    for (i = 0; i < j->m.n; i++)
        if (j->m.e[i].kind == AVA1_ENTRY_FILE) {
            if (snprintf(p, sizeof p, "%s/%s", j->src, ava1_mstore_path(&j->m, i)) >= (int)sizeof p) {
                left++;
                continue;
            }
            if (lstat(p, &st) == 0) {
                if (!is_as_copied(j, i, p, &st) || delete_checked(p, &st) != 0) left++;
            } else if (errno != ENOENT) left++;
        }
    for (i = j->m.n; i-- > 0;)
        if (j->m.e[i].kind == AVA1_ENTRY_DIR) {
            if (snprintf(p, sizeof p, "%s/%s", j->src, ava1_mstore_path(&j->m, i)) >= (int)sizeof p ||
                (rmdir(p) != 0 && errno != ENOENT)) left++;
        }
    if (rmdir(j->src) != 0 && errno != ENOENT) left++;
    __atomic_store_n(&ava1_copy_test_delete_active, 0, __ATOMIC_RELEASE);
    return left;
}

void ava1_copy_emit(ava1_job_t *j, uint8_t type, uint8_t flags, const uint8_t *body, size_t len) {
    cp_t *c = C_(j);
    (void)flags;
    if (type == AVA1_TYPE_JOB_MAP) {
        ava1_job_map_t m;
        ava1_r_t it;
        ava1_file_run_t r;
        ava1_file_range_t g;
        if (ava1_job_map_decode(body, len, &m) != 0 || m.status != AVA1_STATUS_OK) return; /* apply_fail reports it */
        ava1_r_init(&it, m.done, m.done_len);
        while (ava1_file_run_next(&it, &r) == 1) {
            uint32_t f;
            for (f = r.first; f < r.first + r.count && f < j->m.n; f++) ava1_bits_set(&c->skip, f);
        }
        ava1_r_init(&it, m.partial, m.partial_len);
        while (ava1_file_range_next(&it, &g) == 1)
            if (g.file_id < j->m.n) {
                if (!c->durable[g.file_id]) c->durable[g.file_id] = calloc(1, sizeof(ava1_rset_t));
                if (c->durable[g.file_id]) (void)ava1_rset_add(c->durable[g.file_id], g.offset, g.offset + g.len);
            }
        if (m.last) c->have_map = 1;
    } else if (type == AVA1_TYPE_JOB_DONE) {
        ava1_job_done_t d;
        if (ava1_job_done_decode(body, len, &d) == 0) {
            /* The reaper reads parked_at_ms under the table lock, which the job thread does
             * not hold when JobDone is emitted: a release store makes the stamp visible.
             * Every finished copy gets the full park age from here; the delete
             * below may run on this call, so the stamp goes first. */
            int left = 0;
            j->parked_at_ms = ava1_mono_ms();
            if (__atomic_load_n(&ava1_copy_test_crash_before_delete, __ATOMIC_ACQUIRE)) {
                /* Tests: the payload died after the journaled Done and before the delete. */
                __atomic_store_n(&ava1_copy_test_delete_active, 1, __ATOMIC_RELEASE);
                return;
            }
            if (d.status == AVA1_STATUS_OK && c->move && j->durable_ok) left = delete_source(j);
            if (left) {
                ava1_jnl_done_t terminal = { .status = AVA1_ERR_IO };
                uint8_t encoded[16];
                ava1_w_t w;
                ava1_w_init(&w, encoded, sizeof encoded);
                if (ava1_jnl_done_encode(&terminal, &w) == 0)
                    (void)ava1_apply_jnl_append(j, AVA1_JNL_DONE, encoded, w.len);
            }
            if (!left && d.status == AVA1_STATUS_OK && c->move && j->durable_ok) { /* now it is over */
                char p[600];
                moving_path(j->dir, p, sizeof p);
                (void)unlink(p);
            }
            pthread_mutex_lock(&j->mu);
            if (left) {
                j->final_status = AVA1_ERR_IO;
                snprintf(j->message, sizeof j->message, "source deletion left %d paths", left);
            }
            j->parked_at_ms = ava1_mono_ms();
            j->copy_delete_done = 1;
            pthread_mutex_unlock(&j->mu);
        }
    } else if (type == AVA1_TYPE_FILE_RETRY) {
        ava1_file_retry_t r;
        const char *reason = "a copied file did not verify";
        if (ava1_file_retry_decode(body, len, &r) == 0 && r.reason == AVA1_RETRY_CHANGED)
            reason = "source changed while copying";
        /* cp_emit can run on a worker. Record the failure for the job thread, which is
         * the one place that may journal and emit JobDone. */
        pthread_mutex_lock(&j->mu);
        if (!j->finished && !j->final_status) {
            j->final_status = AVA1_ERR_VERIFY;
            snprintf(j->message, sizeof j->message, "%s", reason);
        }
        pthread_mutex_unlock(&j->mu);
    }
}

static void cp_tick(ava1_job_t *j) {
    cp_t *c = C_(j);
    if (j->finished) {
        if (!j->copy_cleared) cp_over(j);
        return;
    }
    if (c->have_map && !c->reader_started) c->reader_started = ava1_thread_start(cp_reader, j, &c->reader) == 0;
}

static void cp_free(ava1_job_t *j) {
    cp_t *c = C_(j);
    uint32_t i;
    if (!c) return;
    c->stop = 1;
    if (c->reader_started) pthread_join(c->reader, NULL);
    for (i = 0; c->durable && i < c->n; i++)
        if (c->durable[i]) {
            ava1_rset_clear(c->durable[i]);
            free(c->durable[i]);
        }
    free(c->durable);
    free(c->took);
    ava1_bits_free(&c->skip);
    free(c);
    j->role = NULL;
}

/* ---- two paths, one place ---------------------------------------------------------- */

/* "/a/b" becomes "/a", then "/"; 0 when there is nothing above. */
static int go_up(char *p) {
    char *s = strrchr(p, '/');
    if (!s || !s[1]) return 0;
    if (s == p) s++;
    *s = 0;
    return 1;
}

/* What `path` has below the folder its first `n` bytes name. */
static const char *below(const char *path, size_t n) { return path[n] == '/' ? path + n + 1 : path + n; }

void ava1_place_of(const char *path, ava1_place_t *out) {
    char p[AVA1_MAX_PATH + 32];
    struct stat st;
    memset(out, 0, sizeof *out);
    if (snprintf(p, sizeof p, "%s", path) >= (int)sizeof p) {
        out->blind = 1;
        return;
    }
    do {
        if (stat(p, &st) != 0) {
            if (errno != ENOENT && errno != ENOTDIR) out->blind = 1;
        } else if (S_ISDIR(st.st_mode)) {
            out->up[out->n].dev = st.st_dev;
            out->up[out->n].ino = st.st_ino;
            out->up[out->n++].len = (uint32_t)strlen(p);
        } else if (strlen(p) == strlen(path)) {
            out->file_dev = st.st_dev;
            out->file_ino = st.st_ino;
        }
    } while (out->n < AVA1_PLACE_MAX && go_up(p));
}

/* The folder that the first `na` bytes of `a` name and the one `nb` bytes of `b` do are one: 1, 0, or -1 when that cannot be told.
 * A folder that is mounted in a second place (nullfs: a PS5's /data is its /user/data) has the device number of that mount there,
 * and the same file number. But the top folder of another drive can have that number too, so a folder is made in one of them and
 * looked for in the other. */
static int one_folder(const char *a, size_t na, dev_t da, ino_t ia, const char *b, size_t nb, dev_t db, ino_t ib) {
    static uint32_t count;
    const ava1_data_cfg_t *cfg = ava1_data_cfg();
    char made[AVA1_PATH_CAP], seen[AVA1_PATH_CAP], name[40];
    struct stat st;
    int k, one;
    if (na == nb && memcmp(a, b, na) == 0) return 1;
    if (!ia || ia != ib) return 0;
    if (da == db) return 1;
    if (na == 1 || nb == 1) return 0; /* the top of everything is no second place of a folder in it */
    for (k = 0; k < 4; k++) {
        snprintf(name, sizeof name, ".ava1-same-%08x%08x", (unsigned)ava1_mono_ms(), (unsigned)__atomic_add_fetch(&count, 1, __ATOMIC_RELAXED));
        if (snprintf(made, sizeof made, "%.*s/%s", (int)(k & 1 ? na : nb), k & 1 ? a : b, name) >= (int)sizeof made ||
            snprintf(seen, sizeof seen, "%.*s/%s", (int)(k & 1 ? nb : na), k & 1 ? b : a, name) >= (int)sizeof seen)
            return -1;
        if (!cfg->may_write || !cfg->may_write(made) || mkdir(made, 0700) != 0) continue;
        one = lstat(seen, &st) == 0;
        (void)rmdir(made);
        return one;
    }
    return -1;
}

/* The lowest folder of `a` shorter than `most`, looked for in `b`. */
static int common(const char *a, const ava1_place_t *pa, size_t most, const char *b, const ava1_place_t *pb, size_t most_b,
                  const char **ra, const char **rb) {
    uint32_t i = 0, k;
    while (i < pa->n && pa->up[i].len > most) i++;
    for (k = 0; i < pa->n && k < pb->n; k++) {
        int one;
        if (pb->up[k].len > most_b) continue;
        one = one_folder(a, pa->up[i].len, pa->up[i].dev, pa->up[i].ino, b, pb->up[k].len, pb->up[k].dev, pb->up[k].ino);
        if (one < 0) return -1;
        if (!one) continue;
        *ra = below(a, pa->up[i].len);
        *rb = below(b, pb->up[k].len);
        return 1;
    }
    return 0;
}

int ava1_place_common(const char *a, const ava1_place_t *pa, const char *b, const ava1_place_t *pb, const char **ra, const char **rb) {
    const size_t na = strlen(a), nb = strlen(b);
    int rc = common(a, pa, na, b, pb, nb, ra, rb);
    return rc ? rc : common(b, pb, nb, a, pa, na, rb, ra);
}

/* `path` is `in` or lies in it, by their names as they are. */
static int lies_in(const char *path, const char *in) {
    size_t n = strlen(in);
    return !n || (strncmp(path, in, n) == 0 && (path[n] == 0 || path[n] == '/'));
}

static int meet(const char *a, const char *b, int exact) {
    if (exact) return lies_in(a, b) || lies_in(b, a);
    return ava1_path_below(a, b) != NULL || ava1_path_below(b, a) != NULL;
}

/* One of the two is or lies in the other. `exact`: names that differ in case are two, unless the drive says otherwise (one of the
 * paths is there to ask it). `most_a`, `most_b`: the folders of more bytes are not on the path (it is the .ava-part beside the one
 * that was looked up). 1, 0, or -1 when it cannot be told. */
static int overlap(const char *a, const ava1_place_t *pa, size_t most_a, const char *b, const ava1_place_t *pb, size_t most_b, int exact) {
    const char *ra, *rb;
    int rc;
    if (meet(a, b, exact)) return 1;
    if ((rc = common(a, pa, most_a, b, pb, most_b, &ra, &rb)) == 0) rc = common(b, pb, most_b, a, pa, most_a, &rb, &ra);
    if (rc > 0) return meet(ra, rb, exact);
    /* A drive that does not answer hides only what is on it: the other path is elsewhere when all of it can be seen. */
    return rc ? rc : pa->blind && pb->blind ? -1 : 0;
}

static int whole(const char *a, const ava1_place_t *pa, const char *b, const ava1_place_t *pb, int exact) {
    if (pa->file_ino && pa->file_ino == pb->file_ino && pa->file_dev == pb->file_dev) return 1; /* one file with two names */
    return overlap(a, pa, strlen(a), b, pb, strlen(b), exact);
}

int ava1_places_touch(const char *a, const ava1_place_t *pa, const char *b, const ava1_place_t *pb) {
    const size_t na = strlen(a), nb = strlen(b);
    char part[AVA1_MAX_PATH + 16];
    if (!na || !nb) return 0;
    if (whole(a, pa, b, pb, 0)) return 1;
    snprintf(part, sizeof part, "%s.ava-part", a);
    if (overlap(part, pa, na - 1, b, pb, nb, 0)) return 1;
    snprintf(part, sizeof part, "%s.ava-part", b);
    return overlap(a, pa, na, part, pb, nb - 1, 0) != 0;
}

int ava1_copy_roots_touch(const char *a, const char *b) {
    ava1_place_t pa, pb;
    ava1_place_of(a, &pa);
    ava1_place_of(b, &pb);
    return ava1_places_touch(a, &pa, b, &pb);
}

int ava1_copy_paths_overlap(const char *a, const char *b) {
    ava1_place_t pa, pb;
    ava1_place_of(a, &pa);
    ava1_place_of(b, &pb);
    return whole(a, &pa, b, &pb, 0) != 0;
}

/* Without JF_OVERWRITE the destination root must not exist. An absent root cannot
 * contain a colliding child; lstat also counts a dangling symlink as existing. */
static int dest_collides(const char *dest) {
    struct stat st;
    return lstat(dest, &st) == 0 || errno != ENOENT;
}

/* A copy that was cut off with the program it ran in (a crash, a power cut) leaves the empty folder that held its place
 * and its .ava-part, and only a job.copy with its id would go on with it. To every other one the destination would
 * exist, until housekeeping finds the copy old enough. So a new copy to the same place takes over: what the old one
 * left goes, its source is still there. */
void ava1_copy_make_room(const char *dest, const uint8_t id[16]) {
    const char *jobs = ava1_data_cfg()->jobs_dir;
    char dir[700], own[600], root[AVA1_MAX_PATH + 1];
    uint8_t buf[AVA1_MAX_PATH + 256], other[16];
    struct dirent *e;
    int err = 0, copy;
    DIR *d = jobs[0] && dest_collides(dest) ? opendir(jobs) : NULL;
    if (!d) return;
    ava1_job_dir(jobs, id, own, sizeof own);
    while ((e = ava1_next_entry(d, &err)) != NULL) {
        ava1_jnl_open_t o;
        if (!ava1_job_dir_id(e->d_name, other)) continue;
        snprintf(dir, sizeof dir, "%s/%s", jobs, e->d_name);
        if (strcmp(dir, own) == 0 || ava1_job_root_of(other, &copy, root, sizeof root)) continue; /* listed: not cut off */
        if (ava1_jnl_peek_open(dir, buf, sizeof buf, &o) != 0 || o.kind != AVA1_JOB_COPY || !(o.staged & 1) ||
            !(o.staged & AVA1_STAGED_HELD) || o.root_len != strlen(dest) || memcmp(o.root, dest, o.root_len) != 0 ||
            ava1_jnl_ended_ok(dir))
            continue;
        {
            ava1_job_t *hold = ava1_data_hold(other, dest, 1); /* its id and its place are taken while it goes */
            if (!hold) continue;
            if (ava1_drop_unfinished(jobs, e->d_name, 0, NULL) == 0) (void)ava1_rm_tree(dir);
            ava1_job_free_one(hold->id);
            ava1_job_put(hold);
        }
    }
    closedir(d);
}

ava1_job_t *ava1_copy_open(const ava1_job_copy_t *in, const uint8_t owner[32],
                          ava1_mstore_t *prepared, uint16_t *status, char *msg, size_t cap) {
    const ava1_data_cfg_t *cfg = ava1_data_cfg();
    char src[AVA1_MAX_PATH + 1], dest[AVA1_MAX_PATH + 1];
    ava1_recv_spec_t s;
    ava1_job_open_ack_t ack;
    ava1_job_t *j;
    cp_t *c;
    ava1_place_t ps, pd;
    struct stat st;
    int rc;
    *status = AVA1_ERR_PATH;
    if (in->src_len > AVA1_MAX_PATH || in->dest_len > AVA1_MAX_PATH) return NULL;
    memcpy(src, in->src, in->src_len);
    src[in->src_len] = 0;
    memcpy(dest, in->dest, in->dest_len);
    dest[in->dest_len] = 0;
    if (src[0] != '/' || dest[0] != '/' ||
        !ava1_path_ok((const uint8_t *)src + 1, strlen(src) - 1) ||
        !ava1_path_ok((const uint8_t *)dest + 1, strlen(dest) - 1)) {
        snprintf(msg, cap, "the source or destination is not a valid path");
        return NULL;
    }
    if (in->flags & ~(AVA1_JF_MOVE | AVA1_JF_OVERWRITE | AVA1_JF_SINGLE_FILE | AVA1_JF_READBACK)) {
        *status = AVA1_ERR_PROTOCOL;
        snprintf(msg, cap, "unknown copy flags");
        return NULL;
    }
    j = ava1_job_find(in->job_id);
    if (j) { /* A completed move can answer after its source has gone. */
        int failed;
        if (memcmp(j->owner, owner, 32) != 0) {
            static const uint8_t nobody[32];
            const int housework = memcmp(j->owner, nobody, 32) == 0; /* this copy's folder is being looked through */
            *status = housework ? AVA1_ERR_BUSY : AVA1_ERR_UNKNOWN_JOB;
            if (housework) snprintf(msg, cap, "what this copy has done so far is being checked; try again");
            ava1_job_put_nowait(j);
            return NULL;
        }
        if (j->kind != AVA1_JOB_COPY || strcmp(j->src, src) != 0 || strcmp(j->root, dest) != 0 ||
            j->copy_flags != (in->flags & ~(uint32_t)AVA1_JF_READBACK)) {
            *status = AVA1_ERR_PROTOCOL;
            snprintf(msg, cap, "a copy with this id has different parameters");
            ava1_job_put(j);
            return NULL;
        }
        int clearing;
        pthread_mutex_lock(&j->mu);
        failed = j->finished && j->final_status != AVA1_STATUS_OK;
        clearing = failed && !j->copy_cleared;
        pthread_mutex_unlock(&j->mu);
        if (!failed) {
            *status = AVA1_STATUS_OK;
            return j;
        }
        if (clearing) {
            *status = AVA1_ERR_BUSY;
            snprintf(msg, cap, "what the failed copy left is still being removed");
            ava1_job_put(j);
            return NULL;
        }
        if (ava1_job_retire(j) != 0) {
            *status = AVA1_ERR_BUSY;
            snprintf(msg, cap, "the failed copy is still closing");
            return NULL;
        }
    }
    if (!cfg->may_read || !cfg->may_read(src, 0) || stat(src, &st) != 0) {
        snprintf(msg, cap, "cannot read %s", src);
        return NULL;
    }
    if ((in->flags & AVA1_JF_SINGLE_FILE) && S_ISDIR(st.st_mode)) {
        *status = AVA1_ERR_PROTOCOL;
        snprintf(msg, cap, "single-file flag on a folder");
        return NULL;
    }
    /* The destination must be writable, and a move must be able to delete the source. */
    if (!cfg->may_write || !cfg->may_write(dest) || ((in->flags & AVA1_JF_MOVE) && !cfg->may_write(src))) {
        snprintf(msg, cap, "cannot write %s", dest);
        return NULL;
    }
    /* Neither in the other, before any job can stage or delete. */
    ava1_place_of(src, &ps);
    ava1_place_of(dest, &pd);
    rc = whole(src, &ps, dest, &pd, 1);
    /* A drive without file numbers does not say that `Game` is `game` (exFAT, a Switch): with both there it cannot be told. */
    if (!rc && !(ps.n ? ps.up[0].ino : 0) && !ps.file_ino && whole(src, &ps, dest, &pd, 0) != 0 && dest_collides(dest)) rc = -1;
    if (rc != 0) {
        snprintf(msg, cap, rc > 0 ? "the source and destination overlap" : "cannot tell whether the source and the destination are one folder");
        return NULL;
    }
    /* <dest>.ava-part is what the copy writes until it is whole: cleared first (a new folder), written over (a file), removed
     * when it is cancelled. A source in it would go with it. */
    {
        char part[AVA1_MAX_PATH + 16];
        snprintf(part, sizeof part, "%s.ava-part", dest);
        if (overlap(src, &ps, strlen(src), part, &pd, strlen(dest) - 1, 0) != 0) { /* in any letters: nobody asked the drive about it */
            snprintf(msg, cap, "the source is what an unfinished transfer to this place left: give it another name first");
            return NULL;
        }
    }
    memset(&s, 0, sizeof s);
    memcpy(s.id, in->job_id, 16);
    memcpy(s.owner, owner, 32);
    s.kind = AVA1_JOB_COPY;
    s.policy = AVA1_POLICY_REPLACE;
    s.flags = (S_ISDIR(st.st_mode) ? 0 : AVA1_JF_SINGLE_FILE) | (in->flags & AVA1_JF_READBACK);
    s.root = dest;
    s.place = &pd;
    s.emit = ava1_copy_emit;
    s.emit_ctx = NULL;
    s.sid = NULL; /* a local job has no session; any paired device may poll it */
    j = ava1_recv_open(&s, &ack, msg, cap);
    if (!j) {
        *status = ack.status;
        return NULL;
    }
    /* A failed copy's Done marker says where the previous attempt stopped; it is not
     * a terminal answer to the reissued copy. The manifest and durable ranges stay. */
    if (j->replay_done && j->replay_status != AVA1_STATUS_OK) j->replay_done = 0;
    c = calloc(1, sizeof *c);
    /* CORRECTED: `j->src` must be set before anything can start the reader (cp_tick waits
     * for the map, which needs the prepare the job thread runs after the manifest hash is
     * checked) — and the walk must not hold j->mu (it mallocs and does I/O). */
    snprintf(j->src, sizeof j->src, "%s", src);
    j->src_place = ps;
    if (c && prepared) {
        j->m_in = *prepared;
        memset(prepared, 0, sizeof *prepared);
        rc = 0;
    } else {
        rc = c ? (S_ISDIR(st.st_mode) ? ava1_mstore_walk_deny(&j->m_in, src, 0, cfg->refuse_link) : ava1_mstore_single(&j->m_in, src))
               : -ENOMEM;
    }
    if (rc != 0 || ava1_bits_init(&c->skip, j->m_in.n) != 0 ||
        !(c->durable = calloc((size_t)j->m_in.n + 1, sizeof *c->durable)) ||
        ((in->flags & AVA1_JF_MOVE) && !(c->took = calloc((size_t)j->m_in.n + 1, sizeof *c->took)))) {
        if (c) {
            ava1_bits_free(&c->skip);
            free(c->durable);
        }
        free(c);
        *status = AVA1_ERR_IO; /* CORRECTED: an unwalkable source is I/O, not a path error */
        snprintf(msg, cap, "cannot list %s", src);
        ava1_job_free_one(in->job_id); /* no role was set: free_one + put destroys it */
        ava1_job_put(j);
        return NULL;
    }
    c->n = j->m_in.n;
    /* C14: without JF_OVERWRITE, refuse an existing destination with ERR_EXISTS before
     * anything is written (the receiver writes nothing until the manifest is adopted, which
     * needs the ev_end set at the end of this function, so this check is the last word).
     * The residual TOCTOU window — a path created after this walk but before the write — is
     * accepted for v1: the receiver then replaces that file (policy REPLACE), because a
     * partial copy followed by a refusal is the worse failure. With the flag, colliding
     * destination files are replaced per file and destination-only entries are left alone
     * (a copy never wipes a tree it was not asked to wipe). A re-issued job.copy that
     * resumed the same job from its journal is not refused: the paths found are its own
     * partials, which the receiver reconciles. */
    if (!(in->flags & AVA1_JF_OVERWRITE)) {
        int resumed;
        pthread_mutex_lock(&j->mu);
        resumed = j->have_manifest;
        pthread_mutex_unlock(&j->mu);
        if (!resumed && dest_collides(dest)) {
            ava1_bits_free(&c->skip);
            free(c->durable);
            free(c->took);
            free(c);
            *status = AVA1_ERR_EXISTS;
            snprintf(msg, cap, "the destination already exists");
            (void)rmdir(j->dir); /* made for it just now, and empty */
            ava1_job_free_one(in->job_id); /* no role was set: free_one + put destroys it */
            ava1_job_put(j);
            return NULL;
        }
    }
    c->move = (in->flags & AVA1_JF_MOVE) != 0;
    if (c->move) { /* before its Done can be journaled */
        c->since = move_began(j->dir, src);
        if (j->replay_status != AVA1_STATUS_OK) c->since = 0;
    }
    pthread_mutex_lock(&j->mu);
    j->role = c;
    j->copy_move = c->move;
    j->copy_flags = in->flags & ~(uint32_t)AVA1_JF_READBACK; /* a re-issue may turn the read-back on or off */
    j->copy_delete_done = !c->move;
    j->role_free = cp_free;
    j->on_tick = cp_tick;
    j->end_files = j->m_in.files;
    j->end_bytes = j->m_in.bytes;
    ava1_mstore_hash(&j->m_in, j->end_hash);
    j->ev_end = 1; /* the receiver prepares and "sends" its map to cp_emit */
    pthread_mutex_unlock(&j->mu);
    *status = AVA1_STATUS_OK;
    return j;
}
