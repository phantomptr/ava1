/* AVA1 receiver (SPEC.md §11.3–11.6, §13.4, §14, §15): JobOpen, the manifest pages,
 * prepare (policies, staging), journal replay and resume, and the JobMap it answers.
 * The apply engine (ava1_apply.h) does everything after the map. */
#ifndef AVA1_RECV_H
#define AVA1_RECV_H

#include <stddef.h>
#include <stdint.h>

#include "ava1_gen.h"
#include "ava1_job.h"

typedef struct {
    uint8_t id[16], owner[32];
    uint8_t kind, policy;
    uint32_t flags;
    uint32_t entries; /* the manifest's entry count when JobOpen carries it; 0 = not known */
    const char *root;
    const ava1_place_t *place; /* where it leads, when that was looked up already; or NULL */
    ava1_emit_fn emit;
    void *emit_ctx;
    const uint8_t *sid; /* a new job is attached to this session as it is created; NULL = none */
} ava1_recv_spec_t;

/* JobOpen. Returns the referenced job (new, resumed from disk, or re-attached from memory)
 * with *ack filled; NULL with ack->status set (and `msg` saying why) on refusal. */
ava1_job_t *ava1_recv_open(const ava1_recv_spec_t *s, ava1_job_open_ack_t *ack, char *msg, size_t cap);
int ava1_recv_page(ava1_job_t *j, const ava1_manifest_page_t *p, uint64_t gen); /* reader thread; cheap */
int ava1_recv_end(ava1_job_t *j, const ava1_manifest_end_t *e, uint64_t gen);   /* queues prepare + map */
int ava1_recv_resume(ava1_job_t *j, const uint8_t hash[32], uint64_t gen);      /* queues the fast-path map */
/* Small files of an upload can be sure in its log alone for a while (SPEC.md §15.7): after a power cut until housekeeping has put
 * them right, and after its end until each is durable in its place. What is at, in or around `path` is settled now: the files of
 * uploads nobody has open, and with `all` also those of jobs that ended in this run (one of theirs that is gone is made again: to
 * be done before a folder is moved or deleted). Takes as long as the drive does. 0, or -1 when some are not settled. */
int ava1_recv_settle(const char *path, int all);
/* Whether a drive is mounted at `p`; and where the drive is mounted that `path`, or the folder it would be in, is on: "/" when that has
 * none of its own. */
int ava1_is_mount(const char *p);
void ava1_mount_of(const char *path, char *out, size_t cap);
/* The drive that the job of directory `job_dir` writes to is not connected: 1, 0, or -1 when an older version began the job, and
 * its folder and what was around it are gone; 2 when another drive is in its place (one of another size). */
int ava1_drive_away(const char *job_dir, const char *root, uint32_t flags);
/* Tests only: this folder counts as a mount point, with a drive in it while it is not empty. */
extern char ava1_recv_test_mount[AVA1_MAX_PATH + 1];
void ava1_recv_cancel(ava1_job_t *j);                             /* stop; the journal stays. A copy whose files are in their place goes on */

#endif
