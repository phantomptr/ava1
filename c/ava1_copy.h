/* AVA1 console-local copy and move (SPEC.md §13.5): a receiver job whose sender is the
 * in-process reader. Only ava1_data_rpc opens one (it holds the open lock). */
#ifndef AVA1_COPY_H
#define AVA1_COPY_H

#include <stddef.h>
#include <stdint.h>
#include <sys/stat.h>

#include "ava1_gen.h"
#include "ava1_job.h"

/* Starts the copy, or returns the listed job (a re-issued job.copy resumes it). The
 * reference is the caller's to drop with ava1_job_put. NULL with *status set and `msg`
 * saying why on refusal. */
ava1_job_t *ava1_copy_open(const ava1_job_copy_t *c, const uint8_t owner[32],
                          ava1_mstore_t *prepared, uint16_t *status, char *msg, size_t cap);
/* Walks a new source before the data layer takes its global open lock. */
int ava1_copy_walk(const ava1_job_copy_t *c, ava1_mstore_t *out, char *msg, size_t cap); /* msg: why not, or empty */
/* What a copy cut off with the program left at `dest` goes, for the new one `id`. Without the open lock: it may take minutes. */
void ava1_copy_make_room(const char *dest, const uint8_t id[16]);
/* The job folder `dir` is that of a move whose source has not been deleted to the end. With `src`, which is not there: unless it is gone
 * from a drive that is there. */
int ava1_copy_moving(const char *dir, const char *src);
extern uint32_t ava1_copy_test_walk_delay_ms;
extern int ava1_copy_test_walk_active;
extern uint32_t ava1_copy_test_delete_delay_ms;
extern int ava1_copy_test_delete_active;
extern int ava1_copy_test_crash_before_delete;
/* The in-process "network" (the reader's put); exposed for the C interop tests. */
int ava1_copy_put(void *ctx, uint8_t type, uint8_t *msg, size_t len);
/* The copy's emit hook (what the receiver "sends"); exposed for the C interop tests. */
void ava1_copy_emit(ava1_job_t *j, uint8_t type, uint8_t flags, const uint8_t *body, size_t len);
/* ---- two paths, one place ----
 * One folder can have two names: on a drive that takes `Game` and `game` for one, through a link, or mounted in a second place.
 * So a path is known by the folders it goes through that are there, as their drive numbers them. Looked up once, as a
 * drive may take its time to answer; ava1_place_t of two paths are compared without asking again. */
void ava1_place_of(const char *path, ava1_place_t *out);
/* The lowest folder that both paths go through: 1, with what each has below it, 0 when none is known, or -1 when that cannot be
 * told. */
int ava1_place_common(const char *a, const ava1_place_t *pa, const char *b, const ava1_place_t *pb, const char **below_a,
                      const char **below_b);
/* Two jobs with these destinations write the same files: one is or lies in the other, or in the <root>.ava-part beside it. Also 1
 * when it cannot be told. */
int ava1_places_touch(const char *a, const ava1_place_t *pa, const char *b, const ava1_place_t *pb);
int ava1_copy_roots_touch(const char *a, const char *b); /* the same, both looked up now */
int ava1_copy_paths_overlap(const char *a, const char *b); /* without the .ava-part */
/* Removes what an ended copy (cancelled or failed) left unfinished: a new folder's whole .ava-part, the empty folder
 * that held its place and the job directory; in a folder that was there, the part files. None of the job's threads
 * may still use its files. Nothing when what it made is in its place. 1 when something is in the way that may pass (no
 * descriptor to spare, a file open elsewhere): to be called again. 0 when it is done, or on the `last` try. */
int ava1_copy_clear(ava1_job_t *j, int last);
/* An ended copy with work left that job.status does not call ended: a move deletes its source, or what a failed
 * copy left is removed. */
int ava1_copy_ending(const ava1_job_t *j);

#endif
