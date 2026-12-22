/* The caller's unfinished uploads, read from the job directories on request (SPEC.md §7.1.2). */
#ifndef AVA1_PARKED_H
#define AVA1_PARKED_H

#include <stddef.h>
#include <stdint.h>

/* `job.parked`: a JobParkedList request, a JobParkedResult reply. A STATUS_OK or ERR_* code. */
int ava1_parked_list(const uint8_t peer[32], const uint8_t *body, uint32_t len, uint8_t *out, size_t cap,
                     size_t *out_len);
/* `job.discard`: a JobRef request, an empty reply. Deletes the job directory and the partial files the
 * upload wrote; ERR_UNKNOWN_JOB when it is not the caller's, ERR_BUSY while a session drives it. */
int ava1_parked_discard(const uint8_t peer[32], const uint8_t *body, uint32_t len, uint8_t *out, size_t cap,
                        size_t *out_len);

/* Tests only: job.discard waits this long, the job's id held, before it deletes anything. */
extern uint32_t ava1_parked_test_discard_delay_ms;
#endif
