# The C library

`c/` is an AVA1 node: it accepts sessions, pairs new devices, serves RPCs and runs uploads,
downloads and on-device copies into and out of the device's filesystem. It is written for small
and embedded devices: C11, POSIX threads and sockets, no allocations on the per-byte path, its own
bounded thread and file-descriptor budgets.

[`examples/c/node.c`](../examples/c/node.c) is a complete node in about 130 lines; this page
explains its parts.

## Building

```sh
make lib            # build/libava1.a
make example-c      # build/ava1-node, the example
make interop        # the example node against the Rust example client
```

Or compile the sources into your own build: every `c/*.c` except `platform_ps5.c` (or with it
instead of `platform_posix.c`), `c/gen/ava1_gen.c`, `c/third_party/monocypher/monocypher.c`, and
BLAKE3's `blake3.c`, `blake3_dispatch.c`, `blake3_portable.c` (add its assembly or define
`BLAKE3_NO_*` for the kernels you leave out). Include paths: `c`, `c/gen`, and the two
`c/third_party` folders. Build `ava1_chacha_avx2.c` with `-mavx2` on x86-64; the AEAD checks CPUID
before it uses it. `-O2` matters: every byte of a transfer is sealed and hashed.

Optional build-time switches:

| Define | Effect |
|---|---|
| `AVA1_DISK_FILE="/path"` | a small text file read when a job is created, with words that change how it uses its drive (`rb_defer=0`, `copy_ahead=4`: ava1_tune.h); the `AVA1_DISK` environment variable takes the same words. For measuring |
| `AVA1_TIMING_FLAG="/path"` | a file whose presence turns on one stage-timing line per download job (as does the `AVA1_TIMING` environment variable) |
| `AVA1_LOG_SMALL_OFF_FLAG="/path"` | a file whose presence turns the small-file log off (SPEC §15.7) |
| `AVA1_AEAD_PORTABLE` | the portable ChaCha20-Poly1305 only |

## The platform layer

Eight functions in [`ava1_platform.h`](../c/ava1_platform.h): secure random bytes, sleep, file
preallocation and whether the file must be opened again after it, the name of a file's filesystem,
setting a file's modification time, and two for read-back (dropping a file's cached pages, opening it
past the cache). Each comment there says what a platform without the feature returns. `platform_posix.c` implements them for
Linux, macOS and the BSDs; `platform_ps5.c` is the PlayStation 5 one. A new platform needs only
these. Two to look at: PS4Upload's [for the PlayStation 4](https://github.com/phantomptr/ps4upload/blob/main/payload/src/platform_ps4.c)
and NS2Upload's [for the Switch 2](https://github.com/phantomptr/ns2upload/blob/main/helper/source/platform_nx.c).

## Starting a node

1. **Identity.** `ava1_identity_load_or_create(path, &cfg.identity)` keeps the node's X25519 key
   in a file (created on first run).
2. **Trust.** `cfg.peers_path` is the file of devices the node trusts, one per line. It is written
   by pairing; you can also seed it.
3. **Pairing.** `cfg.pairing_window_s` opens pairing by itself for that long while nobody is
   trusted; `ava1_server_open_pairing(seconds)` opens it at any time. `cfg.on_pair_request`
   receives the code to show the user. The limits on guesses, notifications and unconfirmed
   sessions have safe defaults (the comments in [`ava1_server.h`](../c/ava1_server.h)).
4. **The data plane.** Fill an `ava1_data_cfg_t`: the jobs folder (journals live there), and
   `may_write` / `may_read` / `same_device` callbacks that decide which absolute paths clients may
   touch. `ava1_data_start(&dc)`, then `cfg.data = ava1_data_hooks()` and add
   `AVA1_CAP_DATA_PLANE` to `cfg.caps`. Add `AVA1_CAP_READBACK` too to let clients ask for
   read-back verification (`JF_READBACK`, SPEC.md §13.5): the node then reads each large file back
   from its drive before it commits it.
5. **RPC.** `cfg.rpc` runs on a worker thread for every request. Call `ava1_data_rpc` first (it
   answers the protocol's own methods and returns -1 for anything else), then answer `node.info`
   and your application's methods, or return `AVA1_ERR_UNKNOWN_METHOD`. Each request that is not answered
   with OK is one line on stderr. Where failures are ordinary (an application that asks for folders which may
   not exist), set `cfg.on_rpc_fail`: it gets the method, the status and the cause, and the library prints
   nothing.
6. `ava1_server_start(&cfg)`. Stop with `ava1_server_stop()` and `ava1_data_stop()`.

`ava1_events_set_path(path)` turns on a small human-readable event log (one line per job event,
rolled at 1 MiB) that is useful in bug reports. A `source-changed` line names a file that was written to
while the node was sending or copying it, so that the copy may mix old and new content (SPEC.md §12.9).

## Files that are open, and their dates

A download that was cut off is kept for `park_ms` (10 minutes unless set), ready to go on, and keeps its source file open
that long. Where a file cannot be opened twice (a Switch's save data), set `park_ms` low, or the next backup cannot read it.

To notice a source that is written to while it is read, the node compares what `fstat` says before and after. Where the
system answers with the dates from when the file was opened (libnx does), only a new size is noticed.

## Moving or deleting what was uploaded

Small files of an upload are safe in its log before they are surely in their place (SPEC §15.7): for some seconds after
its end, and after a power cut until the node has put them right. When your application moves or deletes such a folder
itself, call `ava1_recv_settle(path, 1)` first, or a file may be made again where it was. It takes as long as the drive
does, and returns -1 when something could not be settled. The node's own copies and moves (`job.copy`) do this by themselves.

## Data that arrives damaged

A sender says with each piece of a large file what it hashed every 1 MiB block to (SPEC §13.6). When a block
arrives as something else (faulty memory, a network card), only that block is sent again. A job ends with
`AVA1_ERR_VERIFY` when one block arrives damaged 8 times in a row, or one file fails its whole check 3 times.

Each case is a line on stderr and in the event log: `damaged-block`, `root-mismatch` (a file starts over),
`part-file-gone`, `source-differs`, and `damaged-gave-up` when the job ends for it. To show it in your application, read `damaged_blocks` and `files_restarted` of the
`ava1_job_t` (atomic, counted by senders and receivers); the line at a job's end names them too when there were any.

## A host with little memory

The defaults suit a console with room to spare. In `ava1_data_cfg_t`, 0 keeps the default:

| Field | Default | What it bounds |
|---|---|---|
| `budget` | 96 MiB | uploads: data received and not yet written, all jobs together. At least 8 MiB. |
| `ctl_cap` | 64 MiB | control messages waiting for their job (a worst case, not normal use) |
| `workers_start`, `workers_min`, `workers_max` | 4, 2, 16 | threads that write an upload |
| `send_window` | 64 MiB | a download: data under way and not yet confirmed |
| `send_ahead` | 32 MiB | a download: data read and waiting for a lane |
| `send_chunk` | 4 MiB | a download: one piece of a large file |
| `ended_ms` | 10 s | how long an ended transfer keeps its threads, for a late status question |
| `fd_limit` | probed | how many files the program may have open. Set it where opening files until the system refuses would disturb others. |

A download holds up to `send_window` + `send_ahead` and a few pieces of `send_chunk` (a file of 64 MiB or more is read
`copy_ahead` pieces ahead, see `ava1_tune.h`). Smaller values make a fast link slower. For a program with 64 MiB in
all, 8, 4 and 1 MiB are a start. The file list of a job is in memory too and grows with the number of files.

## Long operations

An application's long-running work (deleting a tree, hashing, unpacking) can run as a job that
clients start with `job.run`, poll with `job.status` and stop with `job.cancel`:

```c
static int op_hash(void *arg, ava1_op_ctx_t *c, const uint8_t *args, size_t len) {
    /* ... ava1_op_set_total(c, files, bytes); ava1_op_add(c, 1, n); ...
     * check ava1_op_cancelled(c) between steps; ava1_op_set_result(c, body, body_len); */
    return AVA1_STATUS_OK;
}
ava1_op_register(MY_OP_HASH, op_hash, NULL);
ava1_op_register_ex(MY_OP_BACKUP, op_backup, NULL, AVA1_OP_ONCE); /* never re-run on a repeat */
```

Operation numbers are yours (put them in your extension schema, see
[extending.md](extending.md)).

## Trusting the client that launched the node

A node binary can carry a 64-byte trust slot that the client deploying it stamps with its own key
(and, optionally, a launch token). `ava1_trust_slot_key()` and `ava1_trust_slot_token()` read it,
so that client is trusted without pairing and can verify it reached the node it launched
(SPEC §5.1–5.2).
