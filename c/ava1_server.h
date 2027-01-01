/* The AVA1 server: one accept thread, one reader thread per connection, RPC worker
 * threads (SPEC.md §5–§9). */
#ifndef AVA1_SERVER_H
#define AVA1_SERVER_H

#include <stddef.h>
#include <stdint.h>

#include "ava1_gen.h"
#include "ava1_keys.h"

/* The data layer's view of the server (SPEC.md §12). Hooks run on a connection's reader
 * thread and must not block. */
typedef struct {
    /* A data-plane frame on the control connection of a paired session. Body borrowed. */
    int (*on_control)(const uint8_t sid[16], const uint8_t peer[32], uint8_t type, uint8_t flags,
                      const uint8_t *body, size_t len);
    /* Before reading a lane data frame's body: reserve `len` bytes (credit). Nonzero
     * refuses the frame and closes the lane. */
    int (*admit)(const uint8_t sid[16], uint16_t lane, size_t len);
    /* A lane data frame. Takes ownership of `body` (free with free()). body == NULL means
     * the admitted frame never arrived: release its reservation. Nonzero closes the lane. */
    int (*on_lane)(const uint8_t sid[16], uint16_t lane, uint8_t type, uint32_t seq, uint8_t *body,
                   size_t len);
    /* A lane joined (up = 1) or ended (up = 0). */
    void (*on_lane_change)(const uint8_t sid[16], uint16_t lane, int up);
    /* The control connection ended: park the session's jobs. */
    void (*on_session_end)(const uint8_t sid[16]);
} ava1_data_hooks_t;

/* Why one connection of a session ended (diagnostics only: never on the wire). Every connection
 * that sent at least one byte gets one record when it ends (ava1_server_cfg_t.on_end): lane 0 is
 * the control connection, so its record says why the session ended; a lane's says why that lane
 * did. Never renumber: an embedder may keep the numbers in a log. */
enum {
    AVA1_END_UNKNOWN = 0,
    AVA1_END_PEER_BYE = 1,          /* the peer said goodbye: a normal finish */
    AVA1_END_PEER_CLOSED = 2,       /* the peer closed the connection without a goodbye */
    AVA1_END_PEER_RESET = 3,        /* the connection was reset under us (err: ECONNRESET, EPIPE) */
    AVA1_END_PEER_ERROR = 4,        /* the peer sent an Error frame (err: its code) */
    AVA1_END_SOCKET_ERROR = 5,      /* another socket error (err: errno) */
    AVA1_END_IDLE_TIMEOUT = 6,      /* nothing received for dead_after_ms */
    AVA1_END_SLOW_FRAME = 7,        /* a frame arrived slower than min_frame_rate */
    AVA1_END_HANDSHAKE_TIMEOUT = 8, /* the handshake or Join did not finish within handshake_ms */
    AVA1_END_SEND_STALL = 9,        /* our send made no progress: the peer stopped reading (its window is full) */
    AVA1_END_QUEUE_FULL = 10,       /* our queue to the peer filled: it is not draining */
    AVA1_END_SEND_ERROR = 11,       /* our send failed (err: errno) */
    AVA1_END_PROTOCOL = 12,         /* a malformed or unexpected frame (detail names it) */
    AVA1_END_AUTH = 13,             /* a frame that does not open, a refused Join, a frame before pairing */
    AVA1_END_REFUSED = 14,          /* the device is blocked, or not paired while pairing is closed */
    AVA1_END_PAIRING_EXPIRED = 15,  /* a pairing that was not confirmed in time */
    AVA1_END_CREDIT = 16,           /* a lane frame over its credit, or over the data budget */
    AVA1_END_DATA_REFUSED = 17,     /* the data layer refused a frame (detail) */
    AVA1_END_NO_MEMORY = 18,        /* out of memory */
    AVA1_END_LIMIT = 19,            /* a session, connection, address or descriptor limit */
    AVA1_END_LANE_REPLACED = 20,    /* a newer connection took this lane over */
    AVA1_END_SESSION_REPLACED = 21, /* the same device opened a new session */
    AVA1_END_SESSION_ENDED = 22,    /* a lane of a session whose control connection had ended */
    AVA1_END_HANGUP = 23,           /* this side ended the session (ava1_server_hangup) */
    AVA1_END_FORGOTTEN = 24,        /* the device was removed from the trust store */
    AVA1_END_STOPPING = 25,         /* the server is stopping */
    AVA1_END_INTERNAL = 26,         /* no random source, a thread that would not start, a spent nonce */
    AVA1_END_COUNT
};

/* One connection's end. */
typedef struct {
    uint8_t sid[16];    /* all zero when it ended before it belonged to a session */
    uint16_t lane;      /* 0 = control */
    uint8_t reason;     /* AVA1_END_* */
    int err;            /* the errno or the AVA1 code behind it, or 0 */
    uint32_t ip;        /* peer address, network order (0 for a console this one dialled) */
    uint64_t age_ms;    /* how long the connection lived */
    uint64_t idle_ms;   /* since its last byte arrived */
    char peer_name[64]; /* what the device called itself; empty before the handshake */
    char detail[96];    /* which frame, which check; may be empty */
} ava1_end_t;

/* "peer-bye", "idle-timeout", ...: short, stable, one word. */
const char *ava1_end_reason_name(int reason);
/* One line, no newline: `sid=<first 8 bytes hex> lane=L reason=R err=E ip=A age_ms=N idle_ms=N
 * peer="P" detail="D"` (err text after the number when it is an errno). Quotes and control bytes
 * in P and D become '?'. Returns the length written (cut to cap - 1). */
size_t ava1_end_format(const ava1_end_t *e, char *out, size_t cap);
/* For data hooks (they run on the connection's reader thread): why the hook is about to refuse a
 * frame, so the record of the connection it closes says so. The first note of a connection stays. */
void ava1_server_end_note(int reason, int err, const char *detail);

typedef struct ava1_server_cfg {
    uint16_t port;              /* 0 = any free port (tests) */
    int bind_loopback;          /* 1 = 127.0.0.1 only (tests) */
    ava1_identity_t identity;
    char name[64];
    char peers_path[256];
    uint32_t ping_every_ms;
    uint32_t dead_after_ms;
    uint32_t handshake_ms;
    /* Bytes/s one frame must at least move at, after a dead_after grace; 0 = 8192. */
    uint32_t min_frame_rate;
    /* Pairing opens by itself for this long after start, but only while the peers
     * file is empty (SPEC.md §5 item 6). 0 = never by itself. */
    uint32_t pairing_window_s;
    /* Connections one source address may hold; 0 = 24. */
    uint32_t max_conns_per_ip;
    /* Sessions welcomed during a pairing window but not yet confirmed; 0 = 2. */
    uint32_t max_unpaired;
    /* Such a session ends when the window closes or after this long; 0 = 60 000 ms. */
    uint32_t pair_confirm_ms;
    /* An identical pairing request (same address, same key) is shown at most once per this
     * long; every other session shows its own code. 0 = 10 000 ms. */
    uint32_t notify_every_ms;
    /* Wrong guesses at the code one source address may make per pairing window; 0 = 5. */
    uint32_t max_pair_fails_per_ip;
    /* ... and everyone together, after which the window closes; 0 = 20. */
    uint32_t max_pair_fails_total;
    /* Pairing notifications, all addresses together: a burst of this many (0 = 3) ... */
    uint32_t notice_burst;
    /* ... then one per this long (0 = 1000 ms). When it is spent the newest session's code waits
     * and older waiting ones are dropped. */
    uint32_t notice_refill_ms;
    /* New pairing sessions one address may start per 10 s; 0 = 6. */
    uint32_t max_welcomes_per_ip;
    /* The trust slot carried a launch token (SPEC.md §5.2): a known client whose key is
     * launch_key gets ava1_launch_proof(launch_token, h) in its Welcome. No other does. */
    int has_launch;
    uint8_t launch_key[32];
    uint8_t launch_token[16];
    /* An unknown device started pairing: show its name and the code. */
    void (*on_pair_request)(const char *peer_name, uint32_t code);
    /* A key that is not in the trust store finished its handshake (not a ticket): 1 trust it now,
     * stored as a pairing would be; 0 the pairing rules above; -1 refuse it. NULL = 0. Called
     * with no server lock held. */
    int (*admit_new)(const uint8_t key[32], const char *peer_name, uint32_t ip);
    /* Nonzero: refuse this key even though it is trusted (the user blocked it). NULL = never. */
    int (*refused)(const uint8_t key[32]);
    /* What an operator should know (an unreadable peers file, a pairing not stored). */
    void (*log)(const char *msg);
    /* A connection ended (see ava1_end_t). Runs on that connection's own thread with no server
     * lock held, after the connection stopped serving; must not block for long. NULL = none. */
    void (*on_end)(const ava1_end_t *e);
    /* Runs on a worker thread. Returns an AVA1 status; writes the body to out. */
    int (*rpc)(uint16_t method, const uint8_t *body, uint32_t body_len, uint8_t *out, size_t cap,
               size_t *out_len);
    /* NULL: CAP_DATA_PLANE is not advertised; a lane data frame closes the lane, a
     * control data frame is ignored. */
    const ava1_data_hooks_t *data;
    uint64_t caps; /* advertised in ServerInfo */
    /* An RPC answered something other than OK. Many are ordinary ("no such folder", to an application that
     * looks for one), so what is worth a log line is the application's to say: with this set the library
     * prints nothing. `cause`: the answer's text, NUL-terminated and cut to 200 bytes. Runs on the RPC's
     * worker thread with no server lock held, before the answer is sent. NULL = one line to stderr each. */
    void (*on_rpc_fail)(uint16_t method, int status, const char *cause);
} ava1_server_cfg_t;

/* 0, or a negative errno. Waits up to 5 s for an earlier server's connections to end.
 * The accept loop replaces its listening socket after the process was frozen (a clock gap of
 * AVA1_RESUME_GAP_MS: a console's rest mode leaves the old one dead on the network) and when
 * poll or accept keep failing for AVA1_BROKEN_MS. */
int ava1_server_start(const ava1_server_cfg_t *cfg);
#define AVA1_RESUME_GAP_MS 10000u
#define AVA1_BROKEN_MS 3000u
#define AVA1_WATCH_MS 5000u /* how often the accept loop compares the two clocks */
/* Whether two readings of the monotonic and wall clocks (ms) taken by the accept loop, at least
 * AVA1_WATCH_MS apart, say the process was frozen in between (pure; exported for the tests). */
int ava1_server_resumed(uint64_t mono_prev, uint64_t mono_now, uint64_t real_prev, uint64_t real_now);
uint16_t ava1_server_port(void);
void ava1_server_open_pairing(uint32_t seconds);
int ava1_server_pairing_open(void);
uint32_t ava1_server_pair_guesses(void);

/* A device with a live session right now (full sessions only: not another console's ticket,
 * not a console this one dialled). */
typedef struct {
    uint8_t key[32];
    uint32_t ip; /* network order */
    char name[64]; /* what the device called itself in its handshake */
} ava1_online_t;
/* Fills up to max entries, one per device; returns how many. */
int ava1_server_online(ava1_online_t *out, int max);
/* Removes key from the trust store (saved) and ends its sessions. 0, or -1 when the store could
 * not be written (nothing changed). A key that was not trusted still has its sessions ended. */
int ava1_server_forget(const uint8_t key[32]);
int ava1_server_conns(void);
/* RPC workers running right now, all sessions (they are detached: this is the only count of them). */
int ava1_server_rpc_inflight(void);
/* An in-process caller of the RPC entry points (the console web UI): ava1_server_local_rpc_enter
 * counts the call in the in-flight RPCs ava1_payload_stop waits on (0), or refuses it once the
 * exit has begun (-1: do not call). Every 0 is paired with ava1_server_local_rpc_leave. */
int ava1_server_local_rpc_enter(void);
void ava1_server_local_rpc_leave(void);
/* Stops accepting; open connections notice within one ping interval. */
void ava1_server_stop(void);
/* Identity of the paired caller while an RPC callback runs on its worker thread. */
const uint8_t *ava1_server_rpc_peer(void);
/* Sets the calling thread's RPC identity, for a caller that runs RPC callbacks on its own thread
 * (the console web UI's workers act as their own fixed identity, not as a paired device). */
void ava1_server_set_rpc_peer(const uint8_t peer[32]);

/* The waiting send, for job threads, workers and lane writers: returns when the frame
 * is written. AVA1_E_CLOSED when the session (or lane) is not live. */
int ava1_server_send(const uint8_t sid[16], uint16_t lane, uint8_t type, uint8_t flags, uint32_t channel,
                     const uint8_t *body, size_t len);
/* Like ava1_server_send, but seals `frame` in place (header room ‖ body ‖ tag room)
 * and writes it once: the send for large frames, which never copy the body. */
int ava1_server_send_frame(const uint8_t sid[16], uint16_t lane, uint8_t type, uint32_t channel,
                           uint8_t *frame, size_t body_len);
/* The non-blocking send, for hooks (which run on reader threads): copies `body` onto
 * the connection's bounded writer queue and returns at once. A full queue closes that
 * connection and returns AVA1_E_BUSY. A hook never calls ava1_server_send. */
int ava1_server_post(const uint8_t sid[16], uint16_t lane, uint8_t type, uint8_t flags, uint32_t channel,
                     const uint8_t *body, size_t len);
/* Free entries left in the session's control post queue (0..AVA1_Q_ENTRIES), or -1 when
 * the session is not live. */
int ava1_server_post_room(const uint8_t sid[16]);
/* The ids of the session's live lanes (1..AVA1_MAX_LANES); returns how many. */
int ava1_server_lanes(const uint8_t sid[16], uint16_t out[AVA1_MAX_LANES]);

/* Console to console (SPEC.md §18). On the receiving console: a ticket for `key` to send one
 * job `job` into `root`, acting for `owner` (the device asking); the token goes to the sender.
 * 0, or -1. */
/* Whether this node advertises capability `cap` (cfg.caps). */
int ava1_server_has_cap(uint64_t cap);
int ava1_server_c2c_allow(const uint8_t key[32], const uint8_t job[16], const uint8_t owner[32], const char *root,
                          uint8_t token[16]);
/* On the sending console: dials host:port, proves the peer is `expect`, shows `token`, joins up
 * to `lanes` lanes and runs the session like an accepted one, except that the peer may make no
 * call and send nothing but its answers about `job` (it is the receiver of that one job).
 * 0 and *sid_out, or -1 with why. */
int ava1_server_dial(const char *host, uint16_t port, const uint8_t expect[32], const uint8_t token[16],
                     const uint8_t job[16], uint16_t lanes, uint8_t sid_out[16], char *why, size_t cap);
/* Opens the lanes (1..lanes) of a session this console dialled that are not up. Returns how many are up then. */
int ava1_server_dial_lanes(const uint8_t sid[16], const char *host, uint16_t port, uint16_t lanes);
/* The session is live (not ended, not hung up). */
int ava1_server_alive(const uint8_t sid[16]);
/* Bytes of data frames that came on the session's lanes, those of a frame that is still arriving included; `*frames`: how many
 * have come whole. */
uint64_t ava1_server_data_rx(const uint8_t sid[16], uint64_t *frames);
/* Ends a session: its connections are shut down and its jobs parked as their readers leave. */
void ava1_server_hangup(const uint8_t sid[16]);
#endif
