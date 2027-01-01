#include "ava1_server.h"
#include "ava1_pairlimit.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

#include "ava1_conn.h"
#include "ava1_frame.h"
#include "ava1_gen.h"
#include "ava1_manifest.h"
#include "ava1_noise.h"
#include "ava1_platform.h"
#include "ava1_rpc_gate.h"
#include "ava1_store.h"
#include "ava1_thread.h"
#include "monocypher.h"

#define MAX_SESSIONS 16
#define MAX_CONNS 64
#define CTRL_MAX 65536u
#define NONCES 64
#define RPC_WORKERS 8
#define RPC_OUT_MAX (256u * 1024u) /* SPEC.md §7.4: the largest reply body */
#define RPC_REQ_MAX (56u * 1024u)  /* ... and the largest request body */
#define MAX_PAIRING_WINDOW_S 600u
/* Several devices can share one address: a computer running the app and a Docker engine (Docker
 * Desktop shows every container as the host), each holding a few sessions. 12 left room for only
 * about three engines behind one address. */
#define MAX_CONNS_PER_IP 24u
#define MAX_UNPAIRED 2u
#define PAIR_CONFIRM_MS 60000u
#define NOTIFY_EVERY_MS 10000u
#define NOTICE_BURST 3u        /* pairing notifications, all addresses together: a burst of 3 ... */
#define NOTICE_REFILL_MS 1000u /* ... then one per second */
#define THREAD_STACK (256u * 1024u)
#define MGMT_STACK (512u * 1024u) /* = AVA1_MGMT_STACK; the thread test pins both */

static const uint8_t PROLOGUE[] = { 'A', 'V', 'A', '1', ' ', 'v', '1' };

/* A connection shared by its reader thread and any RPC workers: freed by the last. */
typedef struct {
    ava1_conn_t io;
    pthread_mutex_t reply_mu; /* one RPC worker at a time sends its reply; taken before mu */
    int refs;    /* under mu */
    uint32_t ip; /* source address (network order), for the per-address limit */
    int ip_held; /* under mu: still counted against ip (given back early on supersede) */
    int member;  /* under mu: the session slot this connection is listed in, or -1 */
    uint64_t data_rx;     /* bytes of lane data frames received, those of a frame still arriving included (atomic) */
    uint64_t data_frames; /* ... and how many have come whole (atomic) */
} conn_t;

/* Connections one session lists: its control, 8 lanes, and joins still proving
 * themselves. One that finds the list full simply is not listed (it is still counted
 * and released normally; it only misses the early release on supersede). */
#define MEMBERS 24

typedef struct {
    int used;
    int reserved; /* claimed by a handshake in progress; not yet joinable */
    uint8_t sid[16];
    uint8_t c2s[32];
    uint8_t s2c[32];
    int paired;
    uint32_t pair_code; /* the random code this session's screen shows (SPEC.md 5.5): never sent */
    uint8_t h[64];      /* the Noise handshake hash: part of the PAKE inputs */
    int pake_state;     /* 0 none, 1 PairPakeClient seen, 2 key ready, 3 spent by the confirm */
    uint8_t pake_k[32];
    int unpaired_hold;  /* reserved slot whose client is about to be welcomed unpaired */
    uint64_t since_ms;  /* when the session was welcomed */
    uint8_t peer_key[32];
    char peer_name[64];
    int rpc_inflight;
    uint32_t lane_gen[AVA1_MAX_LANES + 1];
    uint8_t nonces[NONCES][16];
    unsigned nonce_next;
    unsigned nonce_count;
    /* The same device connected again: this session is over. It keeps its slot until its
     * control thread leaves, but no lane may join it and it is no longer counted. */
    int superseded;
    uint8_t end_why; /* why it was superseded (AVA1_END_*): what its connections' records say */
    conn_t *members[MEMBERS];
    uint64_t data_rx, data_frames; /* under mu: what the lanes that have ended counted (conn_t) */
    /* This console dialled the peer (ava1_server_dial): its lanes are ours, no Join comes in. */
    int outbound;
    /* Admitted by a console-to-console ticket (SPEC.md §18): one job into one root, as the
     * device that asked for the ticket, and nothing else (no RPC, no other job). */
    int restricted;
    uint8_t r_job[16];
    uint8_t r_owner[32];
    char r_root[AVA1_MAX_PATH + 1];
    /* The live connection per lane (lane 0 = control); each holds a reference
     * (ava1_server_send/_post/_lanes). */
    conn_t *conn[AVA1_MAX_LANES + 1];
} sess_t;

/* What a session may do beyond the plain paired one (the sess_t fields of the same names). */
typedef struct {
    int outbound, restricted;
    uint8_t r_job[16];
    uint8_t r_owner[32];
    char r_root[AVA1_MAX_PATH + 1];
} sess_terms_t;

static struct {
    ava1_server_cfg_t cfg;
    int listen_fd;
    uint16_t port;
    pthread_t accept_thread;
    int accept_started;
    _Atomic int stopping;
    sess_t sessions[MAX_SESSIONS];
    int conns;
    uint64_t pairing_until_ms;
    ava1_peers_t peers;
    int peers_ok; /* 0: the peers file could not be read; never write it */
    /* Pairing limits (SPEC.md 5 item 5): real guesses per source address and in all, and the
     * per-address rate of new pairing sessions. */
    ava1_pairlimit_t pl;
    /* A token bucket over every pairing notification, whatever the address (milliseconds of
     * credit; one notification costs notice_refill_ms). When it is empty the newest session's
     * notification waits for credit and any older waiting one is dropped. */
    uint64_t notice_credit_ms, notice_last_ms, notice_seq;
    /* The notifications shown lately, so an identical request (same address, same key) is
     * not shown twice in a row; every other session shows its own code. */
    struct {
        uint32_t ip, code;
        uint8_t key[32];
        uint64_t at_ms;
        int used;
    } shown[8];
    struct {
        uint32_t ip;
        int n;
    } ips[MAX_CONNS];
} S = { .listen_fd = -1 };

static pthread_mutex_t mu = PTHREAD_MUTEX_INITIALIZER;
static __thread uint8_t rpc_peer[32];

/* Console-to-console tickets (SPEC.md §18), under mu. One admits one key, with its token,
 * for one job into one root; it lasts TICKET_MS from its last use, so a sender whose link
 * dropped can come back to resume. */
#define TICKETS 8
#define TICKET_MS (10u * 60u * 1000u)
static struct {
    int used;
    uint8_t key[32], token[16], job[16], owner[32];
    char root[AVA1_MAX_PATH + 1];
    uint64_t until_ms;
} tickets[TICKETS];

const uint8_t *ava1_server_rpc_peer(void) { return rpc_peer; }
void ava1_server_set_rpc_peer(const uint8_t peer[32]) { memcpy(rpc_peer, peer, sizeof rpc_peer); }
/* Serialises peers-file writes. Taken before mu, and held across the write so two
 * pairings land in order; mu itself is never held during file I/O. */
static pthread_mutex_t store_mu = PTHREAD_MUTEX_INITIALIZER;

static void slog(const char *fmt, ...) {
    char msg[256];
    va_list ap;
    if (!S.cfg.log) return;
    va_start(ap, fmt);
    vsnprintf(msg, sizeof msg, fmt, ap);
    va_end(ap);
    S.cfg.log(msg);
}

static uint32_t cfg_or(uint32_t v, uint32_t dflt) { return v ? v : dflt; }

static uint64_t now_ms(void);

/* ---- why a connection ended (ava1_end_t) ---------------------------------------------------- */

/* Each connection has its own reader thread (conn_main, outbound_main), so what is known about
 * how it ends lives in thread-local state: the first reason noted stays (later ones are what the
 * first caused, such as our own shutdown read back as a closed socket). */
static __thread struct {
    int active; /* a byte arrived: the connection gets a record */
    int noted;
    uint8_t reason;
    int err;
    uint64_t start_ms;
    uint8_t sid[16];
    uint16_t lane;
    char peer_name[64];
    char detail[96];
} t_end;

static void end_vnote(int reason, int err, const char *fmt, va_list ap) {
    if (t_end.noted) return;
    t_end.noted = 1;
    t_end.reason = (uint8_t)reason;
    t_end.err = err;
    vsnprintf(t_end.detail, sizeof t_end.detail, fmt, ap);
}

static void end_note(int reason, int err, const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    end_vnote(reason, err, fmt, ap);
    va_end(ap);
}

void ava1_server_end_note(int reason, int err, const char *detail) {
    end_note(reason, err, "%s", detail ? detail : "");
}

static void end_where(const uint8_t sid[16], uint16_t lane) {
    memcpy(t_end.sid, sid, 16);
    t_end.lane = lane;
}

/* Why this side broke the connection, if it did (a send that stalled or failed, a full queue). `what` was being
 * sent (NULL: not known here). */
static int end_from_broke(ava1_conn_t *c, const char *what) {
    int e = atomic_load(&c->broke_errno);
    switch (atomic_load(&c->broke_why)) {
    case AVA1_BROKE_SEND_STALL:
        end_note(AVA1_END_SEND_STALL, 0, "a send made no progress for %u ms: the peer stopped reading",
                 (unsigned)c->send_idle_ms);
        return 1;
    case AVA1_BROKE_SEND_ERROR:
        end_note(e == ECONNRESET || e == EPIPE ? AVA1_END_PEER_RESET : AVA1_END_SEND_ERROR, e, "sending%s%s: %s",
                 what ? " " : "", what ? what : "", e ? strerror(e) : "failed");
        return 1;
    case AVA1_BROKE_QUEUE_FULL:
        end_note(AVA1_END_QUEUE_FULL, 0, "the queue to the peer filled: it is not reading");
        return 1;
    case AVA1_BROKE_NONCE:
        end_note(AVA1_END_INTERNAL, 0, "the nonce space is spent");
        return 1;
    case AVA1_BROKE_NO_MEMORY:
        end_note(AVA1_END_NO_MEMORY, e, "no memory to send a frame");
        return 1;
    default:
        return 0;
    }
}

/* A send of ours failed (`what` it was). */
static void end_from_send(ava1_conn_t *c, const char *what) {
    if (!end_from_broke(c, what)) end_note(AVA1_END_SEND_ERROR, c->tx_errno, "sending %s failed", what);
}

/* A read failed with rc (AVA1_E_*); `body`: it was reading a frame's body. */
static void end_from_read(ava1_conn_t *c, int rc, int body) {
    int e = c->rx_errno;
    if (end_from_broke(c, NULL)) return;
    switch (rc) {
    case AVA1_E_CLOSED:
        end_note(AVA1_END_PEER_CLOSED, 0, "the peer closed the connection");
        break;
    case AVA1_E_IO:
        if (e == ECONNRESET || e == EPIPE) end_note(AVA1_END_PEER_RESET, e, "%s", strerror(e));
        else end_note(AVA1_END_SOCKET_ERROR, e, "%s", e ? strerror(e) : "read failed");
        break;
    case AVA1_E_TIMEOUT:
        if (!c->idle_ms) end_note(AVA1_END_HANDSHAKE_TIMEOUT, 0, "the handshake did not finish in time");
        else if (body && now_ms() - c->last_rx_ms < c->idle_ms)
            end_note(AVA1_END_SLOW_FRAME, 0, "a frame arrived slower than %u bytes/s", (unsigned)c->min_rate);
        else end_note(AVA1_END_IDLE_TIMEOUT, 0, "nothing received for %u ms", (unsigned)c->idle_ms);
        break;
    case AVA1_E_TAG:
        end_note(AVA1_END_AUTH, rc, "a frame did not open under the connection's key");
        break;
    case AVA1_E_TOOLONG:
        end_note(AVA1_END_PROTOCOL, rc, "a frame larger than allowed");
        break;
    default:
        end_note(AVA1_END_PROTOCOL, rc, "a bad frame header (%d)", rc);
        break;
    }
}

static const char *const END_NAMES[AVA1_END_COUNT] = {
    "unknown",         "peer-bye",         "peer-closed",   "peer-reset",        "peer-error",
    "socket-error",    "idle-timeout",     "slow-frame",    "handshake-timeout", "send-stall",
    "queue-full",      "send-error",       "protocol",      "auth",              "refused",
    "pairing-expired", "credit",           "data-refused",  "no-memory",         "limit",
    "lane-replaced",   "session-replaced", "session-ended", "hangup",            "forgotten",
    "stopping",        "internal",
};

const char *ava1_end_reason_name(int reason) {
    return reason >= 0 && reason < AVA1_END_COUNT ? END_NAMES[reason] : "unknown";
}

/* Printable ASCII without quotes: one line that cannot be forged into two. */
static void end_clean(const char *in, char *out, size_t cap) {
    size_t i;
    for (i = 0; i + 1 < cap && in[i]; i++) {
        unsigned char ch = (unsigned char)in[i];
        out[i] = (ch < 0x20 || ch >= 0x7f || ch == '"') ? '?' : (char)ch;
    }
    out[i] = '\0';
}

size_t ava1_end_format(const ava1_end_t *e, char *out, size_t cap) {
    char name[64], det[96];
    uint32_t ip = ntohl(e->ip);
    int n;
    if (!cap) return 0;
    end_clean(e->peer_name, name, sizeof name);
    end_clean(e->detail, det, sizeof det);
    n = snprintf(out, cap,
                 "sid=%02x%02x%02x%02x%02x%02x%02x%02x lane=%u reason=%s err=%d ip=%u.%u.%u.%u age_ms=%llu "
                 "idle_ms=%llu peer=\"%s\" detail=\"%s\"",
                 e->sid[0], e->sid[1], e->sid[2], e->sid[3], e->sid[4], e->sid[5], e->sid[6], e->sid[7],
                 (unsigned)e->lane, ava1_end_reason_name(e->reason), e->err, ip >> 24, (ip >> 16) & 0xffu,
                 (ip >> 8) & 0xffu, ip & 0xffu, (unsigned long long)e->age_ms, (unsigned long long)e->idle_ms,
                 name, det);
    if (n < 0) {
        out[0] = '\0';
        return 0;
    }
    return (size_t)n < cap ? (size_t)n : cap - 1;
}

/* Hands the embedder this thread's connection record (once a byte arrived). No lock held. */
static void end_emit(ava1_conn_t *c, uint32_t ip) {
    ava1_end_t e;
    uint64_t t = now_ms();
    if (!t_end.active || !S.cfg.on_end) return;
    memset(&e, 0, sizeof e);
    memcpy(e.sid, t_end.sid, 16);
    e.lane = t_end.lane;
    e.reason = t_end.noted ? t_end.reason : AVA1_END_UNKNOWN;
    e.err = t_end.err;
    e.ip = ip;
    e.age_ms = t - t_end.start_ms;
    e.idle_ms = c->last_rx_ms ? t - c->last_rx_ms : e.age_ms;
    snprintf(e.peer_name, sizeof e.peer_name, "%s", t_end.peer_name);
    snprintf(e.detail, sizeof e.detail, "%s", t_end.detail);
    S.cfg.on_end(&e);
}

/* A record for a connection refused before it had a thread (the accept loop: a limit, or no
 * descriptor left). At most one a second; the ones left out are counted in the next. Accept loop
 * only. */
static void end_refused(uint32_t ip, int err, const char *why) {
    static uint64_t last_ms;
    static unsigned skipped;
    ava1_end_t e;
    uint64_t t = now_ms();
    if (!S.cfg.on_end) return;
    if (last_ms && t - last_ms < 1000u) {
        skipped++;
        return;
    }
    last_ms = t;
    memset(&e, 0, sizeof e);
    e.reason = AVA1_END_LIMIT;
    e.err = err;
    e.ip = ip;
    if (skipped) snprintf(e.detail, sizeof e.detail, "%s (and %u more refused)", why, skipped);
    else snprintf(e.detail, sizeof e.detail, "%s", why);
    skipped = 0;
    S.cfg.on_end(&e);
}

/* Monotonic only: a settimeofday jump on the console must not age or revive anything. */
static uint64_t now_ms(void) { return ava1_now_ms(); }

static void set_timeouts(int fd, uint32_t ms) {
    struct timeval tv;
    tv.tv_sec = (time_t)(ms / 1000u);
    tv.tv_usec = (suseconds_t)((ms % 1000u) * 1000u);
    (void)setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
    (void)setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
}

static int spawn_detached_stack(void *(*fn)(void *), void *arg, size_t stack) {
    pthread_attr_t attr;
    pthread_t t;
    int rc;
    if (pthread_attr_init(&attr) != 0) return -1;
    (void)pthread_attr_setstacksize(&attr, stack);
    (void)pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
    rc = ava1_thread_create(&t, &attr, fn, arg);
    pthread_attr_destroy(&attr);
    return rc == 0 ? 0 : -1;
}

static int spawn_detached(void *(*fn)(void *), void *arg) { return spawn_detached_stack(fn, arg, THREAD_STACK); }

/* Management methods (4 and up, except the data plane's 16-19) call handlers written for the
 * old management thread, which had 512 KiB; everything else keeps the 256 KiB rule. */
static size_t rpc_stack(uint16_t method) {
    return (method >= 4 && !(method >= 16 && method <= 19)) ? MGMT_STACK : THREAD_STACK;
}

static void conn_get(conn_t *k) {
    pthread_mutex_lock(&mu);
    k->refs++;
    pthread_mutex_unlock(&mu);
}

/* Caller holds mu. Gives back k's place in its address's count, once. */
static void release_ip_locked(conn_t *k) {
    int i;
    if (!k->ip_held) return;
    k->ip_held = 0;
    for (i = 0; i < MAX_CONNS; i++) {
        if (S.ips[i].n > 0 && S.ips[i].ip == k->ip) {
            S.ips[i].n--;
            break;
        }
    }
}

/* Caller holds mu. Lists k in session idx, so a supersede can reach it. */
static void member_add_locked(int idx, conn_t *k) {
    int i;
    for (i = 0; i < MEMBERS; i++) {
        if (!S.sessions[idx].members[i]) {
            S.sessions[idx].members[i] = k;
            k->member = idx;
            return;
        }
    }
}

/* Takes k off its session's list; before k can be freed. */
static void member_drop(conn_t *k) {
    int i;
    pthread_mutex_lock(&mu);
    if (k->member >= 0) {
        for (i = 0; i < MEMBERS; i++)
            if (S.sessions[k->member].members[i] == k) S.sessions[k->member].members[i] = NULL;
        k->member = -1;
    }
    pthread_mutex_unlock(&mu);
}

/* Caller holds mu. One session per device (SPEC.md §8): a device that has just proved
 * its key in a new handshake replaces any session it still has. A client reconnecting
 * after its link died must not be refused because of its own dead connections, which
 * would otherwise linger until dead_after: they are shut down now (waking their
 * threads) and their per-address counts given back at once. */
static int supersede_locked(int keep, const uint8_t peer[32], const sess_terms_t *k) {
    int i, m, n = 0;
    for (i = 0; i < MAX_SESSIONS; i++) {
        sess_t *s = &S.sessions[i];
        if (i == keep || !s->used || s->superseded || memcmp(s->peer_key, peer, 32) != 0) continue;
        /* A console this one dialled is not that device reconnecting; a ticket's session (another
         * console sending) replaces only an earlier session for the same job, so two sends from
         * one console run side by side. */
        if (s->outbound) continue;
        if ((k->restricted || s->restricted) &&
            !(k->restricted && s->restricted && memcmp(k->r_job, s->r_job, 16) == 0))
            continue;
        s->superseded = 1;
        n++;
        if (!s->end_why) s->end_why = AVA1_END_SESSION_REPLACED;
        for (m = 0; m < MEMBERS; m++) {
            if (!s->members[m]) continue;
            release_ip_locked(s->members[m]);
            shutdown(s->members[m]->io.fd, SHUT_RDWR);
        }
    }
    return n;
}

/* The last reference closes the socket and frees the connection. */
static void conn_put(conn_t *k) {
    int last;
    pthread_mutex_lock(&mu);
    last = --k->refs == 0;
    if (last) {
        S.conns--;
        release_ip_locked(k);
    }
    pthread_mutex_unlock(&mu);
    if (!last) return;
    /* The writer is joined before the fd is closed: an in-flight send must not be able
     * to hit an fd number the accept loop has already reused. Every path to the last
     * reference has shut the socket down first (conn_main, supersede_locked), so the
     * join is bounded. */
    ava1_conn_destroy(&k->io);
    pthread_mutex_destroy(&k->reply_mu);
    close(k->io.fd);
    crypto_wipe(k, sizeof *k);
    free(k);
}

static int send_error(ava1_conn_t *c, uint16_t code, const char *msg) {
    ava1_error_t e;
    uint8_t b[320];
    ava1_w_t w;
    char text[257];
    snprintf(text, sizeof text, "%s", msg);
    ava1_text_clean(text);
    memset(&e, 0, sizeof e);
    e.code = code;
    e.message = (const uint8_t *)text;
    e.message_len = (uint16_t)strlen(text);
    ava1_w_init(&w, b, sizeof b);
    if (ava1_error_encode(&e, &w) != 0) return -1;
    return ava1_conn_send(c, AVA1_TYPE_ERROR, 0, b, w.len);
}

/* Ping and Pong share their fields, so one encoder serves both. Liveness frames never
 * wait for the write lock: whoever holds it is sending data, which is proof of life. */
static int send_liveness(ava1_conn_t *c, uint8_t type, uint32_t seq, uint64_t t_us) {
    ava1_ping_t p;
    uint8_t b[32];
    ava1_w_t w;
    memset(&p, 0, sizeof p);
    p.seq = seq;
    p.t_us = t_us;
    ava1_w_init(&w, b, sizeof b);
    if (ava1_ping_encode(&p, &w) != 0) return -1;
    return ava1_conn_try_send(c, type, 0, b, w.len);
}

/* Printable ASCII only: names end up in the peers file and in notifications. */
static void clean_name(const uint8_t *p, uint16_t n, char out[64]) {
    size_t i, k = 0;
    for (i = 0; i < n && k < 63; i++) {
        uint8_t ch = p[i];
        out[k++] = (ch < 0x20 || ch >= 0x7f) ? '?' : (char)ch;
    }
    out[k] = 0;
}

/* Claims a slot before any handshake work, so the limit is enforced up front. */
static int sess_reserve(void) {
    int i, idx = -1;
    pthread_mutex_lock(&mu);
    for (i = 0; i < MAX_SESSIONS; i++) {
        if (!S.sessions[i].used && !S.sessions[i].reserved) {
            memset(&S.sessions[i], 0, sizeof S.sessions[i]);
            S.sessions[i].reserved = 1;
            idx = i;
            break;
        }
    }
    pthread_mutex_unlock(&mu);
    return idx;
}

static void sess_release(int idx) {
    pthread_mutex_lock(&mu);
    if (!S.sessions[idx].used) {
        S.sessions[idx].reserved = 0;
        S.sessions[idx].unpaired_hold = 0;
    }
    pthread_mutex_unlock(&mu);
}

/* Caller holds mu. Sessions welcomed (or about to be) without being paired. */
static unsigned unpaired_locked(void) {
    unsigned n = 0;
    int i;
    for (i = 0; i < MAX_SESSIONS; i++) {
        const sess_t *s = &S.sessions[i];
        if ((s->used && !s->paired && !s->superseded) || (!s->used && s->reserved && s->unpaired_hold)) n++;
    }
    return n;
}

int ava1_server_c2c_allow(const uint8_t key[32], const uint8_t job[16], const uint8_t owner[32], const char *root,
                          uint8_t token[16]) {
    int i, slot = 0;
    uint64_t t = now_ms();
    if (strlen(root) > AVA1_MAX_PATH || ava1_platform_random(token, 16) != 0) return -1;
    pthread_mutex_lock(&mu);
    /* The same sender and job again (a retry) replaces its ticket; else a free or expired
     * slot; else the one that expires first. */
    for (i = 0; i < TICKETS; i++) {
        if (tickets[i].used && memcmp(tickets[i].key, key, 32) == 0 && memcmp(tickets[i].job, job, 16) == 0) {
            slot = i;
            break;
        }
        if (!tickets[i].used || tickets[i].until_ms <= t) slot = i;
        else if (tickets[slot].used && tickets[slot].until_ms > t && tickets[i].until_ms < tickets[slot].until_ms)
            slot = i;
    }
    tickets[slot].used = 1;
    memcpy(tickets[slot].key, key, 32);
    memcpy(tickets[slot].token, token, 16);
    memcpy(tickets[slot].job, job, 16);
    memcpy(tickets[slot].owner, owner, 32);
    snprintf(tickets[slot].root, sizeof tickets[slot].root, "%s", root);
    tickets[slot].until_ms = t + TICKET_MS;
    pthread_mutex_unlock(&mu);
    return 0;
}

/* Caller holds mu. The live ticket for this key and token, renewed, or -1. */
static int ticket_take_locked(const uint8_t key[32], const uint8_t token[16]) {
    int i;
    uint64_t t = now_ms();
    for (i = 0; i < TICKETS; i++)
        if (tickets[i].used && tickets[i].until_ms > t && memcmp(tickets[i].key, key, 32) == 0 &&
            ava1_peers_contains(&S.peers, tickets[i].owner) && /* removed since: so is what it allowed */
            crypto_verify16(tickets[i].token, token) == 0) {
            tickets[i].until_ms = t + TICKET_MS;
            return i;
        }
    return -1;
}

/* Caller holds mu. The terms a ticket gave still stand: the ticket has not been withdrawn since. */
static int ticket_stands_locked(const uint8_t key[32], const sess_terms_t *t) {
    int i;
    for (i = 0; i < TICKETS; i++)
        if (tickets[i].used && memcmp(tickets[i].key, key, 32) == 0 && memcmp(tickets[i].job, t->r_job, 16) == 0 &&
            memcmp(tickets[i].owner, t->r_owner, 32) == 0)
            return 1;
    return 0;
}

/* Fills a slot from sess_reserve; k is its control connection. The session's terms (NULL: none)
 * are written in the same locked section that publishes it, so no reader sees it without them.
 * -1 (nothing filled) when what was decided before no longer holds: the device was removed or its ticket
 * withdrawn meanwhile, or a live session has this id (a console we dial chooses it: taking one in use
 * would hand that console the other session's frames). */
static int sess_fill(int idx, conn_t *k, const uint8_t sid[16], const uint8_t c2s[32], const uint8_t s2c[32],
                      int paired, const uint8_t peer[32], const char *name, const sess_terms_t *t) {
    int i, ok = 1;
    pthread_mutex_lock(&mu);
    for (i = 0; i < MAX_SESSIONS; i++)
        if (S.sessions[i].used && memcmp(S.sessions[i].sid, sid, 16) == 0) ok = 0;
    if (!(t && t->outbound)) {
        if (t && t->restricted) ok = ok && ticket_stands_locked(peer, t);
        else if (paired) ok = ok && ava1_peers_contains(&S.peers, peer);
        /* another handshake of the same device may have been welcomed since the first look */
        if (ok && t) (void)supersede_locked(idx, peer, t);
    }
    if (!ok) {
        pthread_mutex_unlock(&mu);
        return -1;
    }
    {
        sess_t *s = &S.sessions[idx];
        memset(s, 0, sizeof *s);
        if (t) {
            s->outbound = t->outbound;
            s->restricted = t->restricted;
            memcpy(s->r_job, t->r_job, 16);
            memcpy(s->r_owner, t->r_owner, 32);
            memcpy(s->r_root, t->r_root, sizeof s->r_root);
        }
        member_add_locked(idx, k);
        s->used = 1;
        memcpy(s->sid, sid, 16);
        memcpy(s->c2s, c2s, 32);
        memcpy(s->s2c, s2c, 32);
        s->paired = paired;
        s->since_ms = now_ms();
        memcpy(s->peer_key, peer, 32);
        snprintf(s->peer_name, sizeof s->peer_name, "%s", name);
    }
    pthread_mutex_unlock(&mu);
    return 0;
}

static void sess_remove(int idx, const uint8_t sid[16]) {
    conn_t *held[AVA1_MAX_LANES + 1];
    int n = 0;
    uint16_t l;
    pthread_mutex_lock(&mu);
    if (S.sessions[idx].used && memcmp(S.sessions[idx].sid, sid, 16) == 0) {
        /* The lane threads each hold their own reference and withdraw it themselves;
         * these are the registry's references, released after the slot is wiped. */
        for (l = 0; l <= AVA1_MAX_LANES; l++)
            if (S.sessions[idx].conn[l]) held[n++] = S.sessions[idx].conn[l];
        crypto_wipe(&S.sessions[idx], sizeof S.sessions[idx]);
    }
    pthread_mutex_unlock(&mu);
    while (n > 0) conn_put(held[--n]);
}

/* Caller holds mu. A live (not superseded) session. */
static int sess_find_locked(const uint8_t sid[16]) {
    int i;
    for (i = 0; i < MAX_SESSIONS; i++)
        if (S.sessions[i].used && !S.sessions[i].superseded && memcmp(S.sessions[i].sid, sid, 16) == 0)
            return i;
    return -1;
}

/* Caller holds mu. */
static int sess_is_locked(int idx, const uint8_t sid[16]) {
    return S.sessions[idx].used && memcmp(S.sessions[idx].sid, sid, 16) == 0;
}

static int lane_current(int idx, const uint8_t sid[16], uint16_t lane, uint32_t gen) {
    int ok;
    pthread_mutex_lock(&mu);
    ok = sess_is_locked(idx, sid) && !S.sessions[idx].superseded && S.sessions[idx].lane_gen[lane] == gen;
    pthread_mutex_unlock(&mu);
    return ok;
}

/* Whether the session's own state ended this connection (stop, supersede, hangup, a newer lane,
 * a session already gone): noted, 1. Checked before a failed read is blamed on the peer, since
 * those paths shut the socket down and the read then sees it closed. */
static int end_from_session(int idx, const uint8_t sid[16], uint16_t lane, uint32_t gen) {
    int why = 0;
    if (S.stopping) {
        end_note(AVA1_END_STOPPING, 0, "the server is stopping");
        return 1;
    }
    pthread_mutex_lock(&mu);
    if (!sess_is_locked(idx, sid)) why = lane ? AVA1_END_SESSION_ENDED : 0;
    else if (S.sessions[idx].superseded)
        why = S.sessions[idx].end_why ? S.sessions[idx].end_why : AVA1_END_SESSION_REPLACED;
    else if (lane && S.sessions[idx].lane_gen[lane] != gen) why = AVA1_END_LANE_REPLACED;
    pthread_mutex_unlock(&mu);
    switch (why) {
    case 0: return 0;
    case AVA1_END_SESSION_ENDED: end_note(why, 0, "its session's control connection had ended"); break;
    case AVA1_END_SESSION_REPLACED: end_note(why, 0, "the device opened a new session"); break;
    case AVA1_END_LANE_REPLACED: end_note(why, 0, "a newer connection took lane %u over", (unsigned)lane); break;
    case AVA1_END_HANGUP: end_note(why, 0, "this console ended the session"); break;
    case AVA1_END_FORGOTTEN: end_note(why, 0, "the device was removed from the trusted devices"); break;
    default: end_note(why, 0, "%s", ""); break;
    }
    return 1;
}

static int is_data_type(uint8_t t) { return t >= 0x20 && t <= 0x3F; }

/* Adds what the lane connection `k` has counted. */
static void add_count(uint64_t *rx, uint64_t *frames, const conn_t *k) {
    *rx += __atomic_load_n(&k->data_rx, __ATOMIC_RELAXED);
    *frames += __atomic_load_n(&k->data_frames, __ATOMIC_RELAXED);
}

/* Publishes `k` as the session's connection for `lane` (taking a reference), unless a newer connection has
 * taken the lane since (`gen`; the control connection has none). 1 when it replaced another one. */
static int conn_publish(int idx, const uint8_t sid[16], uint16_t lane, uint32_t gen, conn_t *k) {
    conn_t *old = NULL;
    if (lane > AVA1_MAX_LANES) return 0;
    pthread_mutex_lock(&mu);
    if (sess_is_locked(idx, sid) && (!lane || S.sessions[idx].lane_gen[lane] == gen)) {
        old = S.sessions[idx].conn[lane];
        if (old) add_count(&S.sessions[idx].data_rx, &S.sessions[idx].data_frames, old);
        S.sessions[idx].conn[lane] = k;
        k->refs++;
    }
    pthread_mutex_unlock(&mu);
    if (old) conn_put(old);
    return old != NULL;
}

/* Withdraws `k` if it is still the published connection for `lane`. */
static void conn_withdraw(int idx, const uint8_t sid[16], uint16_t lane, conn_t *k) {
    int mine = 0;
    if (lane > AVA1_MAX_LANES) return;
    pthread_mutex_lock(&mu);
    if (sess_is_locked(idx, sid) && S.sessions[idx].conn[lane] == k) {
        add_count(&S.sessions[idx].data_rx, &S.sessions[idx].data_frames, k);
        S.sessions[idx].conn[lane] = NULL;
        mine = 1;
    }
    pthread_mutex_unlock(&mu);
    if (mine) conn_put(k);
}

/* A lane's connection and what the data layer is told of it change together: with two connections of one
 * lane (a client that joined again before the old one was seen to be dead), the old one's "down" must not
 * come after the new one's "up", or the data layer stops sending on a lane that is alive. */
static pthread_mutex_t lane_mu = PTHREAD_MUTEX_INITIALIZER;

static void lane_event(const uint8_t sid[16], uint16_t lane, int up) {
    if (S.cfg.data && S.cfg.data->on_lane_change) S.cfg.data->on_lane_change(sid, lane, up);
}

static void lane_publish(int idx, const uint8_t sid[16], uint16_t lane, uint32_t gen, conn_t *k) {
    int current;
    pthread_mutex_lock(&lane_mu);
    if (conn_publish(idx, sid, lane, gen, k)) lane_event(sid, lane, 0); /* the one it replaced */
    pthread_mutex_lock(&mu);
    current = sess_is_locked(idx, sid) && S.sessions[idx].conn[lane] == k;
    pthread_mutex_unlock(&mu);
    if (current) lane_event(sid, lane, 1);
    pthread_mutex_unlock(&lane_mu);
}

static void lane_withdraw(int idx, const uint8_t sid[16], uint16_t lane, conn_t *k) {
    int other;
    pthread_mutex_lock(&lane_mu);
    pthread_mutex_lock(&mu);
    other = sess_is_locked(idx, sid) && S.sessions[idx].conn[lane] && S.sessions[idx].conn[lane] != k;
    pthread_mutex_unlock(&mu);
    conn_withdraw(idx, sid, lane, k);
    if (!other) lane_event(sid, lane, 0);
    pthread_mutex_unlock(&lane_mu);
}

/* A referenced connection for (sid, lane), or NULL. Release with conn_put. */
static conn_t *conn_lookup(const uint8_t sid[16], uint16_t lane) {
    conn_t *k = NULL;
    int idx;
    if (lane > AVA1_MAX_LANES) return NULL;
    pthread_mutex_lock(&mu);
    idx = sess_find_locked(sid);
    if (idx >= 0 && S.sessions[idx].conn[lane]) {
        k = S.sessions[idx].conn[lane];
        k->refs++;
    }
    pthread_mutex_unlock(&mu);
    return k;
}

int ava1_server_send(const uint8_t sid[16], uint16_t lane, uint8_t type, uint8_t flags, uint32_t channel,
                     const uint8_t *body, size_t len) {
    conn_t *k = conn_lookup(sid, lane);
    int rc;
    if (!k) return AVA1_E_CLOSED;
    rc = ava1_conn_send_flags(&k->io, type, flags, channel, body, len);
    conn_put(k);
    return rc;
}

int ava1_server_send_frame(const uint8_t sid[16], uint16_t lane, uint8_t type, uint32_t channel, uint8_t *frame,
                           size_t body_len) {
    conn_t *k = conn_lookup(sid, lane);
    int rc;
    if (!k) return AVA1_E_CLOSED;
    rc = ava1_conn_send_frame(&k->io, type, channel, frame, body_len);
    conn_put(k);
    return rc;
}

int ava1_server_post(const uint8_t sid[16], uint16_t lane, uint8_t type, uint8_t flags, uint32_t channel,
                     const uint8_t *body, size_t len) {
    conn_t *k = conn_lookup(sid, lane);
    int rc;
    if (!k) return AVA1_E_CLOSED;
    rc = ava1_conn_post(&k->io, type, flags, channel, body, len);
    conn_put(k);
    return rc;
}

/* Free entries of the session's control post queue: a hook decides whether a post can
 * still be absorbed or must wait for the socket instead (a full queue closes the
 * connection). -1: no such session. */
int ava1_server_post_room(const uint8_t sid[16]) {
    conn_t *k = conn_lookup(sid, 0);
    int room;
    if (!k) return -1;
    pthread_mutex_lock(&k->io.qmu);
    room = (int)AVA1_Q_ENTRIES - (int)k->io.q_n;
    pthread_mutex_unlock(&k->io.qmu);
    conn_put(k);
    return room;
}

int ava1_server_lanes(const uint8_t sid[16], uint16_t out[AVA1_MAX_LANES]) {
    int idx, n = 0;
    uint16_t l;
    pthread_mutex_lock(&mu);
    idx = sess_find_locked(sid);
    if (idx >= 0)
        for (l = 1; l <= AVA1_MAX_LANES; l++)
            if (S.sessions[idx].conn[l]) out[n++] = l;
    pthread_mutex_unlock(&mu);
    return n;
}

/* Caller holds mu. */
static int nonce_seen(const sess_t *s, const uint8_t n[16]) {
    unsigned i;
    for (i = 0; i < s->nonce_count; i++)
        if (memcmp(s->nonces[i], n, 16) == 0) return 1;
    return 0;
}

/* Caller holds mu. */
static void nonce_add(sess_t *s, const uint8_t n[16]) {
    memcpy(s->nonces[s->nonce_next], n, 16);
    s->nonce_next = (s->nonce_next + 1) % NONCES;
    if (s->nonce_count < NONCES) s->nonce_count++;
}

static int send_status(ava1_conn_t *c, uint32_t ch, uint16_t status, const uint8_t *body, size_t len) {
    ava1_rpc_response_t resp;
    ava1_w_t w;
    uint8_t small[256], *frame = len + 64 <= sizeof small ? small : malloc(len + 64);
    int rc;
    if (!frame) return ava1_conn_give_up(c); /* its caller waits for it */
    memset(&resp, 0, sizeof resp);
    resp.status = status;
    resp.body = body;
    resp.body_len = (uint32_t)len;
    ava1_w_init(&w, frame, len + 64);
    rc = ava1_rpc_response_encode(&resp, &w);
    if (rc == 0) rc = ava1_conn_send(c, AVA1_TYPE_RPC_RESPONSE, ch, frame, w.len);
    if (frame != small) free(frame);
    return rc;
}

/* The notice bucket (SPEC.md 4.6). Caller holds mu. Takes a token when there is one: 0, else
 * the credit stays and 1 is returned (then notice_wait_locked says how long until one). */
static uint64_t notice_cap_ms(void) {
    return (uint64_t)cfg_or(S.cfg.notice_burst, NOTICE_BURST) * cfg_or(S.cfg.notice_refill_ms, NOTICE_REFILL_MS);
}

static int notice_take_locked(uint64_t t) {
    uint64_t refill = cfg_or(S.cfg.notice_refill_ms, NOTICE_REFILL_MS), cap = notice_cap_ms();
    S.notice_credit_ms += t - S.notice_last_ms;
    S.notice_last_ms = t;
    if (S.notice_credit_ms > cap) S.notice_credit_ms = cap;
    if (S.notice_credit_ms < refill) return 1;
    S.notice_credit_ms -= refill;
    return 0;
}

static uint64_t notice_wait_locked(void) {
    uint64_t refill = cfg_or(S.cfg.notice_refill_ms, NOTICE_REFILL_MS);
    return S.notice_credit_ms >= refill ? 0 : refill - S.notice_credit_ms;
}

/* A wrong guess at the code (the guess was reserved before the proof was evaluated, so it is
 * already counted). Logged per source address; when the global cap on guesses is spent the
 * window closes until a paired device (or a restart) reopens it. The address's next knock shows
 * a new code at once. Caller holds mu. */
static void guess_failed_locked(const sess_t *s, uint32_t ip) {
    uint32_t h = ntohl(ip);
    unsigned i;
    slog("ava1: pairing refused: wrong code from %s at %u.%u.%u.%u (%u of %u in all)", s->peer_name, h >> 24,
         (h >> 16) & 0xffu, (h >> 8) & 0xffu, h & 0xffu, S.pl.total, S.pl.total_max);
    for (i = 0; i < 8; i++)
        if (S.shown[i].used && S.shown[i].ip == ip) S.shown[i].used = 0;
    if (ava1_pl_spent(&S.pl)) {
        S.pairing_until_ms = 0;
        slog("ava1: too many wrong pairing codes: the window is closed");
    }
}

/* SPEC.md 5.5, the first half of the pairing: the client's public value arrives, ours is
 * computed from the code only this console's screen shows. Once per session. 1 closes. */
static int pair_pake(ava1_conn_t *c, int idx, uint32_t ip, uint32_t ch, const uint8_t *body, size_t len) {
    ava1_pair_pake_client_t m;
    ava1_pair_pake_server_t r;
    uint8_t h[64], x[32], g[32], yb[32], k[32], b[64];
    uint32_t code;
    ava1_w_t w;
    int ok = 0, rc;
    pthread_mutex_lock(&mu);
    {
        sess_t *s = &S.sessions[idx];
        if (s->paired || s->pake_state) {
            pthread_mutex_unlock(&mu);
            return 1;
        }
        s->pake_state = 1;
        if (now_ms() >= S.pairing_until_ms) {
            pthread_mutex_unlock(&mu);
            (void)send_error(c, AVA1_ERR_PAIRING_CLOSED, "pairing is closed");
            return 1;
        }
        if (!ava1_pl_guess_allowed(&S.pl, ip, now_ms())) {
            pthread_mutex_unlock(&mu);
            (void)send_error(c, AVA1_ERR_PAIRING_CLOSED, "too many wrong codes from this address");
            return 1;
        }
        memcpy(h, s->h, 64);
        code = s->pair_code;
    }
    pthread_mutex_unlock(&mu);
    /* Nothing below reveals anything about the code, so none of it counts as a guess. */
    if (ava1_pair_pake_client_decode(body, len, &m) != 0 || ava1_platform_random(x, 32) != 0) return 1;
    ava1_cpace_generator(h, code, g);
    if (ava1_cpace_public(x, g, yb) == 0 && ava1_cpace_key(h, x, m.y, m.y, yb, k) == 0) ok = 1;
    crypto_wipe(x, sizeof x);
    if (!ok) return 1;
    pthread_mutex_lock(&mu);
    memcpy(S.sessions[idx].pake_k, k, 32);
    S.sessions[idx].pake_state = 2;
    pthread_mutex_unlock(&mu);
    crypto_wipe(k, sizeof k);
    memset(&r, 0, sizeof r);
    memcpy(r.y, yb, 32);
    ava1_w_init(&w, b, sizeof b);
    rc = ava1_pair_pake_server_encode(&r, &w);
    if (rc == 0) rc = ava1_conn_send(c, AVA1_TYPE_PAIR_PAKE_SERVER, ch, b, w.len);
    return rc != 0;
}

/* SPEC.md 5.5, the second half: the client's key confirmation must verify (it knew the
 * code), and ours goes back so the client can tell this is the console it meant. A refusal
 * is counted and ends the session: one attempt each. */
/* Stores key as trusted, as a confirmed pairing does. 0, or -1 (unreadable store, no memory, the
 * write failed). */
static int trust_key(const uint8_t key[32], const char *name) {
    ava1_peers_t *next = malloc(sizeof *next);
    int rc = -1;
    if (!next) return -1;
    pthread_mutex_lock(&store_mu);
    pthread_mutex_lock(&mu);
    if (S.peers_ok) {
        *next = S.peers;
        ava1_peers_put(next, key, name, (uint64_t)time(NULL));
        rc = 0;
    }
    pthread_mutex_unlock(&mu);
    if (rc == 0 && (rc = ava1_peers_save(next, S.cfg.peers_path)) == 0) {
        pthread_mutex_lock(&mu);
        S.peers = *next;
        pthread_mutex_unlock(&mu);
    }
    pthread_mutex_unlock(&store_mu);
    free(next);
    return rc == 0 ? 0 : -1;
}

static int pair_confirm(ava1_conn_t *c, int idx, uint32_t ip, uint32_t ch, const uint8_t *body, size_t len) {
    ava1_pair_result_t r;
    ava1_pair_confirm_t m;
    uint8_t b[64], k[32], h[64], want[32];
    ava1_w_t w;
    int accepted = 0, attempt = 0, have_k = 0, was_paired = 0;
    ava1_peers_t *next = malloc(sizeof *next);
    memset(k, 0, sizeof k);
    memset(h, 0, sizeof h);
    memset(want, 0, sizeof want);
    pthread_mutex_lock(&store_mu);
    pthread_mutex_lock(&mu);
    {
        sess_t *s = &S.sessions[idx];
        if (s->paired) {
            accepted = 1;
            was_paired = 1;
        } else {
            if (s->pake_state == 2) {
                memcpy(k, s->pake_k, 32);
                memcpy(h, s->h, 64);
                have_k = 1;
            }
            crypto_wipe(s->pake_k, sizeof s->pake_k);
            s->pake_state = 3;
            if (next && S.peers_ok && now_ms() < S.pairing_until_ms) {
                int proof_ok = 0;
                /* The budget is spent here, under the lock and before the proof is looked at:
                 * two sessions at the last guess cannot both be evaluated. Spent: refused, and
                 * the proof is not even compared. */
                if (have_k && ava1_pl_reserve(&S.pl, ip, now_ms(), NULL)) {
                    int decoded = ava1_pair_confirm_decode(body, len, &m) == 0;
                    if (decoded) {
                        ava1_cpace_mac(k, 0, h, want);
                        proof_ok = ava1_ct_eq32(want, m.mac);
                    }
                    /* The PAKE ran and the proof is wrong: a real guess, already counted. A right
                     * proof, or a body that does not decode (nothing was guessed), gives the
                     * guess back. A confirm with no PAKE before it never reserves: free. */
                    if (!decoded || proof_ok) ava1_pl_release(&S.pl, ip);
                    else guess_failed_locked(s, ip);
                }
                if (proof_ok) {
                    *next = S.peers;
                    ava1_peers_put(next, s->peer_key, s->peer_name, (uint64_t)time(NULL));
                    attempt = 1;
                }
            }
        }
    }
    pthread_mutex_unlock(&mu);
    if (attempt) {
        /* The write and its fsync run outside mu: every other connection keeps going. */
        int rc = ava1_peers_save(next, S.cfg.peers_path);
        if (rc == 0) {
            pthread_mutex_lock(&mu);
            S.peers = *next;
            S.sessions[idx].paired = 1;
            /* One window, one pairing: whoever else is waiting must ask again. */
            S.pairing_until_ms = 0;
            pthread_mutex_unlock(&mu);
            accepted = 1;
        } else {
            slog("ava1: pairing not stored: cannot write %s", S.cfg.peers_path);
        }
    }
    pthread_mutex_unlock(&store_mu);
    free(next);
    memset(&r, 0, sizeof r);
    r.accepted = (uint8_t)accepted;
    if (accepted && !was_paired) ava1_cpace_mac(k, 1, h, r.mac);
    crypto_wipe(k, sizeof k);
    ava1_w_init(&w, b, sizeof b);
    if (ava1_pair_result_encode(&r, &w) != 0 || ava1_conn_send(c, AVA1_TYPE_PAIR_RESULT, ch, b, w.len) != 0)
        return 1;
    return accepted ? 0 : 1;
}

typedef struct {
    conn_t *k;
    int idx;
    uint8_t sid[16];
    uint8_t peer[32];
    uint32_t ch;
    uint16_t method;
    uint8_t *body;
    uint32_t body_len;
} rpc_job_t;

/* Detached RPC workers running, whatever became of their session (a session's own rpc_inflight is
 * dropped with the session while its worker still runs): what the exit waits for. */
static int g_rpc_running;
/* Set when the exit begins (once per process: a stop is final for in-process callers):
 * ava1_server_local_rpc_enter refuses from then on. */
static int g_local_closed;

static void *rpc_worker(void *arg) {
    rpc_job_t *j = arg;
    uint8_t *out = malloc(RPC_OUT_MAX);
    size_t out_len = 0;
    int status = AVA1_ERR_INTERNAL;
    memcpy(rpc_peer, j->peer, sizeof rpc_peer);
    if (out && S.cfg.rpc) status = S.cfg.rpc(j->method, j->body, j->body_len, out, RPC_OUT_MAX, &out_len);
    else if (out) status = AVA1_ERR_UNKNOWN_METHOD;
    /* A handler that claims more than the buffer holds must not make us read past it. */
    if (out_len > RPC_OUT_MAX) {
        static const char cause[] = "reply exceeds the 256 KiB RPC cap";
        out_len = 0;
        status = AVA1_ERR_INTERNAL;
        if (out) {
            memcpy(out, cause, sizeof cause - 1);
            out_len = sizeof cause - 1;
        }
    }
    if (status != AVA1_STATUS_OK && S.cfg.on_rpc_fail) {
        char cause[201];
        size_t n = !out ? 0 : out_len < sizeof cause - 1 ? out_len : sizeof cause - 1;
        if (n) memcpy(cause, out, n);
        cause[n] = 0;
        ava1_text_clean(cause);
        S.cfg.on_rpc_fail(j->method, status, cause);
    } else if (status != AVA1_STATUS_OK)
        fprintf(stderr, "[ava1] rpc method %u -> status %d, %zu byte cause: %.*s\n", (unsigned)j->method, status, out_len,
                (int)(out_len > 200 ? 200 : out_len), out ? (const char *)out : "");
    /* The slot is free before the reply leaves: a peer that has read it may call again at once, and that
     * call is not a ninth. Only for the worker whose turn it is to send: the others keep their slots, so a
     * peer that does not read its replies holds at most RPC_WORKERS + 1 workers. */
    pthread_mutex_lock(&j->k->reply_mu);
    pthread_mutex_lock(&mu);
    if (sess_is_locked(j->idx, j->sid)) S.sessions[j->idx].rpc_inflight--;
    pthread_mutex_unlock(&mu);
    (void)send_status(&j->k->io, j->ch, (uint16_t)status, out, out_len); /* an error carries its cause as UTF-8 text */
    pthread_mutex_unlock(&j->k->reply_mu);
    free(out);
    free(j->body);
    conn_put(j->k);
    free(j);
    __atomic_sub_fetch(&g_rpc_running, 1, __ATOMIC_SEQ_CST);
    return NULL;
}

/* Caller holds mu. */
static void open_pairing_locked(uint32_t seconds) {
    ava1_pl_reset(&S.pl);
    S.pairing_until_ms = now_ms() + (uint64_t)seconds * 1000u;
}

/* Answers on the reader only what is instant (refusals, pairing.open); everything
 * else runs on a worker so liveness never waits for a call. */
static int do_rpc(conn_t *k, int idx, const uint8_t sid[16], uint32_t ch, const uint8_t *body, size_t len) {
    ava1_rpc_request_t q;
    rpc_job_t *j;
    int paired, slot;
    if (ava1_rpc_request_decode(body, len, &q) != 0) {
        end_note(AVA1_END_PROTOCOL, 0, "a bad RpcRequest");
        (void)send_error(&k->io, AVA1_ERR_PROTOCOL, "bad RpcRequest");
        return 1;
    }
    pthread_mutex_lock(&mu);
    /* Superseded: a device just removed (ava1_server_forget) may have calls still in the socket.
     * A ticket admits a job, never a call; and a console this one dialled to send to may call nothing here. */
    paired = S.sessions[idx].paired && !S.sessions[idx].superseded && !S.sessions[idx].restricted &&
             !S.sessions[idx].outbound;
    slot = paired && S.sessions[idx].rpc_inflight < RPC_WORKERS;
    if (slot) S.sessions[idx].rpc_inflight++;
    pthread_mutex_unlock(&mu);
    if (!paired) return send_status(&k->io, ch, AVA1_ERR_NOT_PAIRED, NULL, 0) != 0;
    if (q.body_len > RPC_REQ_MAX) {
        static const char cause[] = "request exceeds the 56 KiB RPC cap";
        if (slot) {
            pthread_mutex_lock(&mu);
            S.sessions[idx].rpc_inflight--;
            pthread_mutex_unlock(&mu);
        }
        return send_status(&k->io, ch, AVA1_ERR_PROTOCOL, (const uint8_t *)cause, sizeof cause - 1) != 0;
    }
    if (q.method == AVA1_METHOD_PAIRING_OPEN) {
        ava1_pairing_open_t o;
        uint16_t st = AVA1_ERR_PROTOCOL;
        if (slot) {
            pthread_mutex_lock(&mu);
            S.sessions[idx].rpc_inflight--;
            pthread_mutex_unlock(&mu);
        }
        if (ava1_pairing_open_decode(q.body, q.body_len, &o) == 0) {
            pthread_mutex_lock(&mu); /* with the check: the device may have been removed since the one above */
            if (S.sessions[idx].superseded) {
                st = AVA1_ERR_NOT_PAIRED;
            } else {
                open_pairing_locked(o.seconds > MAX_PAIRING_WINDOW_S ? MAX_PAIRING_WINDOW_S : o.seconds);
                st = AVA1_STATUS_OK;
            }
            pthread_mutex_unlock(&mu);
        }
        return send_status(&k->io, ch, st, NULL, 0) != 0;
    }
    if (!slot) return send_status(&k->io, ch, AVA1_ERR_BUSY, NULL, 0) != 0;
    j = calloc(1, sizeof *j);
    if (j) j->body = malloc(q.body_len ? q.body_len : 1);
    if (!j || !j->body) {
        if (j) free(j);
        pthread_mutex_lock(&mu);
        S.sessions[idx].rpc_inflight--;
        pthread_mutex_unlock(&mu);
        return send_status(&k->io, ch, AVA1_ERR_INTERNAL, NULL, 0) != 0;
    }
    if (q.body_len) memcpy(j->body, q.body, q.body_len);
    j->body_len = q.body_len;
    j->k = k;
    j->idx = idx;
    memcpy(j->sid, sid, 16);
    pthread_mutex_lock(&mu);
    if (sess_is_locked(idx, sid)) memcpy(j->peer, S.sessions[idx].peer_key, 32);
    pthread_mutex_unlock(&mu);
    j->ch = ch;
    j->method = q.method;
    conn_get(k);
    __atomic_add_fetch(&g_rpc_running, 1, __ATOMIC_SEQ_CST);
    if (spawn_detached_stack(rpc_worker, j, rpc_stack(q.method)) != 0) {
        __atomic_sub_fetch(&g_rpc_running, 1, __ATOMIC_SEQ_CST);
        conn_put(k);
        free(j->body);
        free(j);
        pthread_mutex_lock(&mu);
        S.sessions[idx].rpc_inflight--;
        pthread_mutex_unlock(&mu);
        return send_status(&k->io, ch, AVA1_ERR_BUSY, NULL, 0) != 0;
    }
    return 0;
}

/* Caller holds mu. A frame a ticket's session may send: its job's, and an open only of an
 * upload into the ticket's root. */
static int ticket_frame_ok(const sess_t *s, uint8_t type, const uint8_t *body, size_t len) {
    if (len < 16 || memcmp(body, s->r_job, 16) != 0) return 0;
    if (type == AVA1_TYPE_JOB_OPEN) {
        ava1_job_open_t o;
        if (ava1_job_open_decode(body, len, &o) != 0 || o.kind != AVA1_JOB_UPLOAD || o.has_src) return 0;
        return o.root_len == strlen(s->r_root) && memcmp(o.root, s->r_root, o.root_len) == 0;
    }
    return 1;
}

/* 0 = keep going; nonzero = close the connection. */
static int handle_frame(conn_t *k, int idx, const uint8_t sid[16], uint16_t lane, uint8_t type,
                        uint8_t flags, uint32_t ch, const uint8_t *body, size_t len) {
    if (is_data_type(type)) {
        int paired, allowed = 1;
        uint8_t peer[32];
        if (lane != 0) return 0; /* lane data frames are handled in serve_loop */
        pthread_mutex_lock(&mu);
        paired = sess_is_locked(idx, sid) && S.sessions[idx].paired && !S.sessions[idx].superseded;
        if (paired && S.sessions[idx].restricted) {
            /* A ticket's session acts for the device that asked for the ticket, on its one job. */
            memcpy(peer, S.sessions[idx].r_owner, 32);
            allowed = ticket_frame_ok(&S.sessions[idx], type, body, len);
        } else if (paired && S.sessions[idx].outbound) {
            /* The console we send to answers our one job as its receiver, and does nothing else. */
            memcpy(peer, S.sessions[idx].peer_key, 32);
            allowed = len >= 16 && memcmp(body, S.sessions[idx].r_job, 16) == 0 && type != AVA1_TYPE_JOB_OPEN &&
                      type != AVA1_TYPE_RESUME && type != AVA1_TYPE_MANIFEST_PAGE &&
                      type != AVA1_TYPE_MANIFEST_END && type != AVA1_TYPE_FILE_ROOT;
        } else if (paired) {
            memcpy(peer, S.sessions[idx].peer_key, 32);
        }
        pthread_mutex_unlock(&mu);
        if (!paired) { /* SPEC.md §5: nothing but PairConfirm before the pairing is accepted */
            end_note(AVA1_END_AUTH, 0, "a data frame (type 0x%02x) before pairing", (unsigned)type);
            (void)send_error(&k->io, AVA1_ERR_NOT_PAIRED, "pair first");
            return 1;
        }
        if (!allowed) {
            end_note(AVA1_END_AUTH, 0, "a frame (type 0x%02x) the ticket does not cover", (unsigned)type);
            (void)send_error(&k->io, AVA1_ERR_NOT_PAIRED, "the ticket does not cover this");
            return 1;
        }
        if (!S.cfg.data || !S.cfg.data->on_control) return 0;
        if (S.cfg.data->on_control(sid, peer, type, flags, body, len) == 0) return 0;
        end_note(AVA1_END_DATA_REFUSED, 0, "a control frame (type 0x%02x) was refused", (unsigned)type);
        return 1;
    }
    switch (type) {
    case AVA1_TYPE_PING: {
        ava1_ping_t p;
        if (ava1_ping_decode(body, len, &p) != 0) {
            end_note(AVA1_END_PROTOCOL, 0, "a bad Ping");
            return 1;
        }
        if (send_liveness(&k->io, AVA1_TYPE_PONG, p.seq, p.t_us) != AVA1_E_IO) return 0;
        end_from_send(&k->io, "a Pong");
        return 1;
    }
    case AVA1_TYPE_PONG:
        return 0;
    case AVA1_TYPE_PAIR_PAKE_CLIENT:
        if (lane != 0) break;
        if (pair_pake(&k->io, idx, k->ip, ch, body, len) == 0) return 0;
        end_note(AVA1_END_AUTH, 0, "the pairing exchange (PairPakeClient) failed");
        return 1;
    case AVA1_TYPE_PAIR_CONFIRM:
        if (lane != 0) break;
        if (pair_confirm(&k->io, idx, k->ip, ch, body, len) == 0) return 0;
        end_note(AVA1_END_AUTH, 0, "the pairing was not confirmed (wrong code or refused)");
        return 1;
    case AVA1_TYPE_RPC_REQUEST:
        if (lane != 0) break;
        if (do_rpc(k, idx, sid, ch, body, len) == 0) return 0;
        end_from_send(&k->io, "an RPC answer");
        return 1;
    case AVA1_TYPE_BYE:
        end_note(AVA1_END_PEER_BYE, 0, "%s", "");
        return 1;
    case AVA1_TYPE_ERROR: {
        ava1_error_t e;
        if (ava1_error_decode(body, len, &e) == 0)
            end_note(AVA1_END_PEER_ERROR, e.code, "%.*s", (int)(e.message_len > 90 ? 90 : e.message_len),
                     (const char *)e.message);
        else end_note(AVA1_END_PEER_ERROR, 0, "an Error frame");
        return 1;
    }
    default:
        if (flags & AVA1_FLAG_IGNORABLE) return 0;
        break;
    }
    end_note(AVA1_END_PROTOCOL, 0, "an unexpected frame (type 0x%02x) on lane %u", (unsigned)type, (unsigned)lane);
    (void)send_error(&k->io, AVA1_ERR_PROTOCOL, "unexpected frame");
    return 1;
}

/* The default slowest a frame may arrive (after a dead_after grace) before the peer
 * counts as dead: slow links are fine, a peer dripping one frame forever is not (§6). */
#define MIN_FRAME_RATE 8192u

typedef struct {
    conn_t *k;
    int idx;
    const uint8_t *sid;
    uint16_t lane;
    uint32_t gen;
    uint64_t last_ping;
    uint32_t ping_seq;
} serve_t;

/* Runs while the reader waits for bytes, also between the pieces of one large frame:
 * sends a due Ping (never waiting for the write lock: whoever holds it is sending data,
 * which is proof of life) and ends the connection on stop or when superseded. */
static int serve_tick(void *arg) {
    serve_t *x = arg;
    uint64_t t = now_ms();
    if (S.stopping) {
        end_note(AVA1_END_STOPPING, 0, "the server is stopping");
        return 1;
    }
    if (x->lane != 0 && !lane_current(x->idx, x->sid, x->lane, x->gen)) {
        (void)end_from_session(x->idx, x->sid, x->lane, x->gen);
        return 1;
    }
    if (x->lane == 0) {
        /* An unconfirmed session is only useful while it can still be confirmed: it ends
         * with the pairing window, or after the confirm deadline. */
        int expired;
        pthread_mutex_lock(&mu);
        expired = !S.sessions[x->idx].paired &&
                  (t >= S.pairing_until_ms ||
                   t - S.sessions[x->idx].since_ms > cfg_or(S.cfg.pair_confirm_ms, PAIR_CONFIRM_MS));
        pthread_mutex_unlock(&mu);
        if (expired) {
            end_note(AVA1_END_PAIRING_EXPIRED, 0, "the pairing was not confirmed in time");
            (void)send_error(&x->k->io, AVA1_ERR_PAIRING_CLOSED, "pairing was not confirmed in time");
            return 1;
        }
    }
    if (t - x->last_ping >= S.cfg.ping_every_ms) {
        if (send_liveness(&x->k->io, AVA1_TYPE_PING, ++x->ping_seq, t * 1000u) == AVA1_E_IO) {
            end_from_send(&x->k->io, "a Ping");
            return 1;
        }
        x->last_ping = t;
    }
    return 0;
}

/* Liveness: dead after dead_after with no byte received (a frame in progress counts),
 * or when a frame arrives slower than MIN_FRAME_RATE. Writes wait at most dead_after
 * for the peer to make room, so no reply can wedge this reader: a peer that stops
 * reading has its connection broken (shut down), which ends the read below too. */
static void serve_loop(conn_t *k, int idx, const uint8_t sid[16], uint16_t lane, uint32_t gen, uint8_t *buf) {
    serve_t x;
    int restricted, outbound;
    uint8_t r_job[16];
    pthread_mutex_lock(&mu);
    restricted = S.sessions[idx].restricted;
    outbound = S.sessions[idx].outbound;
    memcpy(r_job, S.sessions[idx].r_job, 16);
    if (sess_is_locked(idx, sid))
        snprintf(t_end.peer_name, sizeof t_end.peer_name, "%s", S.sessions[idx].peer_name);
    pthread_mutex_unlock(&mu);
    end_where(sid, lane);
    memset(&x, 0, sizeof x);
    x.k = k;
    x.idx = idx;
    x.sid = sid;
    x.lane = lane;
    x.gen = gen;
    k->io.deadline_ms = 0;
    set_timeouts(k->io.fd, S.cfg.dead_after_ms);
    pthread_mutex_lock(&k->io.wmu);
    k->io.send_idle_ms = S.cfg.dead_after_ms;
    k->io.min_rate = S.cfg.min_frame_rate ? S.cfg.min_frame_rate : MIN_FRAME_RATE;
    pthread_mutex_unlock(&k->io.wmu);
    k->io.idle_ms = S.cfg.dead_after_ms;
    k->io.last_rx_ms = now_ms();
    k->io.tick = serve_tick;
    k->io.tick_arg = &x;
    k->io.tick_ms = S.cfg.ping_every_ms;
    while (serve_tick(&x) == 0) {
        ava1_header_t h;
        size_t blen;
        uint8_t *heap = NULL;
        int rc = ava1_conn_recv_header(&k->io, &h, &blen);
        if (rc != 0) {
            if (!end_from_session(idx, sid, lane, gen)) end_from_read(&k->io, rc, 0);
            break;
        }
        if (lane != 0 && is_data_type(h.type)) {
            /* A lane data frame's body never touches the 64 KiB control buffer: it is
             * admitted against credit, read into its own heap buffer and handed over. */
            const ava1_data_hooks_t *dh = S.cfg.data;
            if (outbound) { /* we send on our lanes; the receiver has nothing to send on them */
                end_note(AVA1_END_PROTOCOL, 0, "a data frame on a lane this console sends on");
                break;
            }
            if (!dh || !dh->admit || !dh->on_lane) {
                end_note(AVA1_END_PROTOCOL, 0, "a data frame, but this server has no data plane");
                break;
            }
            if (dh->admit(sid, lane, blen) != 0) {
                end_note(AVA1_END_CREDIT, 0, "a %zu-byte frame was not admitted", blen);
                break;
            }
            heap = ava1_frame_alloc(blen, NULL); /* pooled: released with ava1_frame_free(heap, ava1_frame_cap(blen)) */
            if (heap) {
                k->io.rx_count = &k->data_rx;
                rc = ava1_conn_recv_body(&k->io, heap, blen);
                k->io.rx_count = NULL;
                if (rc == 0) __atomic_add_fetch(&k->data_frames, 1, __ATOMIC_RELAXED);
            }
            if (!heap) {
                end_note(AVA1_END_NO_MEMORY, ENOMEM, "no memory for a %zu-byte frame", blen);
            } else if (rc != 0) {
                if (!end_from_session(idx, sid, lane, gen)) end_from_read(&k->io, rc, 1);
            } else if (restricted && (blen < 16 || memcmp(heap, r_job, 16) != 0)) { /* a ticket's one job only */
                end_note(AVA1_END_AUTH, 0, "a frame for another job than the ticket's");
                rc = -1;
            }
            if (!heap || rc != 0) {
                (void)ava1_frame_free(heap, ava1_frame_cap(blen));
                dh->on_lane(sid, lane, h.type, h.channel, NULL, blen);
                break;
            }
            if (dh->on_lane(sid, lane, h.type, h.channel, heap, blen) != 0) {
                end_note(AVA1_END_DATA_REFUSED, 0, "a lane frame (type 0x%02x) was refused", (unsigned)h.type);
                break;
            }
            continue;
        }
        if (blen > CTRL_MAX) {
            end_note(AVA1_END_PROTOCOL, 0, "a %zu-byte frame on lane %u (most %u)", blen, (unsigned)lane,
                     (unsigned)CTRL_MAX);
            break;
        }
        if ((rc = ava1_conn_recv_body(&k->io, buf, blen)) != 0) {
            if (!end_from_session(idx, sid, lane, gen)) end_from_read(&k->io, rc, 1);
            break;
        }
        if (handle_frame(k, idx, sid, lane, h.type, h.flags, h.channel, buf, blen) != 0) break;
    }
    k->io.tick = NULL;
}

static int send_noise(ava1_conn_t *c, uint8_t type, const uint8_t *msg, size_t n) {
    ava1_hs2_t m; /* Hs1/Hs2/Hs3 share one shape */
    uint8_t out[700];
    ava1_w_t w;
    memset(&m, 0, sizeof m);
    m.noise = msg;
    m.noise_len = (uint32_t)n;
    ava1_w_init(&w, out, sizeof out);
    if (ava1_hs2_encode(&m, &w) != 0) return -1;
    return ava1_conn_send(c, type, 0, out, w.len);
}

/* Hs1 already in buf. Noise XX as responder, then Welcome or a sealed refusal. */
static void run_control(conn_t *k, uint8_t *buf, size_t len) {
    ava1_hs1_t m1;
    ava1_hs3_t m3;
    ava1_hello_info_t hello;
    ava1_server_info_t si;
    ava1_client_info_t ci;
    ava1_welcome_t wel;
    ava1_noise_t ns;
    ava1_identity_t eph;
    uint8_t secret[32], sid[16], nonce_s[16], pl[512], msg[600], c2s[32], s2c[32];
    char peer_name[64];
    size_t pn, mn;
    uint8_t type, flags;
    uint32_t ch;
    ava1_w_t w;
    sess_terms_t terms;
    int known, open, busy = 0, notify = 0, replaced = 0, idx = -1, filled = 0, ci_ok, ticket = -1;
    uint32_t pair_code = 0;

    memset(&terms, 0, sizeof terms);
    memset(&ns, 0, sizeof ns);
    memset(&eph, 0, sizeof eph);
    memset(c2s, 0, sizeof c2s);
    memset(s2c, 0, sizeof s2c);
    if (ava1_hs1_decode(buf, len, &m1) != 0) {
        end_note(AVA1_END_PROTOCOL, 0, "a bad Hs1");
        (void)send_error(&k->io, AVA1_ERR_PROTOCOL, "bad Hs1");
        goto out;
    }
    if (ava1_platform_random(secret, 32) != 0 || ava1_platform_random(sid, 16) != 0 ||
        ava1_platform_random(nonce_s, 16) != 0) {
        end_note(AVA1_END_INTERNAL, 0, "no random source");
        (void)send_error(&k->io, AVA1_ERR_INTERNAL, "no random source");
        goto out;
    }
    ava1_identity_from_secret(&eph, secret);
    crypto_wipe(secret, sizeof secret);
    ava1_noise_init(&ns, 0, &S.cfg.identity, &eph, PROLOGUE, sizeof PROLOGUE);
    if (ava1_noise_read(&ns, m1.noise, m1.noise_len, pl, sizeof pl, &pn) != 0 ||
        ava1_hello_info_decode(pl, pn, &hello) != 0) {
        end_note(AVA1_END_AUTH, 0, "handshake message 1 did not verify");
        (void)send_error(&k->io, AVA1_ERR_PROTOCOL, "bad handshake");
        goto out;
    }
    if (hello.version_min > AVA1_PROTOCOL_VERSION || hello.version_max < AVA1_PROTOCOL_VERSION) {
        end_note(AVA1_END_PROTOCOL, 0, "no protocol version in common (%u..%u)", (unsigned)hello.version_min,
                 (unsigned)hello.version_max);
        (void)send_error(&k->io, AVA1_ERR_UNSUPPORTED_VERSION, "no protocol version in common");
        goto out;
    }
    memset(&si, 0, sizeof si);
    si.version = AVA1_PROTOCOL_VERSION;
    si.caps = S.cfg.caps;
    /* A server without data hooks cannot serve the data plane, whatever the caller asked
     * for: the caps are what a client is entitled to rely on. */
    if (!S.cfg.data) si.caps &= ~(AVA1_CAP_DATA_PLANE | AVA1_CAP_SHARED_JOBS | AVA1_CAP_READBACK | AVA1_CAP_JOB_RECOVERY);
    else si.caps |= AVA1_CAP_JOB_LEFT; /* the library's own doing, whatever the application offers */
    memcpy(si.session_id, sid, 16);
    /* Commit to the pairing nonce before the client has shown its own (SPEC.md 4.6). */
    ava1_pair_commit(nonce_s, si.pair_commit);
    si.has_name = 1;
    si.name = (const uint8_t *)S.cfg.name;
    si.name_len = (uint16_t)strlen(S.cfg.name);
    ava1_w_init(&w, pl, sizeof pl);
    if (ava1_server_info_encode(&si, &w) != 0 ||
        ava1_noise_write(&ns, pl, w.len, msg, sizeof msg, &mn) != 0 ||
        send_noise(&k->io, AVA1_TYPE_HS2, msg, mn) != 0) {
        end_from_send(&k->io, "Hs2");
        goto out;
    }
    {
        int rc = ava1_conn_recv(&k->io, &type, &flags, &ch, buf, CTRL_MAX, &len);
        if (rc != 0) {
            end_from_read(&k->io, rc, 0);
            goto out;
        }
    }
    if (type != AVA1_TYPE_HS3 || ava1_hs3_decode(buf, len, &m3) != 0) {
        end_note(AVA1_END_PROTOCOL, 0, "expected Hs3, got type 0x%02x", (unsigned)type);
        goto out;
    }
    if (ava1_noise_read(&ns, m3.noise, m3.noise_len, pl, sizeof pl, &pn) != 0) {
        end_note(AVA1_END_AUTH, 0, "handshake message 3 did not verify");
        goto out;
    }
    ci_ok = ava1_client_info_decode(pl, pn, &ci) == 0;
    if (ci_ok) {
        clean_name(ci.name, ci.has_name ? ci.name_len : 0, peer_name);
        snprintf(t_end.peer_name, sizeof t_end.peer_name, "%s", peer_name);
    }
    end_where(sid, 0);
    if (ava1_noise_split(&ns, c2s, s2c) != 0) {
        end_note(AVA1_END_INTERNAL, 0, "the handshake keys could not be split");
        goto out;
    }
    ava1_control_key(c2s, k->io.recv_key);
    ava1_control_key(s2c, k->io.send_key);
    k->io.keyed = 1;
    if (!ci_ok) {
        /* No pairing nonce (SPEC.md 4.6): refused, sealed like every frame from here on. */
        end_note(AVA1_END_PROTOCOL, 0, "a bad ClientInfo");
        (void)send_error(&k->io, AVA1_ERR_PROTOCOL, "bad ClientInfo");
        goto out;
    }
    /* The session slot is taken once message 3 has proved the client's key, not at Hs1: a peer
     * that opens handshakes and never finishes them must not hold the slots paired devices
     * need (the connection limits bound it instead). */
    /* Another console with a ticket for one job (SPEC.md §18). Only a ticket this console holds for
     * this key counts: a token that is none is a device like any other, under the rules below (a
     * blocked device must not get past `refused` by sending one). The ticket decides even for a
     * key that is also paired: a console that dials with a ticket gets the ticket's session (its
     * one job, as the ticket's owner), never a full paired one. */
    if (ci.has_token) {
        pthread_mutex_lock(&mu);
        ticket = ticket_take_locked(ns.rs, ci.token);
        if (ticket >= 0) {
            terms.restricted = 1;
            memcpy(terms.r_job, tickets[ticket].job, 16);
            memcpy(terms.r_owner, tickets[ticket].owner, 32);
            snprintf(terms.r_root, sizeof terms.r_root, "%s", tickets[ticket].root);
        }
        pthread_mutex_unlock(&mu);
        /* A ticket is only as good as the device that asked for it. */
        if (ticket >= 0 && S.cfg.refused && S.cfg.refused(terms.r_owner)) {
            end_note(AVA1_END_REFUSED, 0, "the device that allowed this console is blocked");
            (void)send_error(&k->io, AVA1_ERR_PAIRING_CLOSED, "this device is blocked on this console");
            goto out;
        }
    }
    /* The owner's rules for devices (admit_new / refused) decide before the pairing rules. A
     * console with a ticket is not a device joining: its ticket decided above. */
    if (ticket < 0 && (S.cfg.admit_new || S.cfg.refused)) {
        int trusted, verdict = 0;
        pthread_mutex_lock(&mu);
        trusted = ava1_peers_contains(&S.peers, ns.rs);
        pthread_mutex_unlock(&mu);
        if (S.cfg.refused && S.cfg.refused(ns.rs)) verdict = -1;
        else if (!trusted && S.cfg.admit_new) verdict = S.cfg.admit_new(ns.rs, peer_name, k->ip);
        if (verdict < 0) {
            end_note(AVA1_END_REFUSED, 0, "this device is blocked on this console");
            (void)send_error(&k->io, AVA1_ERR_PAIRING_CLOSED, "this device is blocked on this console");
            goto out;
        }
        /* A store that cannot be written leaves the device to the pairing rules. */
        if (verdict > 0 && trust_key(ns.rs, peer_name) != 0)
            slog("ava1: %s not trusted: cannot write %s", peer_name, S.cfg.peers_path);
    }
    pthread_mutex_lock(&mu);
    known = ava1_peers_contains(&S.peers, ns.rs);
    open = now_ms() < S.pairing_until_ms;
    if (ticket >= 0) {
        known = 1;
        open = 0;
    }
    /* Message 3 has just proved the client holds ns.rs: any session that key still has
     * is replaced, before the limits below. */
    if (known || open) replaced = supersede_locked(-1, ns.rs, &terms);
    pthread_mutex_unlock(&mu);
    if (!known && !open) {
        end_note(AVA1_END_REFUSED, 0, "this device is not paired and pairing is closed");
        (void)send_error(&k->io, AVA1_ERR_PAIRING_CLOSED, "this device is not paired and pairing is closed");
        goto out;
    }
    {
        /* The slot of the session just replaced is free as soon as its thread has seen its socket shut. */
        int tries;
        for (tries = 0; (idx = sess_reserve()) < 0 && replaced && tries < 50; tries++) ava1_platform_sleep_ms(10);
    }
    if (idx < 0) {
        end_note(AVA1_END_LIMIT, 0, "too many sessions (%d)", MAX_SESSIONS);
        (void)send_error(&k->io, AVA1_ERR_BUSY, "too many sessions");
        goto out;
    }
    pthread_mutex_lock(&mu);
    if (!known) {
        if (unpaired_locked() >= cfg_or(S.cfg.max_unpaired, MAX_UNPAIRED)) busy = 1;
        else if (!ava1_pl_welcome_allowed(&S.pl, k->ip, now_ms())) busy = 1; /* this address's share */
        else S.sessions[idx].unpaired_hold = 1;
    }
    pthread_mutex_unlock(&mu);
    if (busy) {
        end_note(AVA1_END_LIMIT, 0, "too many devices are pairing");
        (void)send_error(&k->io, AVA1_ERR_BUSY, "too many devices are pairing");
        goto out;
    }
    /* A random code for this session, shown on this console's screen only: never derived from
     * the transcript and never sent (SPEC.md 5.5). */
    if (!known && ava1_random_code(&pair_code) != 0) {
        end_note(AVA1_END_INTERNAL, 0, "no random source");
        (void)send_error(&k->io, AVA1_ERR_INTERNAL, "no random source");
        goto out;
    }
    memset(&wel, 0, sizeof wel);
    wel.knows_you = known ? 1 : 0;
    memcpy(wel.nonce_s, nonce_s, 16); /* the reveal; the client checks it against si.pair_commit */
    if (known && ticket < 0 && S.cfg.has_launch && memcmp(ns.rs, S.cfg.launch_key, 32) == 0) {
        wel.has_launch_proof = 1;
        ava1_launch_proof(S.cfg.launch_token, ns.h, wel.launch_proof);
    }
    ava1_w_init(&w, pl, sizeof pl);
    if (ava1_welcome_encode(&wel, &w) != 0) {
        end_note(AVA1_END_INTERNAL, 0, "the Welcome could not be encoded");
        goto out;
    }
    /* Registered BEFORE the Welcome goes out: a client opens its lanes the moment it is
     * welcomed, and a Join that beat the registration was refused as an unknown session. If
     * the send then fails, the control connection is dead and the session ends with it. */
    if (sess_fill(idx, k, sid, c2s, s2c, known, ns.rs, peer_name, &terms) != 0) {
        end_note(AVA1_END_REFUSED, 0, "the device was removed while it connected");
        (void)send_error(&k->io, AVA1_ERR_PAIRING_CLOSED, "this device is not paired and pairing is closed");
        goto out;
    }
    filled = 1;
    pthread_mutex_lock(&mu);
    S.sessions[idx].pair_code = pair_code;
    memcpy(S.sessions[idx].h, ns.h, 64);
    pthread_mutex_unlock(&mu);
    if (ava1_conn_send(&k->io, AVA1_TYPE_WELCOME, 0, pl, w.len) != 0) {
        /* The slot is filled, so `out` will not release it: end the session here, or it is
         * held (and counted against the session and unpaired limits) until a restart. A
         * lane may have joined in the meantime (the session id was in message 2). */
        end_from_send(&k->io, "the Welcome");
        if (S.cfg.data && S.cfg.data->on_session_end) S.cfg.data->on_session_end(sid);
        sess_remove(idx, sid);
        goto out;
    }
    if (!known) {
        /* Only a device that was welcomed is shown, and a stranger reconnecting in a loop
         * must not flood the screen. */
        uint64_t t = now_ms();
        unsigned i, slot = 0;
        int dup = 0;
        uint64_t wait_ms = 0, seq = 0;
        pthread_mutex_lock(&mu);
        for (i = 0; i < 8; i++) {
            if (S.shown[i].used && S.shown[i].ip == k->ip && memcmp(S.shown[i].key, ns.rs, 32) == 0 &&
                t - S.shown[i].at_ms < cfg_or(S.cfg.notify_every_ms, NOTIFY_EVERY_MS)) {
                dup = 1;
                S.sessions[idx].pair_code = S.shown[i].code; /* the code on the screen is this session's too */
            }
            if (!S.shown[i].used) slot = i;
            else if (S.shown[slot].used && S.shown[i].at_ms < S.shown[slot].at_ms) slot = i;
        }
        if (!dup) {
            S.shown[slot].used = 1;
            S.shown[slot].ip = k->ip;
            memcpy(S.shown[slot].key, ns.rs, 32);
            S.shown[slot].code = pair_code;
            S.shown[slot].at_ms = t;
            /* every session shows its own code; only an identical repeat is hidden ... */
            if (notice_take_locked(t) == 0) notify = 1;
            else wait_ms = notice_wait_locked(), seq = ++S.notice_seq; /* ... and a flood waits */
        }
        pthread_mutex_unlock(&mu);
        if (!dup && !notify) {
            /* The global notice rate is spent: this (newest) session's code waits for credit.
             * A newer session overtaking it drops this one: only the latest is ever shown. */
            ava1_platform_sleep_ms((unsigned)wait_ms);
            pthread_mutex_lock(&mu);
            if (seq == S.notice_seq) {
                (void)notice_take_locked(now_ms());
                S.notice_credit_ms = 0;
                notify = 1;
            } else if (S.shown[slot].used && S.shown[slot].code == pair_code && memcmp(S.shown[slot].key, ns.rs, 32) == 0) {
                S.shown[slot].used = 0; /* never shown: its next try is */
            }
            pthread_mutex_unlock(&mu);
        }
    }
    if (notify && S.cfg.on_pair_request) S.cfg.on_pair_request(peer_name, pair_code);
    (void)conn_publish(idx, sid, 0, 0, k);
    serve_loop(k, idx, sid, 0, 0, buf);
    /* Withdraw first: from here on a send to this session fails (E_CLOSED), so a job
     * racing the teardown cannot be left attached to a session that is gone. Then park
     * whatever is attached. */
    conn_withdraw(idx, sid, 0, k);
    if (S.cfg.data && S.cfg.data->on_session_end) S.cfg.data->on_session_end(sid);
    sess_remove(idx, sid);
out:
    if (!filled && idx >= 0) sess_release(idx);
    ava1_noise_wipe(&ns);
    crypto_wipe(&eph, sizeof eph);
    crypto_wipe(secret, sizeof secret);
    crypto_wipe(pl, sizeof pl);
    crypto_wipe(msg, sizeof msg);
    crypto_wipe(c2s, sizeof c2s);
    crypto_wipe(s2c, sizeof s2c);
}

static void run_lane(conn_t *k, uint8_t *buf, size_t len) {
    ava1_join_t j;
    ava1_join_ack_t ack;
    uint8_t expect[16] = { 0 }, c2s[32], s2c[32], out[64];
    ava1_w_t w;
    int idx, verified = 0, fresh = 0, paired = 0;
    uint32_t gen = 0;
    uint8_t type, flags;
    uint32_t ch;
    memset(c2s, 0, sizeof c2s);
    memset(s2c, 0, sizeof s2c);
    if (ava1_join_decode(buf, len, &j) != 0 || j.lane_id == 0 || j.lane_id > AVA1_MAX_LANES) {
        end_note(AVA1_END_PROTOCOL, 0, "a bad Join");
        (void)send_error(&k->io, AVA1_ERR_BAD_JOIN, "bad Join");
        return;
    }
    end_where(j.session_id, j.lane_id);
    pthread_mutex_lock(&mu);
    idx = sess_find_locked(j.session_id);
    if (idx >= 0 && S.sessions[idx].outbound) idx = -1; /* the peer knows its keys: it must not add lanes to ours */
    if (idx >= 0) {
        sess_t *s = &S.sessions[idx];
        ava1_join_tag(s->c2s, j.session_id, j.lane_id, j.client_nonce, expect);
        verified = crypto_verify16(expect, j.tag) == 0;
        fresh = verified && !nonce_seen(s, j.client_nonce);
        if (fresh) {
            nonce_add(s, j.client_nonce);
            paired = s->paired;
        }
        if (fresh && paired) {
            memcpy(c2s, s->c2s, 32);
            memcpy(s2c, s->s2c, 32);
            member_add_locked(idx, k);
        }
    }
    pthread_mutex_unlock(&mu);
    if (!(fresh && paired)) {
        if (fresh) end_note(AVA1_END_AUTH, 0, "a Join to a session that is not paired");
        else if (idx < 0) end_note(AVA1_END_AUTH, 0, "a Join to an unknown or ended session");
        else if (!verified) end_note(AVA1_END_AUTH, 0, "a Join with a bad tag");
        else end_note(AVA1_END_AUTH, 0, "a replayed Join");
        if (fresh) (void)send_error(&k->io, AVA1_ERR_NOT_PAIRED, "pair first");
        else (void)send_error(&k->io, AVA1_ERR_BAD_JOIN, "join refused");
        goto wipe;
    }
    memset(&ack, 0, sizeof ack);
    ack.lane_id = j.lane_id;
    /* A fresh server nonce per join: a replayed Join (even one older than the nonce
     * window) still gets keys never used before (SPEC.md §4.3). */
    if (ava1_platform_random(ack.server_nonce, sizeof ack.server_nonce) != 0) {
        end_note(AVA1_END_INTERNAL, 0, "no random source");
        (void)send_error(&k->io, AVA1_ERR_INTERNAL, "no random source");
        goto wipe;
    }
    ava1_join_ack_tag(s2c, j.session_id, j.lane_id, j.client_nonce, ack.server_nonce, ack.tag);
    ava1_w_init(&w, out, sizeof out);
    if (ava1_join_ack_encode(&ack, &w) != 0 || ava1_conn_send(&k->io, AVA1_TYPE_JOIN_ACK, 0, out, w.len) != 0) {
        end_from_send(&k->io, "the JoinAck");
        goto wipe;
    }
    ava1_lane_key(c2s, j.lane_id, j.client_nonce, ack.server_nonce, k->io.recv_key);
    ava1_lane_key(s2c, j.lane_id, j.client_nonce, ack.server_nonce, k->io.send_key);
    k->io.keyed = 1;
    /* A Join can be captured and sent again by someone without the session keys. So this
     * connection takes the lane over (ending an older connection of the same id) only
     * once its first sealed frame has opened under the new lane key, within the
     * handshake deadline still in force. Until then the older connection stays. */
    {
        int rc = ava1_conn_recv(&k->io, &type, &flags, &ch, buf, CTRL_MAX, &len);
        if (rc != 0) {
            end_from_read(&k->io, rc, 0);
            goto wipe;
        }
    }
    pthread_mutex_lock(&mu);
    if (sess_is_locked(idx, j.session_id) && !S.sessions[idx].superseded) {
        gen = ++S.sessions[idx].lane_gen[j.lane_id];
        paired = 1;
    } else {
        paired = 0;
    }
    pthread_mutex_unlock(&mu);
    if (!paired) end_note(AVA1_END_SESSION_ENDED, 0, "the session ended before the lane was ready");
    if (paired && handle_frame(k, idx, j.session_id, j.lane_id, type, flags, ch, buf, len) == 0) {
        lane_publish(idx, j.session_id, j.lane_id, gen, k);
        serve_loop(k, idx, j.session_id, j.lane_id, gen, buf);
        lane_withdraw(idx, j.session_id, j.lane_id, k);
    }
wipe:
    crypto_wipe(expect, sizeof expect);
    crypto_wipe(c2s, sizeof c2s);
    crypto_wipe(s2c, sizeof s2c);
}

/* While a connection waits in its handshake: a stop ends it, as serve_tick does later. */
static int handshake_tick(void *arg) {
    (void)arg;
    if (!S.stopping) return 0;
    end_note(AVA1_END_STOPPING, 0, "the server is stopping");
    return 1;
}

static void *conn_main(void *arg) {
    conn_t *k = arg;
    uint8_t *buf = malloc(CTRL_MAX);
    memset(&t_end, 0, sizeof t_end);
    t_end.start_ms = now_ms();
    set_timeouts(k->io.fd, S.cfg.handshake_ms);
    k->io.deadline_ms = now_ms() + S.cfg.handshake_ms;
    k->io.tick = handshake_tick;
    k->io.tick_ms = 200;
    if (buf) {
        uint8_t type, flags;
        uint32_t ch;
        size_t len;
        int rc = ava1_conn_recv(&k->io, &type, &flags, &ch, buf, CTRL_MAX, &len);
        /* A connection that never sent a byte (a reachability probe) gets no record. */
        t_end.active = k->io.last_rx_ms != 0;
        if (rc == 0) {
            if (type == AVA1_TYPE_HS1) run_control(k, buf, len);
            else if (type == AVA1_TYPE_JOIN) run_lane(k, buf, len);
            else {
                end_note(AVA1_END_PROTOCOL, 0, "expected Hs1 or Join, got type 0x%02x", (unsigned)type);
                (void)send_error(&k->io, AVA1_ERR_PROTOCOL, "expected Hs1 or Join");
            }
        } else {
            end_from_read(&k->io, rc, 0);
        }
        free(buf);
    }
    end_emit(&k->io, k->ip);
    member_drop(k);
    /* What was posted last (an Error saying why a lane closes) goes out first, briefly. */
    ava1_conn_drain(&k->io, 250);
    /* Wake any worker blocked writing to a peer that is gone, then drop our reference. */
    shutdown(k->io.fd, SHUT_RDWR);
    conn_put(k);
    return NULL;
}

static void refuse_busy(int fd, const char *why) {
    ava1_conn_t c;
    ava1_conn_init(&c, fd);
    set_timeouts(fd, 1000);
    (void)send_error(&c, AVA1_ERR_BUSY, why);
    ava1_conn_destroy(&c);
    close(fd);
}

/* Opens the listening socket on `port`; the fd, or -errno. */
static int open_listener(uint16_t port, int loopback, uint16_t *bound) {
    struct sockaddr_in a;
    socklen_t alen = sizeof a;
    int one = 1, fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -errno;
    (void)setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
    /* The buffers are asked for here as well as after accept(): a connection takes its window
     * scale from the listening socket at the handshake, so a size set only once the connection
     * exists cannot open the window past what was negotiated. Whatever the kernel grants is
     * inherited by every accepted connection. */
    (void)ava1_conn_tune_buffers(fd, NULL, NULL);
    memset(&a, 0, sizeof a);
    a.sin_family = AF_INET;
    a.sin_port = htons(port);
    a.sin_addr.s_addr = htonl(loopback ? INADDR_LOOPBACK : INADDR_ANY);
    if (bind(fd, (struct sockaddr *)&a, sizeof a) != 0 || listen(fd, 64) != 0 ||
        getsockname(fd, (struct sockaddr *)&a, &alen) != 0) {
        int e = errno;
        close(fd);
        return -e;
    }
    if (bound) *bound = ntohs(a.sin_port);
    return fd;
}

/* The wall clock on purpose: it is compared with the monotonic clock only to notice a frozen
 * process (ava1_server_resumed), never used for timing. */
static uint64_t real_ms(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_REALTIME, &ts) != 0) return 0; /* lint: wall clock ok */
    return (uint64_t)ts.tv_sec * 1000u + (uint64_t)ts.tv_nsec / 1000000u;
}

int ava1_server_resumed(uint64_t mono_prev, uint64_t mono_now, uint64_t real_prev, uint64_t real_now) {
    uint64_t mono = mono_now >= mono_prev ? mono_now - mono_prev : 0;
    uint64_t real = real_now >= real_prev ? real_now - real_prev : 0;
    /* The loop wakes every 200 ms: a long gap on either clock means the process was frozen (a
     * console's rest mode): on the monotonic clock when it counts the sleep, on the wall clock
     * (running ahead of the monotonic one) when it does not. A clock set forward by hand looks the
     * same and costs one harmless rebind. */
    if (mono > AVA1_RESUME_GAP_MS) return 1;
    if (real > mono + AVA1_RESUME_GAP_MS) return 1;
    return 0;
}

/* Replaces the listening socket with a new one on the same port. A console's rest mode leaves
 * the old one open in the process but dead on the network: every connection refused while the
 * server looks fine (the helper that "dies" in rest mode). The new fd, or -1 (retried). */
static int rebind_listener(int old_fd, const char *why) {
    int fd;
    if (old_fd >= 0) close(old_fd);
    fd = open_listener(S.port, S.cfg.bind_loopback, NULL);
    if (fd >= 0) slog("ava1: listener on port %u rebound (%s)", (unsigned)S.port, why);
    else slog("ava1: rebinding port %u (%s) failed: errno %d; retrying", (unsigned)S.port, why, -fd);
    return fd >= 0 ? fd : -1;
}

static void *accept_main(void *arg) {
    uint64_t mono_prev = now_ms(), real_prev = real_ms(), err_since = 0;
    (void)arg;
    while (!S.stopping) {
        struct pollfd p;
        struct sockaddr_in from;
        socklen_t from_len = sizeof from;
        uint32_t ip;
        int fd, one = 1, admit, per_ip = 0, pr, i, slot = -1;
        conn_t *k;
        uint64_t mono = now_ms(), real = real_ms();
        /* Checked over a window of AVA1_WATCH_MS, not per 200 ms slice: a wall clock that catches
         * up after a resume in steps (measured on a FW 13.60 Pro: the console's own web UI saw the
         * gap, a per-slice check did not) still adds up to a gap over the window. */
        if (mono - mono_prev >= AVA1_WATCH_MS || mono < mono_prev) {
            if (ava1_server_resumed(mono_prev, mono, real_prev, real)) {
                slog("ava1: resumed (clock gap); rebinding port %u", (unsigned)S.port);
                S.listen_fd = rebind_listener(S.listen_fd, "resume");
                err_since = 0;
            }
            mono_prev = mono;
            real_prev = real;
        }
        if (S.listen_fd < 0) {
            /* A rebind that failed: try again each second (the port can be held for a moment). */
            ava1_platform_sleep_ms(1000);
            S.listen_fd = rebind_listener(-1, "retry");
            mono_prev = now_ms();
            real_prev = real_ms();
            continue;
        }
        p.fd = S.listen_fd;
        p.events = POLLIN;
        p.revents = 0;
        pr = poll(&p, 1, 200);
        if (pr == 0) {
            err_since = 0; /* a quiet, healthy listener */
            continue;
        }
        if (pr < 0 || (p.revents & (POLLERR | POLLHUP | POLLNVAL))) {
            if (pr < 0 && errno == EINTR) continue;
            /* A broken listener (the network went away under it): rebind once it has failed for a
             * while, instead of failing every slice forever. */
            if (!err_since) err_since = now_ms();
            else if (now_ms() - err_since >= AVA1_BROKEN_MS) {
                S.listen_fd = rebind_listener(S.listen_fd, "poll failing");
                err_since = 0;
                continue;
            }
            ava1_platform_sleep_ms(50);
            continue;
        }
        memset(&from, 0, sizeof from);
        fd = accept(S.listen_fd, (struct sockaddr *)&from, &from_len);
        if (fd < 0) {
            /* Never leave this loop on an errno: Sony returns undocumented ones (163) and once
             * that killed the helper's accept loop. Out of descriptors or buffers the listener is
             * fine; any other error that goes on is a broken listener: rebind it. */
            int e = errno;
            if (e == EMFILE || e == ENFILE || e == ENOBUFS || e == ENOMEM) {
                char why[64];
                snprintf(why, sizeof why, "accept failed: %s", strerror(e));
                end_refused(0, e, why);
            }
            if (e != EMFILE && e != ENFILE && e != ENOBUFS && e != ENOMEM && e != EAGAIN && e != EWOULDBLOCK &&
                e != EINTR && e != ECONNABORTED) {
                if (!err_since) err_since = now_ms();
                else if (now_ms() - err_since >= AVA1_BROKEN_MS) {
                    S.listen_fd = rebind_listener(S.listen_fd, "accept failing");
                    err_since = 0;
                    continue;
                }
            }
            ava1_platform_sleep_ms(50);
            continue;
        }
        err_since = 0;
        (void)setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
#ifdef SO_NOSIGPIPE
        (void)setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof one);
#endif
        {
            /* Before the first read: 4 MiB each way, whatever the kernel grants. */
            static int logged;
            int rcv = 0, snd = 0;
            (void)ava1_conn_tune_buffers(fd, &rcv, &snd);
            if (!__atomic_exchange_n(&logged, 1, __ATOMIC_RELAXED))
                slog("ava1: lane socket buffers asked %d, kernel gave rcv %d snd %d", AVA1_LANE_SOCKBUF, rcv, snd);
        }
        ip = from.sin_addr.s_addr;
        k = calloc(1, sizeof *k);
        pthread_mutex_lock(&mu);
        admit = k != NULL && S.conns < MAX_CONNS;
        if (admit) {
            /* This address's entry, or a free one (there is always one: at most
             * MAX_CONNS connections are counted). */
            for (i = 0; i < MAX_CONNS; i++) {
                if (S.ips[i].n > 0 && S.ips[i].ip == ip) {
                    slot = i;
                    break;
                }
                if (S.ips[i].n == 0 && slot < 0) slot = i;
            }
            if (slot < 0 || (S.ips[slot].n > 0 &&
                             (uint32_t)S.ips[slot].n >= cfg_or(S.cfg.max_conns_per_ip, MAX_CONNS_PER_IP))) {
                admit = 0;
                per_ip = 1;
            } else {
                S.ips[slot].ip = ip;
                S.ips[slot].n++;
                S.conns++;
            }
        }
        pthread_mutex_unlock(&mu);
        if (!admit) {
            end_refused(ip, 0,
                        per_ip ? "too many connections from this address"
                               : (k ? "too many connections" : "no memory for a connection"));
            free(k);
            refuse_busy(fd, per_ip ? "too many connections from this address" : "too many connections");
            continue;
        }
        ava1_conn_init(&k->io, fd);
        pthread_mutex_init(&k->reply_mu, NULL);
        k->refs = 1;
        k->ip = ip;
        k->ip_held = 1;
        k->member = -1;
        if (spawn_detached(conn_main, k) != 0) conn_put(k);
    }
    return NULL;
}

int ava1_server_start(const ava1_server_cfg_t *cfg) {
    int i, busy = 1;
    for (i = 0; i < 500 && busy; i++) {
        pthread_mutex_lock(&mu);
        busy = S.conns > 0 || S.accept_started;
        pthread_mutex_unlock(&mu);
        if (busy) ava1_platform_sleep_ms(10);
    }
    if (busy) return -EBUSY;
    pthread_mutex_lock(&mu);
    memset(S.sessions, 0, sizeof S.sessions);
    S.cfg = *cfg;
    S.stopping = 0;
    memset(S.ips, 0, sizeof S.ips);
    memset(S.shown, 0, sizeof S.shown);
    S.notice_last_ms = now_ms();
    S.notice_seq = 0;
    S.notice_credit_ms = notice_cap_ms();
    ava1_pl_init(&S.pl, cfg->max_pair_fails_per_ip, cfg->max_pair_fails_total, cfg->max_welcomes_per_ip, 0);
    S.peers_ok = ava1_peers_load(&S.peers, cfg->peers_path) == 0;
    if (!S.peers_ok) {
        /* Unknown is not empty: run for nobody rather than open pairing to anyone or
         * overwrite a file that may list every paired device. */
        memset(&S.peers, 0, sizeof S.peers);
        slog("ava1: cannot read %s; pairing stays closed and the file is left alone", cfg->peers_path);
    }
    /* Opens by itself only while nothing is paired. */
    S.pairing_until_ms = (cfg->pairing_window_s && S.peers_ok && S.peers.n == 0)
                             ? now_ms() + (uint64_t)cfg->pairing_window_s * 1000u
                             : 0;
    pthread_mutex_unlock(&mu);
    {
        int fd = open_listener(cfg->port, cfg->bind_loopback, &S.port);
        if (fd < 0) return fd;
        S.listen_fd = fd;
    }
    if (ava1_thread_create(&S.accept_thread, NULL, accept_main, NULL) != 0) {
        close(S.listen_fd);
        S.listen_fd = -1;
        return -EAGAIN;
    }
    pthread_mutex_lock(&mu);
    S.accept_started = 1;
    pthread_mutex_unlock(&mu);
    return 0;
}

uint16_t ava1_server_port(void) { return S.port; }

void ava1_server_open_pairing(uint32_t seconds) {
    pthread_mutex_lock(&mu);
    open_pairing_locked(seconds);
    pthread_mutex_unlock(&mu);
}

/* Wrong guesses at the code since the window was last opened (tests, logs). */
uint32_t ava1_server_pair_guesses(void) {
    uint32_t n;
    pthread_mutex_lock(&mu);
    n = S.pl.total;
    pthread_mutex_unlock(&mu);
    return n;
}

int ava1_server_online(ava1_online_t *out, int max) {
    int i, j, n = 0;
    pthread_mutex_lock(&mu);
    for (i = 0; i < MAX_SESSIONS && n < max; i++) {
        sess_t *s = &S.sessions[i];
        int dup = 0;
        if (!s->used || s->reserved || s->superseded || !s->paired || s->restricted || s->outbound) continue;
        for (j = 0; j < n; j++)
            if (memcmp(out[j].key, s->peer_key, 32) == 0) dup = 1;
        if (dup) continue;
        memcpy(out[n].key, s->peer_key, 32);
        out[n].ip = s->conn[0] ? s->conn[0]->ip : 0;
        snprintf(out[n].name, sizeof out[n].name, "%s", s->peer_name);
        n++;
    }
    pthread_mutex_unlock(&mu);
    return n;
}

int ava1_server_forget(const uint8_t key[32]) {
    ava1_peers_t *next = malloc(sizeof *next);
    int i, m, rc = 0, had;
    if (!next) return -1;
    pthread_mutex_lock(&store_mu);
    pthread_mutex_lock(&mu);
    had = S.peers_ok && ava1_peers_contains(&S.peers, key);
    if (had) {
        *next = S.peers;
        ava1_peers_remove(next, key);
    }
    pthread_mutex_unlock(&mu);
    if (had && (rc = ava1_peers_save(next, S.cfg.peers_path)) == 0) {
        pthread_mutex_lock(&mu);
        S.peers = *next;
        pthread_mutex_unlock(&mu);
    }
    pthread_mutex_unlock(&store_mu);
    free(next);
    if (rc != 0) return -1;
    pthread_mutex_lock(&mu);
    /* What the device allowed goes with it: its tickets for other consoles, and the sessions they opened. */
    for (i = 0; i < TICKETS; i++)
        if (tickets[i].used && (memcmp(tickets[i].owner, key, 32) == 0 || memcmp(tickets[i].key, key, 32) == 0))
            crypto_wipe(&tickets[i], sizeof tickets[i]);
    for (i = 0; i < MAX_SESSIONS; i++) {
        sess_t *s = &S.sessions[i];
        if (!s->used || s->outbound) continue;
        if (memcmp(s->peer_key, key, 32) != 0 && !(s->restricted && memcmp(s->r_owner, key, 32) == 0)) continue;
        s->superseded = 1;
        if (!s->end_why) s->end_why = AVA1_END_FORGOTTEN;
        for (m = 0; m < MEMBERS; m++)
            if (s->members[m]) shutdown(s->members[m]->io.fd, SHUT_RDWR);
    }
    pthread_mutex_unlock(&mu);
    return 0;
}

int ava1_server_pairing_open(void) {
    int open;
    pthread_mutex_lock(&mu);
    open = now_ms() < S.pairing_until_ms;
    pthread_mutex_unlock(&mu);
    return open;
}

int ava1_server_rpc_inflight(void) { return __atomic_load_n(&g_rpc_running, __ATOMIC_SEQ_CST); }

int ava1_server_local_rpc_enter(void) { return ava1_gate_enter(&g_rpc_running, &g_local_closed); }
void ava1_server_local_rpc_leave(void) { ava1_gate_leave(&g_rpc_running); }

int ava1_server_conns(void) {
    int n;
    pthread_mutex_lock(&mu);
    n = S.conns;
    pthread_mutex_unlock(&mu);
    return n;
}

void ava1_server_stop(void) {
    int started;
    /* First, whether or not the server ever started: the exit now waits on every in-process
     * caller already inside (they are counted in g_rpc_running) and refuses new ones. */
    ava1_gate_close(&g_local_closed);
    pthread_mutex_lock(&mu);
    started = S.accept_started;
    pthread_mutex_unlock(&mu);
    if (!started) return;
    S.stopping = 1;
    pthread_join(S.accept_thread, NULL);
    close(S.listen_fd);
    S.listen_fd = -1;
    pthread_mutex_lock(&mu);
    S.accept_started = 0;
    pthread_mutex_unlock(&mu);
}

/* ---- console to console: the session this console dials (SPEC.md §18) ---------------- */

typedef struct {
    conn_t *k;
    int idx;
    uint8_t sid[16];
    uint16_t lane;
    uint32_t gen;
} outbound_t;

static int connect_to(const char *host, uint16_t port, uint32_t ms, char *why, size_t cap) {
    struct sockaddr_in a;
    struct pollfd p;
    int fd, one = 1, err = 0, fl;
    socklen_t elen = sizeof err;
    memset(&a, 0, sizeof a);
    a.sin_family = AF_INET;
    a.sin_port = htons(port);
    if (inet_pton(AF_INET, host, &a.sin_addr) != 1) {
        snprintf(why, cap, "%s is not an IPv4 address", host);
        return -1;
    }
    if ((fd = socket(AF_INET, SOCK_STREAM, 0)) < 0) {
        snprintf(why, cap, "socket: %s", strerror(errno));
        return -1;
    }
    (void)setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
#ifdef SO_NOSIGPIPE
    (void)setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof one);
#endif
    (void)ava1_conn_tune_buffers(fd, NULL, NULL); /* before connect: the window scale is set at the handshake */
    fl = fcntl(fd, F_GETFL, 0);
    (void)fcntl(fd, F_SETFL, fl | O_NONBLOCK);
    if (connect(fd, (struct sockaddr *)&a, sizeof a) != 0) {
        if (errno != EINPROGRESS) {
            err = errno;
        } else {
            p.fd = fd;
            p.events = POLLOUT;
            p.revents = 0;
            if (poll(&p, 1, (int)ms) != 1) err = ETIMEDOUT;
            else if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &elen) != 0) err = errno;
        }
    }
    if (err) {
        snprintf(why, cap, "cannot reach %s: %s", host, strerror(err));
        close(fd);
        return -1;
    }
    (void)fcntl(fd, F_SETFL, fl);
    return fd;
}

/* A connection this console opened, counted like an accepted one (it is not counted per address). */
static conn_t *conn_new_outbound(int fd) {
    conn_t *k = calloc(1, sizeof *k);
    int admit;
    if (!k) return NULL;
    pthread_mutex_lock(&mu);
    admit = S.conns < MAX_CONNS;
    if (admit) S.conns++;
    pthread_mutex_unlock(&mu);
    if (!admit) {
        free(k);
        return NULL;
    }
    ava1_conn_init(&k->io, fd);
    pthread_mutex_init(&k->reply_mu, NULL);
    k->refs = 1;
    k->member = -1;
    k->io.tick = handshake_tick; /* until serve_loop has its own: a stop does not wait for a console that does not answer */
    k->io.tick_ms = 200;
    return k;
}

/* Why a peer refused us, from its sealed or plain Error frame. */
static void error_text(const uint8_t *b, size_t len, char *why, size_t cap) {
    ava1_error_t e;
    if (ava1_error_decode(b, len, &e) == 0)
        snprintf(why, cap, "refused: %.*s", (int)(e.message_len > 160 ? 160 : e.message_len), (const char *)e.message);
    else snprintf(why, cap, "refused");
}

/* Noise XX as the initiator on k, then the Welcome. 0, or -1 with why. */
static int dial_handshake(conn_t *k, const uint8_t expect[32], const uint8_t token[16], uint8_t sid[16],
                          uint8_t c2s[32], uint8_t s2c[32], char *peer_name, uint8_t *buf, char *why, size_t cap) {
    ava1_noise_t ns;
    ava1_identity_t eph;
    ava1_hello_info_t hello;
    ava1_server_info_t si;
    ava1_client_info_t ci;
    ava1_hs2_t m2;
    ava1_welcome_t wel;
    uint8_t secret[32], pl[512], msg[600], commit[32];
    size_t pn, mn, len;
    uint8_t type, flags;
    uint32_t ch;
    ava1_w_t w;
    int rc = -1;
    memset(&ns, 0, sizeof ns);
    memset(&eph, 0, sizeof eph);
    snprintf(why, cap, "the handshake failed");
    if (ava1_platform_random(secret, 32) != 0) goto out;
    ava1_identity_from_secret(&eph, secret);
    ava1_noise_init(&ns, 1, &S.cfg.identity, &eph, PROLOGUE, sizeof PROLOGUE);
    memset(&hello, 0, sizeof hello);
    hello.version_min = hello.version_max = AVA1_PROTOCOL_VERSION;
    hello.caps = S.cfg.caps;
    ava1_w_init(&w, pl, sizeof pl);
    if (ava1_hello_info_encode(&hello, &w) != 0 || ava1_noise_write(&ns, pl, w.len, msg, sizeof msg, &mn) != 0 ||
        send_noise(&k->io, AVA1_TYPE_HS1, msg, mn) != 0)
        goto out;
    if (ava1_conn_recv(&k->io, &type, &flags, &ch, buf, CTRL_MAX, &len) != 0) goto out;
    if (type == AVA1_TYPE_ERROR) {
        error_text(buf, len, why, cap);
        goto out;
    }
    if (type != AVA1_TYPE_HS2 || ava1_hs2_decode(buf, len, &m2) != 0 ||
        ava1_noise_read(&ns, m2.noise, m2.noise_len, pl, sizeof pl, &pn) != 0 ||
        ava1_server_info_decode(pl, pn, &si) != 0)
        goto out;
    /* The console the caller named, proved by message 2, or nothing goes out. */
    if (!ava1_ct_eq32(ns.rs, expect)) {
        snprintf(why, cap, "the console that answered is not the one expected");
        goto out;
    }
    memcpy(sid, si.session_id, 16);
    memcpy(commit, si.pair_commit, 32);
    clean_name(si.has_name ? si.name : NULL, si.has_name ? si.name_len : 0, peer_name);
    memset(&ci, 0, sizeof ci);
    if (ava1_platform_random(ci.nonce_c, 16) != 0) goto out;
    ci.has_name = 1;
    ci.name = (const uint8_t *)S.cfg.name;
    ci.name_len = (uint16_t)strlen(S.cfg.name);
    ci.has_token = 1;
    memcpy(ci.token, token, 16);
    ava1_w_init(&w, pl, sizeof pl);
    if (ava1_client_info_encode(&ci, &w) != 0 || ava1_noise_write(&ns, pl, w.len, msg, sizeof msg, &mn) != 0 ||
        send_noise(&k->io, AVA1_TYPE_HS3, msg, mn) != 0 || ava1_noise_split(&ns, c2s, s2c) != 0)
        goto out;
    ava1_control_key(c2s, k->io.send_key);
    ava1_control_key(s2c, k->io.recv_key);
    k->io.keyed = 1;
    if (ava1_conn_recv(&k->io, &type, &flags, &ch, buf, CTRL_MAX, &len) != 0) goto out;
    if (type == AVA1_TYPE_ERROR) {
        error_text(buf, len, why, cap);
        goto out;
    }
    if (type != AVA1_TYPE_WELCOME || ava1_welcome_decode(buf, len, &wel) != 0) goto out;
    ava1_pair_commit(wel.nonce_s, pl);
    if (!ava1_ct_eq32(pl, commit)) goto out;
    if (!wel.knows_you) {
        snprintf(why, cap, "the other console did not accept the ticket");
        goto out;
    }
    why[0] = 0;
    rc = 0;
out:
    ava1_noise_wipe(&ns);
    crypto_wipe(&eph, sizeof eph);
    crypto_wipe(secret, sizeof secret);
    crypto_wipe(pl, sizeof pl);
    crypto_wipe(msg, sizeof msg);
    return rc;
}

/* One lane of the dialled session: Join, JoinAck, the keys, and the first sealed frame. */
static int dial_lane(conn_t *k, const uint8_t sid[16], uint16_t lane, const uint8_t c2s[32], const uint8_t s2c[32],
                     uint8_t *buf) {
    ava1_join_t j;
    ava1_join_ack_t ack;
    uint8_t out[96], want[16];
    ava1_w_t w;
    size_t len;
    uint8_t type, flags;
    uint32_t ch;
    memset(&j, 0, sizeof j);
    memcpy(j.session_id, sid, 16);
    j.lane_id = lane;
    if (ava1_platform_random(j.client_nonce, 16) != 0) return -1;
    ava1_join_tag(c2s, sid, lane, j.client_nonce, j.tag);
    ava1_w_init(&w, out, sizeof out);
    if (ava1_join_encode(&j, &w) != 0 || ava1_conn_send(&k->io, AVA1_TYPE_JOIN, 0, out, w.len) != 0) return -1;
    if (ava1_conn_recv(&k->io, &type, &flags, &ch, buf, CTRL_MAX, &len) != 0 || type != AVA1_TYPE_JOIN_ACK ||
        ava1_join_ack_decode(buf, len, &ack) != 0 || ack.lane_id != lane)
        return -1;
    ava1_join_ack_tag(s2c, sid, lane, j.client_nonce, ack.server_nonce, want);
    if (crypto_verify16(want, ack.tag) != 0) return -1;
    ava1_lane_key(c2s, lane, j.client_nonce, ack.server_nonce, k->io.send_key);
    ava1_lane_key(s2c, lane, j.client_nonce, ack.server_nonce, k->io.recv_key);
    k->io.keyed = 1;
    return send_liveness(&k->io, AVA1_TYPE_PING, 0, now_ms() * 1000u) == 0 ? 0 : -1; /* publishes the lane there */
}

static void outbound_close(conn_t *k) {
    member_drop(k);
    ava1_conn_drain(&k->io, 250);
    shutdown(k->io.fd, SHUT_RDWR);
    conn_put(k);
}

static void *outbound_main(void *arg) {
    outbound_t o = *(outbound_t *)arg;
    uint8_t *buf = malloc(CTRL_MAX);
    free(arg);
    memset(&t_end, 0, sizeof t_end);
    t_end.start_ms = now_ms();
    t_end.active = 1;
    end_where(o.sid, o.lane);
    if (buf) serve_loop(o.k, o.idx, o.sid, o.lane, o.gen, buf);
    else end_note(AVA1_END_NO_MEMORY, ENOMEM, "no memory for a connection buffer");
    free(buf);
    end_emit(&o.k->io, 0);
    if (o.lane != 0) {
        lane_withdraw(o.idx, o.sid, o.lane, o.k);
    } else {
        conn_withdraw(o.idx, o.sid, 0, o.k);
        if (S.cfg.data && S.cfg.data->on_session_end) S.cfg.data->on_session_end(o.sid);
        sess_remove(o.idx, o.sid);
    }
    outbound_close(o.k);
    return NULL;
}

/* Publishes k as the session's `lane` and starts its reader. 0, or -1 (k is then closed). */
static int outbound_start(conn_t *k, int idx, const uint8_t sid[16], uint16_t lane) {
    outbound_t *o = calloc(1, sizeof *o);
    int ok;
    pthread_mutex_lock(&mu);
    ok = o && sess_is_locked(idx, sid) && !S.sessions[idx].superseded;
    if (ok) {
        member_add_locked(idx, k);
        o->gen = lane ? ++S.sessions[idx].lane_gen[lane] : 0;
    }
    pthread_mutex_unlock(&mu);
    if (!ok) {
        free(o);
        outbound_close(k);
        return -1;
    }
    o->k = k;
    o->idx = idx;
    memcpy(o->sid, sid, 16);
    o->lane = lane;
    if (lane) lane_publish(idx, sid, lane, o->gen, k);
    else (void)conn_publish(idx, sid, 0, 0, k);
    if (spawn_detached(outbound_main, o) != 0) {
        if (lane) lane_withdraw(idx, sid, lane, k);
        else conn_withdraw(idx, sid, 0, k);
        free(o);
        outbound_close(k);
        return -1;
    }
    return 0;
}

int ava1_server_dial(const char *host, uint16_t port, const uint8_t expect[32], const uint8_t token[16],
                     const uint8_t job[16], uint16_t lanes, uint8_t sid_out[16], char *why, size_t cap) {
    uint8_t sid[16], c2s[32], s2c[32];
    char peer_name[64] = "";
    uint8_t *buf = malloc(CTRL_MAX);
    conn_t *k = NULL;
    sess_terms_t terms;
    int fd, idx = -1, rc = -1;
    uint16_t l, up = 0;
    memset(c2s, 0, sizeof c2s);
    memset(s2c, 0, sizeof s2c);
    if (!buf) {
        snprintf(why, cap, "out of memory");
        return -1;
    }
    if (lanes == 0) lanes = 1;
    if (lanes > AVA1_MAX_LANES) lanes = AVA1_MAX_LANES;
    if ((fd = connect_to(host, port, cfg_or(S.cfg.handshake_ms, 5000), why, cap)) < 0) goto out;
    if (!(k = conn_new_outbound(fd))) {
        close(fd);
        snprintf(why, cap, "too many connections");
        goto out;
    }
    set_timeouts(fd, cfg_or(S.cfg.handshake_ms, 5000));
    k->io.deadline_ms = now_ms() + cfg_or(S.cfg.handshake_ms, 5000);
    if (dial_handshake(k, expect, token, sid, c2s, s2c, peer_name, buf, why, cap) != 0) goto out;
    if ((idx = sess_reserve()) < 0) {
        snprintf(why, cap, "too many sessions");
        goto out;
    }
    memset(&terms, 0, sizeof terms);
    terms.outbound = 1;
    memcpy(terms.r_job, job, 16); /* the one job the peer may speak about */
    if (sess_fill(idx, k, sid, c2s, s2c, 1, expect, peer_name, &terms) != 0) {
        sess_release(idx);
        snprintf(why, cap, "the console answered with a session id that is in use");
        goto out;
    }
    member_drop(k); /* outbound_start lists it again */
    if (outbound_start(k, idx, sid, 0) != 0) {
        k = NULL;
        sess_remove(idx, sid);
        snprintf(why, cap, "cannot start a thread");
        goto out;
    }
    k = NULL;
    for (l = 1; l <= lanes; l++) {
        conn_t *kl;
        int lfd = connect_to(host, port, cfg_or(S.cfg.handshake_ms, 5000), why, cap);
        if (lfd < 0) break;
        if (!(kl = conn_new_outbound(lfd))) {
            close(lfd);
            break;
        }
        set_timeouts(lfd, cfg_or(S.cfg.handshake_ms, 5000));
        kl->io.deadline_ms = now_ms() + cfg_or(S.cfg.handshake_ms, 5000);
        if (dial_lane(kl, sid, l, c2s, s2c, buf) != 0) {
            outbound_close(kl);
            break;
        }
        if (outbound_start(kl, idx, sid, l) != 0) break;
        up++;
    }
    if (up == 0) { /* a session with no lane cannot carry a byte */
        ava1_server_hangup(sid);
        if (!why[0]) snprintf(why, cap, "no data lane could join");
        goto out;
    }
    memcpy(sid_out, sid, 16);
    if (cap) why[0] = 0; /* a lane that failed to join left its reason; the session is up */
    rc = 0;
out:
    if (k) outbound_close(k);
    crypto_wipe(c2s, sizeof c2s);
    crypto_wipe(s2c, sizeof s2c);
    free(buf);
    return rc;
}

int ava1_server_dial_lanes(const uint8_t sid[16], const char *host, uint16_t port, uint16_t lanes) {
    uint8_t c2s[32], s2c[32], *buf;
    int idx, up = 0;
    uint16_t l;
    char why[128];
    if (lanes > AVA1_MAX_LANES) lanes = AVA1_MAX_LANES;
    if (!(buf = malloc(CTRL_MAX))) return 0;
    for (l = 1; l <= lanes; l++) {
        conn_t *kl;
        int fd, live;
        pthread_mutex_lock(&mu);
        idx = sess_find_locked(sid);
        live = idx < 0 || !S.sessions[idx].outbound || S.sessions[idx].conn[l];
        if (idx >= 0) {
            memcpy(c2s, S.sessions[idx].c2s, 32);
            memcpy(s2c, S.sessions[idx].s2c, 32);
        }
        pthread_mutex_unlock(&mu);
        if (idx < 0) break;
        if (live) {
            up++;
            continue;
        }
        if ((fd = connect_to(host, port, 3000, why, sizeof why)) < 0) break;
        if (!(kl = conn_new_outbound(fd))) {
            close(fd);
            break;
        }
        set_timeouts(fd, 3000);
        kl->io.deadline_ms = now_ms() + 3000;
        if (dial_lane(kl, sid, l, c2s, s2c, buf) != 0) {
            outbound_close(kl);
            break;
        }
        if (outbound_start(kl, idx, sid, l) != 0) break;
        up++;
    }
    crypto_wipe(c2s, sizeof c2s);
    crypto_wipe(s2c, sizeof s2c);
    free(buf);
    return up;
}

int ava1_server_has_cap(uint64_t cap) { return (S.cfg.caps & cap) == cap; }

int ava1_server_alive(const uint8_t sid[16]) {
    int alive;
    pthread_mutex_lock(&mu);
    alive = sess_find_locked(sid) >= 0;
    pthread_mutex_unlock(&mu);
    return alive;
}

uint64_t ava1_server_data_rx(const uint8_t sid[16], uint64_t *frames) {
    uint64_t n = 0;
    uint16_t l;
    int i;
    pthread_mutex_lock(&mu);
    *frames = 0;
    if ((i = sess_find_locked(sid)) >= 0) {
        n = S.sessions[i].data_rx;
        *frames = S.sessions[i].data_frames;
        for (l = 1; l <= AVA1_MAX_LANES; l++)
            if (S.sessions[i].conn[l]) add_count(&n, frames, S.sessions[i].conn[l]);
    }
    pthread_mutex_unlock(&mu);
    return n;
}

void ava1_server_hangup(const uint8_t sid[16]) {
    int i, m;
    pthread_mutex_lock(&mu);
    for (i = 0; i < MAX_SESSIONS; i++) {
        sess_t *s = &S.sessions[i];
        if (!s->used || memcmp(s->sid, sid, 16) != 0) continue;
        s->superseded = 1; /* no send reaches it any more; its readers end at their next tick */
        if (!s->end_why) s->end_why = AVA1_END_HANGUP;
        for (m = 0; m < MEMBERS; m++)
            if (s->members[m]) shutdown(s->members[m]->io.fd, SHUT_RDWR);
    }
    pthread_mutex_unlock(&mu);
}
