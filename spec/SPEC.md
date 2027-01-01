# AVA1 wire protocol, version 1 (normative)

AVA1 = Adaptive Verified Assembly: an encrypted, resumable, multi-lane bulk-transfer protocol
over TCP. This document is normative. The message layouts are in `schema/ava1.toml`; the test
vectors are in `vectors/`.

Terms. A **node** is the device that listens and serves: it answers the handshake as the Noise
responder, holds a trust store of paired keys, serves RPCs and hosts jobs. A **client** dials a
node, runs the handshake as the initiator and drives jobs on it. A device may be both (a client
on one connection, a node on another), and two nodes may transfer to each other (§18). "Server"
in this document is the node's side of one connection. **Sender** and **receiver** are the roles
of two peers for one job (§11.3), independent of who opened it. An **application** is the program
that embeds an implementation: it chooses paths, the port in use, the names shown during pairing,
and the methods and operations of §7.1.1 and §7.3.

Implementations: `crates/ava1` (Rust: a client and a node) and `c/` (C: a node, with the platform
layer in `c/platform_posix.c`, or another `c/platform_*.c` for a platform that needs one). Where
this document names an implementation ("the C node", "the Rust receiver") it describes what that
implementation does inside a rule that leaves room.

Conformance. An implementation must reproduce every file in `vectors/` byte for byte (message
encodings, Noise, key derivations, CPace, launch proofs) and follow the rules here. The C and
Rust implementations are tested against each other: `crates/ava1-ctest` runs the Rust client
against the C node (and the C pieces against the Rust ones) on the same wire, and
`crates/ava1-chaos` exercises both under faults. A rule marked *informative* describes an
implementation and does not bind another one.

## 1. Transport
TCP. The default port is 9120 (`DEFAULT_PORT`); an application may listen on another. A
session is one control connection (lane 0) plus up to 8 data
connections (lanes 1..=8). Integers are little-endian.

## 2. Frame header
16 bytes: `"A1"` (0x41 0x31), type u8, flags u8, channel u32, body_len u32,
CRC32C (Castagnoli, reflected, init/xorout 0xFFFFFFFF) of bytes 0..11 as u32.
body_len ≤ 16 MiB (receivers may enforce a lower cap: 64 KiB on control
connections). Bad magic or CRC: close the connection. Flags: bit 0 SEALED (the
body is AEAD ciphertext + 16-byte MAC, §4.4), bit 1 IGNORABLE (a receiver that
does not know the type skips the frame).

## 3. Message encoding
Messages are defined in `schema/ava1.toml` and generated for each language by
`ava1-gen`; never hand-encode. A body is the message's fixed fields in schema
order — u8/u16/u32/u64 little-endian; b16/b32 raw; bytes = u32 length + bytes;
str = u16 length + UTF-8 — followed by an extension block: u16 count, then per
extension u16 tag, u32 value length, value (encoded as a field of its type).
Encoders write extensions in ascending tag order. Decoders skip unknown tags,
reject a repeated known tag, reject invalid UTF-8, and reject trailing bytes
(both in the body and inside an extension value). The canonical encodings in
`vectors/messages.txt` must round-trip byte for byte.

Decoders accept a superset of what encoders write — inside a records item, an
extension may be unknown or out of order, and the decoder drops it — so a
re-encoder is only bound to canonical input, which is all an encoder ever
produces: it must reproduce canonical bytes exactly. For a message it accepted but
would not itself have written, a re-encoder may reproduce the captured item bytes
verbatim (the C decoder holds them) or re-encode each item canonically (the Rust
one does); the two agree wherever the input is canonical, and nothing in the
protocol re-encodes a peer's bytes.

**Records.** A field of type `records` holds a list of one struct — an *item* is that
struct's encoding per this section (its fields, then its extension block), and the
length written before it is exactly that. It is encoded as a
`bytes` field whose content is, for each item in order, `u32le(item length) ‖ item`.
An empty list is `00000000`. A decoder validates every item (a bad item makes the whole
message malformed). Records are not allowed as extensions. C decoders keep a pointer to
the encoded list and its item count; items are read with the generated `ava1_<struct>_next`.

## 4. Keys and sealing
4.1 Identity: a static X25519 key pair per node.

4.2 Handshake: `Noise_XX_25519_ChaChaPoly_BLAKE2b` (Noise revision 34), prologue
"AVA1 v1"; the client is the initiator. Implementations must reproduce
`vectors/noise_xx.json` (from the cacophony set). After message 3, Split() gives
c2s (initiator → responder) and s2c; `h` is the handshake hash. Low-order keys:
an implementation must abort the handshake when a DH result is all zero —
equivalently, when the peer's ephemeral or static key is a low-order point (the C
side checks each DH output; the Rust side checks each received key, since its Noise
library does not). A handshake step that fails poisons the state: no later message
is read or written and no keys are derived from it. Key material is wiped after use.

4.3 Lane keys: lane_key(dir, n, cn, sn) = BLAKE2b-256(key = dir, "AVA1 lane" ‖
u16le(n) ‖ cn ‖ sn), where cn and sn are the 16-byte client and server nonces of
the lane's join (§9). Both are fresh random per join, so a re-join of lane n — or a
replayed Join, even one the server no longer remembers — never gets a key already
used with counters restarted at 0. The control connection is lane 0, keyed once per
handshake, with cn = sn = 16 zero bytes. `vectors/keys.txt` pins these derivations.

4.4 Sealed frames: body = ChaCha20-Poly1305(lane key of this direction, nonce =
4 zero bytes ‖ u64le(counter), AD = header bytes 0..11) followed by the 16-byte
MAC; the counter is per lane and direction from 0, advances by one on every sealed
frame of any type (Ping and ignorable frames included), and is never reset or rewound
while a key is in use. A frame resent on another lane after a lane death is sealed again
under that lane's own key and counter. A counter that reaches 2^64 - 2 may not seal or
open another frame: the sender refuses and the receiver closes the connection, so a
nonce can never repeat under one key. A frame that fails to open closes the connection.

4.5 Join proofs: BLAKE2b-128(key = BLAKE2b-256(key = dir, "AVA1 join"), m):
the Join tag uses dir = c2s and m = "join" ‖ session_id ‖ u16le(lane) ‖ cn; the
JoinAck tag uses dir = s2c and m = "join-ack" ‖ session_id ‖ u16le(lane) ‖ cn ‖ sn.

4.6 Pairing PAKE. Pairing proves, to the node, that the person at the client has read the
node's display. The node draws a random six-digit code from its CSPRNG for each
unconfirmed session and shows it to its user (a notification such as "enter 123456 in the
app"; how it is shown is the application's choice, §5 step 5); the code is
never derived from the transcript and never sent. It is the password of a CPace-style PAKE run
inside the encrypted session (messages `PairPakeClient`, `PairPakeServer`, `PairConfirm`,
`PairResult`, §5.5). With h the Noise handshake hash (64 bytes) and `code` as six ASCII digits:

* `d = BLAKE2b-256("AVA1 CPace" ‖ h ‖ code)`; `G = Elligator2(d)`, the u coordinate of
  Curve25519, by the map of Monocypher's `crypto_elligator_map` (RFC 9380
  `map_to_curve_elligator2_curve25519`, Z = 2; the top two bits of `d` are ignored).
* each side draws a fresh 32-byte scalar x and sends `Y = X25519(x, G)` (X25519 clamps x); a
  result of all zero bytes is refused.
* `K = BLAKE2b-256("AVA1 CPace K" ‖ h ‖ X25519(x, Y_peer) ‖ Y_client ‖ Y_server)`; an all-zero
  shared secret (a low-order `Y_peer`) is refused.
* key confirmation: `MAC_client = BLAKE2b-256(key = K, "client" ‖ h)`, sent in `PairConfirm`;
  `MAC_server = BLAKE2b-256(key = K, "server" ‖ h)`, returned in `PairResult` only when the
  client's verified. Every comparison is constant time.

`vectors/cpace.txt` pins G, both public values, K and both MACs; the Rust and C implementations
both reproduce it, and a differential test compares the two Elligator2 implementations on
thousands of inputs.

Threat model. The code is a secret that exists only on the node's display. A host on the LAN
can complete Noise with a throwaway key and be welcomed (it sees h, both nonces, every frame),
but none of that depends on the code, so it cannot compute `G`, hence not `K`, hence not a
valid `MAC_client`: each attempt is one online guess at one in 10^6, and there is nothing on the
wire to test a guess against offline (`Y = x·G` hides G behind a discrete logarithm). A man in
the middle holds two handshakes with different h, and the code is shown by the node, not by
the client; what the client sends is bound to the first leg's h and the node's code, so it
verifies on neither leg without the code.

Remaining limits, stated plainly:

* A fake node (an impostor at the node's address) gets one guess per client attempt: the
  client's `MAC_client` is checked against the impostor's own key, which the impostor can test
  offline for a guess at the code. A correct guess (probability 10^-6 per attempt) reveals the
  code, and the impostor can then answer with a valid `MAC_server`. The real node never
  sees these attempts, so it cannot count them; the client is the only place they could be
  limited, and a person retyping codes is not a fast guesser.
* Someone who can see the node's display, or the user's typing, knows the code. Out of scope.
* A user who types the code of a pairing they did not start has paired the other party.
* Denial of service on a LAN, and what bounds it. Only a real guess (the PAKE was exchanged and
  the proof was wrong) counts as a failure: a throwaway session that never completes the
  PAKE, sends a `PairConfirm` with nothing behind it, or opens with a malformed or low-order
  value reveals nothing and costs no budget. Each source address has 5 wrong guesses per
  window, and all addresses together 20 (about 2·10^-5 of the space); the 20th closes the
  window until a paired device reopens it or the node restarts, so closing it takes guesses
  from at least four addresses. Sessions that guess nothing are bounded by `MAX_UNPAIRED`
  (2) and by 6 new pairing sessions per address per 10 s (`ERR_BUSY` beyond that). The
  node shows every welcomed session's own code (an identical request, same
  address and same key within 10 s, is not shown twice: it has the code that is on the screen; the global notice rate below): a stranger cannot hide the user's
  code, only crowd the two unconfirmed places for up to 60 s each. The guess is taken from
  the budgets under one lock before the proof is looked at, so two sessions confirming at once
  cannot spend the last guess twice, and a session whose address has no guess left is refused
  without its proof being compared. A budget is never evicted from a full table: a node
  tracking many addresses refuses new pairing sessions (`ERR_BUSY`) from unseen addresses
  while every slot holds guesses made in this window (C: 32 slots), instead of handing a
  cycling attacker a fresh budget; IPv4-mapped IPv6 addresses count as their IPv4 form.
* Residuals of the per-address budget. An IPv6 host with privacy (temporary) addresses, or a
  host with several aliased addresses, appears as several addresses and so has several
  per-address budgets; the global cap of 20 guesses per window still bounds everything
  together, and the 20th closes the window. Spoofed or many hosts can likewise spend the global
  cap (a denial of service, recovered by a paired device's `pairing.open` or a restart), but
  cannot raise the number of guesses beyond it.
* Notification bounds. Besides the per-session code and the identical-repeat rule, all
  addresses together may show a burst of 3 pairing notifications and then one per second.
  Past that, the newest session's code waits for credit (at most about a second) and any
  older session still waiting is dropped, so the code on the display is always the latest
  attempt's, and the display cannot be flooded faster than one notification per second.

The `pair_commit`, `nonce_c` and `nonce_s` fields of §5 are retained for wire stability; no code
is derived from them any more.

## 5. Handshake and pairing
1. Client → `Hs1{noise}` (unsealed): Noise message 1, payload `HelloInfo`
   (version range, the client's own caps; a version 1 server records them and acts on none).
2. Server: no common version → `Error(ERR_UNSUPPORTED_VERSION)` unsealed, close.
   Else → `Hs2{noise}`: message 2, payload `ServerInfo` (version, caps, random
   session_id, pair_commit (§4.6), name). `caps` bit 0 is `CAP_DATA_PLANE` (1): the node hosts the jobs
   of §11–§16. A client sends no data-plane frame and no method 16–19 request to a
   node that did not advertise it.
   Bit 1 is `CAP_MGMT` (2): the node serves the methods numbered 4 and up other than 16–19
   (among them `job.run`, `job.list` and the application methods of §7.3). A client routes those calls by this bit instead of probing
   for `ERR_UNKNOWN_METHOD`; a node that does not advertise it answers
   `ERR_UNKNOWN_METHOD` to them. A node advertises it when the application has installed
   method handlers (C: `ava1_server_cfg_t.caps`; Rust: `ServerCtx::with_mgmt()`); the Rust
   client's `Session::has_mgmt()` reads it.
   Bit 2 is `CAP_SHARED_JOBS` (4): any paired device may read and cancel a transfer and take over a
   parked upload (§18.5); only a node with the data plane advertises it.
   Bit 3 is `CAP_READBACK` (8): the node understands the job flag `JF_READBACK` (§11.8, §13.5); only
   a node with the data plane advertises it. A client sets the flag only for a node that advertises
   the bit (a receiver refuses a flag it does not know, §11.8).
   Bit 4 is `CAP_JOB_RECOVERY` (16): the node serves `job.parked` and `job.discard` (§7.1.2) and
   understands the job flag `JF_REVERIFY` (§11.5, §11.8); only a node with the data plane advertises
   it. A client sends those methods and that flag only to a node that advertises the bit.
   Bit 5 is `CAP_JOB_LEFT` (32): the node takes `JobCancel{ERR_UNKNOWN_JOB}` for a run that was left (§11.7), not for a
   user's cancel. An older console that still lists the folder of a download forgets the listing at any `JobCancel`, so a client
   says it only to a node that advertises the bit. The library sets it by itself with the data plane.
3. Client → `Hs3{noise}`: message 3, payload `ClientInfo` (nonce_c (§4.6), name). Both sides
   now key lane 0 (§4.3) and every further frame is sealed. A client that expects
   a particular device (it knows the key it paired with at this address) compares
   the server's static key from message 2 and, if it differs, closes without
   sending `Hs3` — the wrong device never learns the client's key or name.
4. The server learned the client's key in message 3. Unknown key and pairing
   closed → sealed `Error(ERR_PAIRING_CLOSED)`, close. A ClientInfo without
   nonce_c → sealed `Error(ERR_PROTOCOL)`, close. Else → sealed
   `Welcome{knows_you, nonce_s}`. The client checks BLAKE2b-256(nonce_s) against the
   pair_commit of message 2 before it shows any code or trusts anything else in the
   Welcome; a mismatch, or a ServerInfo or Welcome without its field, closes the
   connection (after a best-effort `Error(ERR_PROTOCOL)`).
5. Pairing (§5.5, PAKE over the Noise session; §4.6): while the node does not know the
   client it shows the session's random code to its user (C: the `on_pair_request` hook), and
   the user types it into the client. A client whose server sent knows_you = 0 sends `PairPakeClient{y}` (channel = request
   id) and the server answers `PairPakeServer{y}` on that channel (once per session; a second
   `PairPakeClient`, or one while the window is closed, ends the session). The client then
   sends `PairConfirm{mac}` and the server answers `PairResult{accepted, mac}`. The server
   accepts only while its pairing window is open and the client's `mac` verifies (and its
   owner, where there is a hook, does not veto), then stores the client's key (a key that
   cannot be stored is not accepted) and returns its own `mac`; the client stores the
   server's key only if `accepted` is set and the server's `mac` verifies. Otherwise
   `accepted = 0` with a zero `mac`, and the session ends: one attempt per session. A
   `PairConfirm` before the PAKE, one that does not decode (the old empty body), or a
   malformed or low-order `PairPakeClient` is refused and ends the session, but guessed nothing
   and so is not counted. A wrong `mac` after the PAKE ran is a guess: it is logged per source
   address and counted against that address's budget (5 per window) and the global one (20
   per window); the 20th closes the window until a paired device reopens it or the node
   restarts, and an address that spent its budget is refused at `PairPakeClient` until then.
   A failure makes that address's next welcome show a new notification at once. New pairing
   sessions are also rated: at most 6 per address per 10 s (`ERR_BUSY` beyond that), and
   `MAX_UNPAIRED` (2) at a time. Every welcomed session shows its own code on the
   node; only an identical repeat (same address and key) within 10 s is not shown again, and has the code
   that is on the screen. (A code that never got its turn there, because its session ended first, does not count as shown.)
   The client cannot tell a wrong code from a typo, only that the node
   refused; its next try is a new handshake with a new code on the display. A client that cannot
   be told apart from a paired one (a trusted reconnect, §5.1, or a launch proof, §5.2) never
   sends these messages and needs no code. Until accepted, RPCs answer
   `ERR_NOT_PAIRED` and lanes are refused. A client sends nothing but the pairing messages (no RPC, no Join) while
   either side is unconfirmed. A data-plane frame (§11–§16) on a
   control connection whose pairing is not accepted is a protocol error: the server answers a sealed
   `Error(ERR_NOT_PAIRED)` and closes the connection.
6. Pairing window: opens by itself for 5 minutes after start only while the node
   has no paired peer; otherwise `pairing.open` (method 2, body `PairingOpen`,
   ≤ 600 s) from a paired session opens it. Either kind of window closes as soon
   as one pairing succeeds. A session welcomed with knows_you = 0 that has not
   been accepted ends — sealed `Error(ERR_PAIRING_CLOSED)`, close — when the
   window closes or 60 s after its Welcome, whichever is first. At most 2 such
   sessions exist at a time; a third unknown client gets `Error(ERR_BUSY)` in
   place of Welcome. A node shows each welcomed session's own code (an identical
   request, same address and key, not twice within 10 s), and only for a client it has sent
   Welcome to: a client gone before its Welcome uses none.
7. Peer stores: `<64 hex key> <unix seconds> <name>` per line, ≤ 32 peers (oldest
   dropped), written atomically (a temp file no other writer shares + rename in the same
   directory). The Rust implementation shares the file, the identity and the launch tokens between processes:
   each read-modify-write holds an advisory lock on `<file>.lock` and starts from the file as it is then. A
   missing file is an empty store. A file that exists but cannot be read is not:
   the node runs, knows no peers, logs the failure, never opens its automatic
   window, accepts no pairing, and never writes the file.

5.1 Trust slot (optional; for a node whose program is delivered by a client, such as an
executable sent over the network to a device that runs it): the node's program image carries a
64-byte array — "AVA1TRUST" (9 bytes),
state (0 empty, 1 key, 2 key + launch token), 6 zero bytes, 32-byte X25519 key,
and a 16-byte launch token in state 2 (§5.2), zero otherwise. A client sending
the image writes its key into the single slot; the node adds that key to its
peers at startup. Exactly one slot must exist. A slot counts as a slot in states
0 and 1 only while its last 16 bytes are zero, so data that happens to start
"AVA1TRUST" is not one; state 2 is identified by its state byte.

5.2 Launch token: whoever stamps the image may also write a fresh random 16-byte
token into it (state 2) and keep it for itself — the Rust client stores them in
`<data dir>/ava/launch_tokens`, one `<32 hex token> <unix seconds>` per line, mode
0600, written atomically, at most 32 kept (oldest dropped), each good for 10 minutes and for one proof.
The node keeps the token in memory only. When the handshake's client static key
equals the slot's key, and the client is one the server knows — a node whose
peers file could not be written knows nobody and sends no proof — the server adds an
ignorable extension field `launch_proof` to `Welcome`: the first 16 bytes of
BLAKE2b-256(key = the token followed by 16 zero bytes, "AVA1 launch" ‖ h), h
being the handshake hash. No other client gets a
proof, a proof differs every handshake, and the token itself never travels.
`vectors/launch.txt` pins the derivation.

A client that recognises the proof — one of its unexpired tokens, on this
handshake — spends that token (removes it and saves the removal before it trusts
anything; if the removal cannot be saved, the proof is not accepted) and stores the server's key and treats the session as paired with no
pairing code. A proof counts only from a server it does not already know and
whose `Welcome` says it knows the client (`knows_you` ≠ 0); a server that does not
know the client was never given a proof, so one presenting a proof anyway is not
trusted. A client that does not recognise it (another token, expired, an old proof
replayed under a new h, a token already spent, or a `knows_you` of 0) pairs with the code as usual
(§5.5: the user types the code the node shows). A client that knows the server already trusts it no more for a
proof, but spends the token it recognises all the same, so that nobody can use it later. The token proves "this node is the program I
launched" to the side that sent it. The image is sent unauthenticated, so a sniffer on the path holds
the token too and could answer as the node to the launching client: that is why a token is
single-use and short-lived. The first proof wins, and the real node normally answers within
seconds of the launch, so a replay after that finds the token gone; an attacker who answers first
(before the real node, within 10 minutes) gets the one silent pairing and nothing more. A proof is

needed only from a server not yet known, so nothing uses a token twice.

## 6. Liveness
Every connection sends `Ping{seq, t_us}` every 2 s (default) on channel 0, also
while it is in the middle of reading a large frame; the receiver answers `Pong`
with the same values; the sender's RTT is now − t_us. t_us is taken when the Ping is
written, not when it is queued, so time spent behind other frames is not counted as
round trip. A sender may skip a Ping or Pong while other frames are queued or being
written: they are proof of life too.

Liveness counts bytes, not frames: a connection is dead after 12 s (default,
`dead_after`; the ping stays at 2 s, so six pings go unanswered first) with no byte received, so a 16 MiB frame on a slow link is never
mistaken for silence. Silence is judged by what can be read: a reader that was busy
elsewhere (writing, waiting to write) past `dead_after` checks the socket first and
carries on if bytes are waiting; a process that was not running (a late timer tick)
may put off the verdict for at most 2 ticks in a row. Each frame must also move at no less than a rate floor
(default 8 KiB/s) after a `dead_after` grace — its deadline is dead_after +
body_len / floor — so a peer cannot drip one frame forever. Writes obey the same
two limits: a peer that takes no bytes for `dead_after` (it stopped reading), or
takes one frame slower than the floor, has its connection closed. A reader never
waits on a socket write: replies are queued to the connection's writer (bounded),
and a peer whose replies back up is disconnected.

Clocks are monotonic. A server closes a connection whose handshake (first byte
to Welcome) does not finish within the handshake timeout (10 s default). `Bye`
ends a session; `Error` reports why and ends the connection.

## 7. RPC
`RpcRequest{method, body}` on the control connection, channel = request id
(chosen by the client, unique among its outstanding requests). The server
answers `RpcResponse{status, body}` on the same channel; a request that does not
decode is answered `Error(ERR_PROTOCOL)` and closes the connection. status 0 (`STATUS_OK`) = OK;
error statuses are the `ERR_*` constants, and an error response's body is the cause as
UTF-8 text (not an encoded message). An unpaired session's RPCs answer `ERR_NOT_PAIRED`; a
session has at most 8 requests in flight (§7.4) and the next one answers `ERR_BUSY`. Only
`pairing.open` is answered on the reader; every other method runs on a worker, so a slow method never
delays liveness.

7.1 Methods:

| # | name | request body | response body (status 0) |
|---|------|--------------|--------------------------|
| 1 | `node.info` | empty | `NodeInfo{version, platform, name}`, ext `firmware` (the platform's system software version) |
| 2 | `pairing.open` | `PairingOpen{seconds}` (≤ 600) | empty (§5.6) |
| 3 | `crypto.bench` | `CryptoBench{mib}` | `CryptoBenchResult{bytes, micros}`, ext `open_micros`, `backend` (a diagnostic) |
| 16 | `job.copy` | `JobCopy{job_id, src, dest, flags}` | `Status` (§16.9), ext `state` |
| 17 | `job.status` | `JobRef{job_id}` | `Status`, ext `state` |
| 18 | `job.cancel` | `JobRef{job_id}` | empty |
| 19 | `disk.calibrate` | `DiskCalibrate{dir, files, size}` | `DiskCalibrateResult` (§16.10) |
| 20 | `job.run` | `JobRun{job_id, op, args}` | `Status`, ext `state` (§7.1.1) |
| 21 | `job.list` | empty | `JobListResult` (§7.1.1) |
| 22 | `c2c.allow` | `C2cAllow{job_id, key, root}` | `C2cTicket{token}` (§18) |
| 23 | `c2c.send` | `C2cSend{job_id, host, port, key, token, src, dest, flags}` | `Status`, ext `state` (§18) |
| 24 | `job.parked` | `JobParkedList{offset, limit}` | `JobParkedResult{jobs, total}` (§7.1.2) |
| 25 | `job.discard` | `JobRef{job_id}` | empty (§7.1.2) |
| 4–15, 32–65534 | application methods | defined by the application (§7.3) | §7.3 |

Methods 24 and 25 exist only on a node that advertises `CAP_JOB_RECOVERY` (§5 step 2); another node
answers them `ERR_UNKNOWN_METHOD`.

`Status.state` is 0 while the job runs, 1 when it finished OK and 2 when it failed (the cause is
in ext `current`, the `ERR_*` code in ext `code`; a finished `job.run` job's output is in ext `result`). Methods 16–19 are the version 1 data-plane RPCs and exist only on a node that
advertises `CAP_DATA_PLANE`; `job.run`, `job.list` and the application methods of §7.3 exist on a node that advertises `CAP_MGMT`. The behaviour of 16–18 is §15.5; of
19, §16.10.

7.1.1 `job.run` and `job.list` (long operations). `job.run{job_id, op, args}` starts operation
`op` on its own worker thread (in the C node, on the 512 KiB management stack, §7.3) and answers at
once with a `Status` (state 0). Operations are the application's: the protocol defines none. An
application registers a handler for each `op` number it serves (C: `ava1_op_register`, or
`ava1_op_register_ex` with flags) and lists the numbers in its extension schema (§7.3). `args` is the
operation's request body, opaque to the protocol (at most 60 KiB). The job is an entry of the job
table (counted against the 32-job limit, owned by the peer that started it, no session, so a reconnect
does not matter), at most 8 operations run at once (`ERR_BUSY` for a ninth) and an unregistered `op`
is `ERR_PROTOCOL` (`unknown_op`).
* `job.status` returns the progress (`files_done/total`, `bytes_durable/total`, as the operation
  reports them; both totals are 0 while unknown), the current step in ext `current`, and, once
  finished, `state` 1 with ext `result` (the operation's reply body, at most 128 KiB) or `state` 2 with
  ext `code` (the `ERR_*`) and the cause token in `current`. A repeat of `job.run` with the same id and
  the same owner, op and args answers the job's status whatever state it is in; other parameters are
  `ERR_PROTOCOL`, another owner `ERR_UNKNOWN_JOB`.
* Repeatable and not repeatable. An operation is repeatable unless the application registers it as
  not repeatable (C: `AVA1_OP_ONCE`). A finished repeatable operation stays listed for a grace of 10 s
  after the first reply that carried its terminal status, so a reply lost on the wire is answered from
  the stored job and nothing runs twice inside the grace; it is then released by the reaper or by the
  next `job.status`/`job.run` read after the grace, and a full job table releases the one delivered
  longest ago at once, so a loop of short operations never fills the 32 slots. After the release a
  repeat of `job.run` runs the operation again, so an application registers as repeatable only an
  operation whose second run is harmless (a delete, a hash). A not-repeatable operation is kept for the
  park age (§11.7) instead, because a re-run would do its work a second time (a snapshot taken twice).
* `job.cancel` raises the job's cancel flag and returns at once (it runs on a reader or RPC worker and
  never waits for the worker). An operation polls the flag (C: `ava1_op_cancelled`) and stops at its
  next check: a walk or a read checks between directory entries or read blocks, and the poller then
  sees `state 2` with `ERR_CANCELLED`. An operation that is one blocking system call can only honour a
  cancel that arrives before it starts, so a cancelled one holds its job slot (and its worker) until the
  call returns. Unlike a copy, a cancelled operation stays listed (finished) so a poller reads how it
  ended; it is collected like any finished job.
* Outcome. An operation that ran and produced an answer finishes with `state` 1 and its reply in ext
  `result`, even when that reply reports a negative outcome in the application's own terms. Only an
  operation that returns an `ERR_*` status (C: a non-OK return, with the cause set by
  `ava1_op_message`) is a failed job.
* `job.list` returns the peer's jobs of every kind as `JobListResult` (`JobEntry.kind` 1 upload, 2
  download, 3 copy, 4 operation).

An example application's operations are listed in the profile named at the end of §7.3.

7.1.2 `job.parked` and `job.discard` (unfinished uploads). An upload that stopped and whose sender
lost track of it (its queue entry is gone) is still on the receiver: its job directory (§14.3) holds
the journal, the manifest and the outboards for 7 days. These two methods let the device that opened
it find it and take it up again, or delete it. A node reads its job directories only when one of
them is called: no transfer does any of this work.
* Ownership. A receiver writes the opener's static key into the job's `JnlOpen` (ext `owner`, §14.1)
  when it creates the journal and again at every compaction (a job recovery reopened under no key keeps
  the key its journal named). Both methods answer for an upload whose `JnlOpen.owner` is the caller's
  key and for nothing else, whatever `CAP_SHARED_JOBS` says: another device is not told the job exists
  (`ERR_UNKNOWN_JOB`, as for a job nobody has). A journal written before the extension existed names
  no owner and is never listed.
* `job.parked{offset, limit}` answers the caller's unfinished uploads, newest first by last write (the
  later of the job directory's and the journal's mtime), `limit` of them (at most 64; 0 means 64)
  after skipping `offset`; `total` is how many there are in all, so a client pages until it has
  `total`. Unfinished means the journal's last record, `JnlSweep` aside, is not a `JnlDone` whose status ends the job for
  good (OK, `ERR_CROSS_DEVICE`, and `ERR_EXISTS` unless it is a staged folder, which still goes to its place once that is
  free, §11.5). A node that cannot read its job directories now answers `ERR_BUSY` or `ERR_IO`, never a list with some missing. Each `ParkedJob` carries the job's id, root, flags and
  staging bits as journaled, the file and byte totals of its stored manifest, what of it is done
  (finished files, plus the durable ranges of the others, replayed from the journal without changing
  it: a torn tail is skipped, never truncated), `running` (1 while the job is in the node's table with a
  session attached), and `shape`: BLAKE3 over, for every entry of the stored manifest in order,
  `kind (u8) ‖ size (u64le) ‖ u16le(path length) ‖ path`. Mtimes, modes and roots are left out, so the
  same tree read from another place (another folder, another drive of the same device) has the same
  shape; a sender compares it with its own manifest's before it takes the job up from there, and
  refuses when they differ. A job whose manifest the journal was not written for (a crash between the
  two writes) reads as nothing done, as a resume would take it.
* `job.discard{job_id}` deletes one of the caller's unfinished uploads: a staged job's `<root>.ava-part`
  tree (unless another job directory writes into the same one) and its empty `<root>` lock folder, a
  single-file job's `<root>.ava-part`, a merge job's `<path>.ava-part` part files, then the job
  directory, last and only when the files are gone (`ERR_IO` otherwise: without its journal nobody would ever find
  them). A job in the table with a session attached is refused `ERR_BUSY`; a parked one leaves the
  table first. So is one whose place another transfer writes to now (`ERR_BUSY`), and one whose drive is not
  connected (`ERR_IO`); the answer's body says which.
* Taking one up again. The device sends an upload `JobOpen` with the listed `job_id`, root and flags
  (§11.5). To take it up from another copy of the source, it opens it under `POLICY_VERIFY` with
  `JF_REVERIFY`, so the receiver keeps only the progress the new source matches (§11.5).

7.2 Error codes. The numbers below are generated from `schema/ava1.toml`, whose constants are the
normative table; the second column names the constant in the generated code.

| code | name | sent when |
|------|------|-----------|
| 1 | `ERR_NOT_PAIRED` | an RPC or a lane join from a session whose pairing is not accepted (§5) |
| 2 | `ERR_PAIRING_CLOSED` | an unknown client while the pairing window is closed; an unconfirmed session whose window or 60 s ended |
| 3 | `ERR_UNSUPPORTED_VERSION` | the version ranges of the two peers do not overlap (unsealed, §5) |
| 4 | `ERR_PROTOCOL` | a frame or body that does not decode, a frame type not allowed where it arrived, a `JobOpen` with an unknown kind, policy or flags, a `Chunk` for a small file or a `BundleRecord` for a large one (§12.2), a window that cannot hold one group (§12.4) |
| 5 | `ERR_BAD_JOIN` | an unknown session, lane id outside 1..=8, wrong tag or replayed nonce (§9) |
| 6 | `ERR_UNKNOWN_METHOD` | `RpcResponse` status for a method the node does not implement, including methods 16–19 on a node without the data plane |
| 7 | `ERR_INTERNAL` | the node could not do what the peer asked for a reason that is neither the peer's nor the disk's: out of memory, a thread that would not start |
| 8 | `ERR_BUSY` | a limit of §8 or §11.7: connections, sessions, an unconfirmed-session slot, in-flight RPCs (8 per session, §7.4), jobs, a destination another job is writing, no buffer budget left for another job |
| 9 | `ERR_PATH` | a manifest or RPC path that breaks §11.2, a root the node's write or read policy refuses, a source that cannot be stat'd or a staging parent that is not a directory |
| 10 | `ERR_NO_SPACE` | the destination drive is full (`ENOSPC` while writing) |
| 11 | `ERR_UNKNOWN_JOB` | `Resume`, `job.status` or `job.cancel` for a job the node does not list, or lists for another peer key (the two are not told apart; with `CAP_SHARED_JOBS` a transfer answers any paired key, §18.5) |
| 12 | `ERR_IO` | a disk or filesystem failure on the node's side: write, fsync, rename, journal append, reading a source, a failed `disk.calibrate` |
| 13 | `ERR_VERIFY` | a file or copy whose bytes do not match their root and that a `FileRetry` cannot fix |
| 14 | `ERR_EXISTS` | a destination that is already there and may not be replaced: the root without `JF_OVERWRITE`, a staging root that appeared meanwhile, a file where one must go in a merge |
| 15 | `ERR_CANCELLED` | the job was cancelled (`job.cancel`, or a `JobCancel` carrying this reason) |
| 16 | `ERR_CROSS_DEVICE` | a staged or part-file rename whose two sides are on different devices (`st_dev`); never attempted, because a cross-device `rename` can panic a kernel (it does on at least one platform the C node runs on) |
| 17 | `ERR_CREDIT` | a lane frame larger than the credit the receiver granted (§12.4) |
| 18 | `ERR_STALLED` | the receiver ended a job whose sender sent no file data for the progress deadline while heartbeating (§12.8) |
| 19 | `ERR_PAIRING_CODE` | a client-side refusal of the pairing: the node refused the typed code, or could not prove it knows it (§5.5) |


7.3 Application methods. Method numbers 1–3 and 16–31 are the protocol's (26–31 are unassigned and
reserved for it). Numbers 4–15 and 32–65534 are the application's. An application defines its
methods, their numbers and their bodies in its own extension schema: a file in the format of
`schema/ava1.toml`, generated for each language with `ava1-gen --ext <name>` (`crates/ava1-gen`),
whose constants and structs sit beside the core ones. The core schema's method constants stay inside
the protocol's ranges, and a test pins that.

A body is either a typed struct of the extension schema, encoded by §3 like any core message, or
`MgmtText{body}` with ext `more`: opaque text (in practice UTF-8 JSON) that the protocol carries
unchanged and does not interpret. `more = 1` on a reply means the method is paged and the caller asks
again with the next `offset` (in the request's own terms); a method whose reply is a clamped tail may
instead use `more = 1` to say that older text was left out, when its definition says so. A method that
fits one reply leaves `more` absent or 0.

A node serves application methods only when it advertises `CAP_MGMT` (§5 step 2), and a client routes
by that bit instead of probing. A method the node does not serve — any number on a node without
`CAP_MGMT`, or a number its application did not assign — answers `ERR_UNKNOWN_METHOD`, and the session
continues. An application's methods use the protocol's machinery unchanged: the request-id channel,
the in-flight limit and the size caps of §7.4, the pairing gate (`ERR_NOT_PAIRED`), and the job table
through `job.run` (§7.1.1) for anything long.

Encoding overhead. A `MgmtText` is `u32 length + text + u16 ext count` (6 bytes), plus 7 bytes when
`more` is present (tag u16, length u32, value u8). It is the `RpcResponse` body, so the largest text
a handler may return is `RPC_REPLY_MAX - 16 = 262,128` bytes (`RPC_TEXT_MAX`, with 3 bytes to spare);
a text request is bounded the same way by 56 KiB. Typed bodies carry their own overhead.

Errors: the response status is an `ERR_*` code (§7.2) and the body is the cause as UTF-8 (a short
token such as `fs_move_exists`, chosen by the application). Applications add no status codes: §7.2 is
the whole table. A method answers `STATUS_OK` only when the operation succeeded. A failure is an
`ERR_*` status — the closest of §7.2, `ERR_INTERNAL` when none fits — with the cause as the body; it
is never a successful reply whose body says it failed. Where a failure carries data the caller reads
(a probe's measurement, a detail object), the method either defines that data as its successful
answer or returns it as the error's cause text (bounded, a few KiB). A method that renames files on
the node follows the `st_dev` rule of §11.6 and §12.6: `ERR_CROSS_DEVICE` when the source and the
destination's parent are on different devices, `ERR_IO` when a device cannot be read, and
`rename(2)` only on a definite "same". Every `st_dev` guard fails closed.

Truncation. A handler must detect truncation and fail loudly. Every formatted write into a reply
buffer is checked (`n < 0` or `n >= cap` is an error, never clamped to `cap - 1` and sent), a
clamped read reports a short read as a short read (`eof`, `more`), and a buffer that cannot hold the
whole answer answers `ERR_INTERNAL` with the cause `reply truncated`. The C helper function is
`ava1_rpc_text(out, cap, &out_len, fmt, ...)` (`ava1_data.h`): it returns `STATUS_OK`, or
`ERR_INTERNAL` with that cause, so a handler returns it directly. `crates/ava1-ctest` pins it
(`ava1_rpc_text_answers_ok_when_it_fits_and_internal_when_truncated`), and the server answers
`ERR_INTERNAL` ("reply exceeds the 256 KiB RPC cap") for a handler that claims more than the cap.

Threads. The C node runs an application method and `job.run`'s operations (every method 4 and up
except the data plane's 16–19) on a worker with a 512 KiB stack (`AVA1_MGMT_STACK`); every other RPC
uses the 256 KiB `AVA1_THREAD_STACK`. Some platforms give threads small stacks and fail hard on an
overflow, so a handler keeps its stack buffers small (no stack array of 16 KiB or more reachable from
a handler) and allocates large buffers on the heap. A handler runs on a worker, never on the
connection's reader, and does not read or write the connection itself: its reply is the buffer it
fills.

ps5upload's method table, with its typed bodies and per-method rules (paging, clamped log tails,
probe replies), is an example of an application profile: `protocol/ps5upload-ava1/PROFILE.md` and
`MGMT_METHODS.md` in the ps5upload repository.

7.4 RPC limits. A session has at most **8** requests in flight; the ninth answers `ERR_BUSY`
(earlier drafts said 4). A request stops counting before its reply is sent, so a client that has
read a reply can call again at once. A request body is at most **56 KiB** and a reply body at most **256 KiB**,
both enforced by the server (`RPC_REQUEST_MAX`, `RPC_REPLY_MAX`): a larger request answers
`ERR_PROTOCOL` with the cause `request exceeds the 56 KiB RPC cap` and the session continues; a
handler that returns more than 256 KiB is answered `ERR_INTERNAL` with the cause `reply exceeds the
256 KiB RPC cap` rather than clipped. The control connection's frame cap is 64 KiB while a session
is being set up; once the handshake is done the client accepts replies up to
`RPC_REPLY_MAX + RPC_FRAME_SLACK` (1 KiB for status, length, extension count and the AEAD tag). The
worst case per session on the C node is 9 × 256 KiB of reply buffers (heap, per call): 8 calls and the
reply being sent. The Rust node also queues replies the peer has not read, at most 64, until the link is
ended as stalled. A
method whose reply can exceed the cap takes `offset` and `limit` and sets `more`; no method may
return a larger body. A method whose payload is larger than one request or one reply (a file read or
written in pieces) is defined as a sequence of bounded calls, each within these caps.

Clients (informative). Because a ninth request is refused, a client should keep part of its 8 slots
for the calls that must never wait behind slow ones (`job.status`, `job.cancel`, a liveness call of
its own), and retry `ERR_BUSY` with a backoff instead of reporting it as a failure of the node.

7.5 Chunked and bounded filesystem calls. Moved out of this document: chunked file reads and writes
are application methods, defined by the application that serves them (the example profile named at
the end of §7.3 has them). The generic rule is the last sentence of the first paragraph of §7.4: a
method that moves more than one request or reply holds is a sequence of bounded calls.

## 8. Limits
A server accepts at most 64 connections, 24 from one source address (the C node; both can be configured), and 16
sessions (2 of them unconfirmed, §5); past any of these it sends
`Error(ERR_BUSY)` and closes. The accept loop never stops on an accept error.

Job admission is bounded as well: a receiver has at most 32 jobs open (the C node's job table;
the Rust node counts per session). A `JobOpen` past it is answered `JobOpenAck{ERR_BUSY}`
and a `Resume` `JobMap{ERR_BUSY}`; the session and the admitted jobs are untouched and the
sender retries.

One session per device: when a client completes a handshake (message 3 proves its
key) while that key still has a session, the older session ends at once — its
control connection and lanes are closed and their per-address counts given back
before the new session's limits are checked. A client reconnecting after its link
died silently is therefore never refused for its own dead connections.

The key is the identity, not the process: two clients (two processes, two computers, a
desktop program and a container) that share one identity file are one device to the
node, and each new handshake ends the other's session and its jobs' lanes. They keep
evicting each other, and each sees its session end for no visible reason. Every client
therefore needs its own identity (its own data directory). A client can recognise the
condition but not prove it: the session simply ends. A client should warn, naming this
cause, when a node's session ends on its own repeatedly (for example 3 times within 120 s,
at most once per window per node).

## 9. Data lanes
A client opens lane n (1..=8) by connecting and sending, unsealed,
`Join{session_id, lane_id, client_nonce, tag}` with a fresh random client_nonce
and the Join tag of §4.5. The server refuses (`Error(ERR_BAD_JOIN)`) an unknown
session, a lane id outside 1..=8, a wrong tag, or a client_nonce it has seen in
this session's last 64 joins; and `ERR_NOT_PAIRED` while the session is not
paired. Otherwise it draws a fresh random server_nonce and sends, unsealed,
`JoinAck{lane_id, server_nonce, tag}` (JoinAck tag, §4.5); the client checks the
tag. Both sides then seal everything after with lane_key(c2s|s2c, n, client_nonce,
server_nonce) (§4.3), counters from 0. The client sends a sealed Ping on the lane
as soon as it has checked the JoinAck. A join of a lane id that is still live
supersedes the older connection, but only once the new connection's first sealed
frame has opened under the new lane key (within the handshake timeout): a replayed
Join cannot prove the key and leaves the live lane alone. Lanes end with their
session.
A lane carries heartbeats and, on a node with `CAP_DATA_PLANE`, the lane data frames `Chunk`
and `Bundle` (§12) and `Error`; any other frame without the IGNORABLE flag is answered
`Error(ERR_PROTOCOL)` and closes the lane.

Lane sockets (informative): both ends ask for 4 MiB `SO_RCVBUF` and `SO_SNDBUF` on every lane, the
client before it connects and the node on accept, before the first read, and take whatever the
kernel grants. A lane thread that is busy opening a 15 MiB frame for 10-20 ms then does not close
the sender's TCP window. A receiver may keep a small pool of frame buffers for chunks whose size is a class (1, 4, 8, 15 or 16 MiB; every other size is allocated exactly, so memory in use never exceeds what the credit window counted, and idle pooled memory never exceeds the admit budget) so a lane does not allocate and fault in a fresh 15 MiB block per frame; this is not visible on the wire.

## 10. Version 1 scope
Version 1 is what this document specifies; the sections below say what that is and what it is
not. Unknown frame types on a control connection are a protocol error; new frame types require a
version bump or a negotiated `caps` bit.

In version 1:
- Session layer (§1–§9): framing, codecs, keys, handshake, pairing, the trust slot and launch
  token, heartbeats, RPC `node.info` (and `pairing.open`, `crypto.bench`), and the RPC
  machinery application methods use (§7.3, §7.4).
- Data plane (§11–§17): jobs and manifests, chunks and bundles on lanes, credit, verification
  groups and outboards, journals, resume, staging, apply, durable-by-log and the governor;
  uploads and downloads in both directions (whatever the sender reads from: folders, single
  files, file lists, archives read as sources, network shares), node-local copy and move, and a
  transfer between two nodes either through a client relay (the client downloads from one node
  while it uploads to the other, with a bounded in-memory hand-off) or directly (§18); the data
  RPCs `job.copy`, `job.status`, `job.cancel` and `disk.calibrate`, and the long operations of
  `job.run` (§7.1.1).

Not in version 1, each with its reason:
- A standing trust between two nodes: §18 admits one node to another for one job by ticket,
  introduced by a client paired with both; nodes never pair with each other.
- Sharing between two clients: the Rust `host::FolderHost` exists as the receiving half; the
  sharing policy and the feature are deferred.
- Zstd bundles and small-file deduplication: ruled out of version 1.
- Full re-verification of durable groups on resume: §13.4 re-hashes only the last durable
  batch of each partial file and trusts older groups to the journal.
- Sources of unknown length: every file's size must be known when the manifest is built.
- Auto-tuning of the small/large cutoff (the design's 64 KiB–4 MiB range): the cutoff
  is the protocol constant `LARGE_CUTOFF`, §12.2.
- Resuming a Deflate zip download: a deflate stream cannot be continued, so the optional
  Deflate archive restarts with a fresh job per attempt (progress stays monotonic) and says
  so. The default archive is Stored and does resume (below).
- Resuming a download whose remote manifest changed: the client restarts that job.

### 10.1 Zip downloads resume

(Informative: a receiver-side sink built on the Rust `Sink` trait, not a wire rule.) A download
into a `.zip` writes Stored (uncompressed) entries and resumes mid-entry on a
reconnect, within one client run (the job id is reused, as for a download to a folder). No
wire change and no journal record: the receiver is `JF_ORDERED` and its journal already holds the
durable files and the durable prefix of the file in flight.

- Layout: every entry is `local header ‖ data ‖ data descriptor` (zip64 throughout), in manifest
  order, then the empty files, then the central directory and the zip64 end records. Because the
  manifest carries every size, entry `i` starts at the sum of the entries before it: offsets are
  recomputed on resume, never recorded.
- Resume: after the §13.4 re-check and before the map is sent, the receiver passes the journal's
  state (finished files, partial prefix) to the sink (`Sink::position`). The sink verifies each
  finished entry's header and data descriptor (the descriptor holds the CRC-32), rebuilds the
  in-flight entry's CRC-32 by reading its durable bytes back, truncates the archive to
  `data offset + durable bytes` and continues. The sender, told by the map, sends the rest.
- The sink's fsync runs inside the receiver's batch (data sync, journal append, Durable), so the
  journal is never ahead of the archive. A sink that cannot honour the journal (a missing or
  altered archive) makes the receiver drop the journal and start the job over.
- A file the receiver asks to have sent again (a verify mismatch) still restarts the archive.
- Deflate remains available as an option; it cannot resume.


## 11. Jobs and manifest

11.1 Every transfer is a job with a 16-byte `job_id`, chosen by the node that opens it
(a client may reuse an identifier of its own, such as a transfer id it already shows). A job is bound to the static key of the peer
that opened it; only that key may resume or cancel it. Every data-plane message
(types 0x20–0x3F) has `job_id` as its first field, so a router reads it from body[0..16].

11.2 Paths in a manifest are relative to the job root: UTF-8, '/'-separated, at most
1024 bytes, no empty, "." or ".." component, no NUL, no leading '/'. A receiver refuses
a manifest with any other path (`ERR_PATH`) before touching the filesystem. Paths are unique; a receiver
refuses names its drive takes for one (`Foo` and `foo` where case folds, `é` and `e` + accent on some drives): both would be
written to one file. Only the drive knows, so it is asked: names that could be one are made in an empty folder
(`.ava1-names-…`) beside the destination, which is then removed.

11.3 Opening (`kind` as seen by the node that receives `JobOpen`):
- `JOB_UPLOAD`: opener → `JobOpen`; receiver → `JobOpenAck{credit, staged}`; opener →
  `ManifestPage`* → `ManifestEnd`; receiver → `JobMap`; then data.
- `JOB_DOWNLOAD`: opener → `JobOpen{root = source, ext credit}`; the other node becomes
  the sender: `JobOpenAck`, `ManifestPage`* → `ManifestEnd`; opener → `JobMap`; then data.
- `JOB_COPY` runs on one node (`job.copy` RPC, §7).
`JobOpen.run` (ext) is a number the opener gives this attempt, and the `JobOpenAck` repeats it: a job that was
stopped and is opened again at once may still get the answer to its first open, which its opener can then tell from the
one it waits for. An answer without it comes from a peer that predates it and counts as it is. Its upper 16 bits are the same for
all attempts of one start of the opener's program and random otherwise (§12.10; 0 up to 1.0.36).
Entries are numbered 0.. in manifest order (`file_id`); directories are entries with
`kind = ENTRY_DIR`. `manifest_hash` = BLAKE3 over, for every entry in order,
`u32le(len) ‖ encoding of the entry without its ext`.

11.4 Policies: `replace` (send everything not in the map), `skip-existing` (the receiver
marks a file done when a file of the same size and mtime seconds exists), `verify` (the
sender puts each file's root in `ext root`; the receiver marks a file done when an
existing file of the same size hashes to it).

A sender that wants "skip files the receiver already has" picks the policy from its source:
when every file reports a real mtime (local disk; SMB, FTP and SFTP servers) it uses
`skip-existing`; when any file's mtime is unknown (`mtime = 0` in the manifest — a backend
that reports none) it uses `verify` for the whole job, computing each file's root before
the manifest is sent. `verify` costs one read of the source plus a hash of each existing
receiver file of the right size, but is correct without an mtime; the sender never guesses
an mtime. A client's "safe" resume mode should always use `verify`. The known weakness of
`skip-existing`: a file whose content changed but whose size and mtime did not is skipped.
A directory's mtime is the source's own (0 when unknown) and is ignored by both policies.

`verify` compares when a job starts. A resume of the same manifest keeps the files the job has finished: a
source without mtimes that may have changed since is resumed with `JF_REVERIFY` (§11.5), which has them
hashed again. A sender that keeps group hashes between runs keeps with them the root they belong to, and
drops them when the manifest names another. A file or folder that is deleted while the source is listed is not in the
list. A source file that grows while the job runs is sent at its listed size, its first bytes as they are when read; one
that shrinks or goes away fails the job, and the cause names the file.

11.5 A `JobOpen` for a job the receiver already knows is a resume: the receiver matches
the new manifest against its stored one by path, keeps the progress of entries whose
size and mtime are unchanged, and restarts the others (never splicing old and new bytes).
With `JF_REVERIFY` (an upload under `POLICY_VERIFY` only; else `ERR_PROTOCOL`) the mtime is
not compared: an entry keeps its progress when its kind and size are unchanged. A file that was not
done keeps its durable ranges, whose bytes the commit then checks against the sender's root (§13.3:
a mismatch resets the file and asks for it again, so old and new bytes never land spliced). A file
that was done stays on the drive but counts as done only once the receiver has hashed it to the new
manifest's `ext root` before it answers the map (staged or not, since the files are the job's own);
one that does not match is sent again. `JF_REVERIFY` is a request for this attempt, like
`JF_READBACK`: it is not part of the job's identity and is not journaled.
`Resume{job_id, manifest_hash}` is the fast path when the sender still holds the same
manifest: the receiver answers `JobMap`, or `JobMap{status = ERR_UNKNOWN_JOB}` and the
sender falls back to `JobOpen`. A map larger than one control frame is sent as several
`JobMap` pages; `last = 1` marks the final one. `Durable` is never paged: each is complete.
A map names only what the manifest has: each done file once, by its id (`FileRun`s that do not
overlap), and for a file not done, durable ranges inside it that start on group boundaries (so no
more ranges than the file has groups); a `Durable` names each of its files once. A sender ends the
job with `ERR_PROTOCOL` on a map or `Durable` that names more, before it stores any of it.
A `JobOpen` begins the job anew also when its last run has not ended at the receiver (its sender dropped it, or
cancelled it a moment ago, on this session or another): that run ends, and the new one goes on once it has let go of the
files (the C node waits up to 3 s for that, then answers `ERR_BUSY`).
A staged folder that ended with `ERR_EXISTS` has all its files: a later `JobOpen` puts it in its place when that is free
again, and is refused with `ERR_EXISTS`, before any file is sent, as long as it is not.
A job whose drive is not connected is answered `ERR_IO`, never taken for one whose files are gone.
Clients reopen with `JobOpen` after any interruption; `Resume` is optional for senders that
keep their manifest and credit state. A receiver answers `Resume` with the `JobMap` of a parked job
of the same peer key whose stored manifest has that hash, else `JobMap{status = ERR_UNKNOWN_JOB}` —
never silence.
The final `JobMap` page may carry the extension `held`: the bytes the receiver's drive already
holds for the job's unfinished large files (the allocated blocks of their part files, at most
each file's size; a part file is preallocated whole, so its undurable tail is on the drive
already). It is advisory and only ever a credit: a sender that checks free space before
sending subtracts it, with the files in place and the durable ranges, from what the job still
needs. Absent means none is claimed, and a sender never credits more than the receiver said.
Credit restarts after any interruption and nothing outstanding carries across a reconnect: the
grant in a `JobOpenAck` is an absolute number that sets the sender's window (a `Credit` that
arrives later adds to it), and a `Resume` restarts the window the same way — the receiver resets
the job's outstanding-credit count to its current grant and re-sends that grant as `Credit`. (Conformance: the C receiver sends the grant minus what the job still holds, the Rust receiver its full
grant; the sender's window is exactly that number either way. Tests: `crates/ava1-ctest/tests/wire_upload.rs`
`a_resume_after_a_dropped_session_sends_credit_and_the_job_completes`, and the Rust Resume test.)

11.6 Staging: when the job root does not exist, the receiver writes the whole tree under
`<root>.ava-part/` and, after the last file, renames it to `<root>` (same parent, `st_dev`
checked; a device that cannot be read is refused with `ERR_IO`, never taken as the same). When the root exists, files are written in place; large files through
`<name>.ava-part` and a same-directory rename. `JF_SINGLE_FILE` writes `<root>.ava-part`. So a
merge refuses, with `ERR_PATH`, a manifest that names both a file `P` and `P.ava-part` (in any letter
case: a drive may fold it), since the two would share one name; it refuses it before the manifest is
stored or journaled. A staged job, which writes each file under its own name, takes it. A staging
receiver takes `<root>` with `mkdir` before it journals the job (an existing `<root>` then
refuses it, `ERR_EXISTS`) and records that in `JnlOpen.staged` bit 1, so on resume the empty
`<root>` is its own; the final rename replaces only that empty folder (not empty: `ERR_EXISTS`).
A new staged job finds nothing in `<root>.ava-part`: the C node removes what a job nobody has a journal of
left there, since the rename would deliver it. When an unfinished upload's journal still names that
`.ava-part` (somebody deleted its empty `<root>`), a new job there is answered `ERR_BUSY` and touches nothing. The
same holds while an upload's files are still being closed, and when a journal cannot be read at that moment (it is
open elsewhere, or no descriptor is left): not knowing is not "nobody". A refused `job.copy` says why in words in its answer's body, like a refused
`JobOpen` in its `message`. The Rust receiver leaves it to its embedder (`Sink::discard_staged`).
Removing a staged tree never follows a symbolic link and never enters another file system mounted in it.

11.7 Limits and lifetime. A node lists at most 32 jobs; past that, or when it has no buffer budget
left for another job (§12.4), a `JobOpen` is answered `ERR_BUSY`. A manifest has at most 4,000,000
entries (a receiver refuses growth past that), and its pages are sized to fit a control frame (the
C node writes at most 60 KiB per page). At most one running job writes a destination: a `JobOpen`
or `job.copy` whose root is, or lies inside or around, the root of another job that has not ended
(and, for a move, its source) is answered `ERR_BUSY`; parked jobs count, because they can resume.
When a session ends its jobs are parked, not ended: they stay listed, detached, for 10 minutes
and then leave the table; their journal stays on disk (§14.3), so a later `JobOpen` resumes them.
A finished upload or download leaves the table 10 s after it ended (the C node: `ended_ms`; its `JobDone` went out or came in), whether
or not its session goes on: a session runs job after job, so the jobs it ended must not hold the table until it
ends. A `JobOpen` that finds the table full takes the slot of the ended upload or download (with nothing left
to settle) that ended longest ago instead of answering `ERR_BUSY` (a reopen of an upload replays its journal; a download starts over). A finished local job
(`job.copy`) stays listed for the full park age so `job.status` can still answer; a full table takes the slot of one whose
end was told, or that nobody asked about for 60 s, and `job.status` (or the same `job.copy` again) is then answered from
its journal when it ended well. Either peer ends a
job with `JobCancel{job_id, reason}`, where `reason` is the `ERR_*` code the ender wants reported
(`ERR_CANCELLED` for a user's cancel, `ERR_IO` or `ERR_VERIFY` when a sender's source fails); the
receiver then ends the job with that status in `JobDone` and keeps the journal. Only `ERR_CANCELLED` is the user's wish.
A receiver whose program let go of a run without an end to it (an error of its own, a time limit) says
`JobCancel{ERR_UNKNOWN_JOB}`, unless the other side has ended the job itself: to the sender that is the same as a lost
connection, and it keeps what it has for the next run (§12.10). A `job.cancel`
on a node ends the job behind its peer's back, so the node tells the session the job is
attached to before it stops it: `JobDone{ERR_CANCELLED}` for a job it receives, `JobCancel{ERR_CANCELLED}`
for one it sends (a send to another node is ended by its own session, §18.2). Still being opened, the job has no session yet:
then its `JobOpenAck` says `ERR_CANCELLED`. The `job.cancel` is answered at once, whatever the
job's threads still wait for. A `job.copy` or `c2c.send` is known by its id before it is a job, while its source is listed:
`job.status` answers `state` 0 (`current` = "listing the source") and `job.cancel` stops it. A sender whose
receiver says nothing at all about the job for 10 minutes on a live session (no `Status`, §16.9, nor
any other frame) sends `JobCancel{ERR_STALLED}` and fails the job; that also bounds the wait for the map.

11.8 Job flags (`JobOpen.flags`, `JobCopy.flags`, `JnlOpen.flags`). A receiver answers
`ERR_PROTOCOL` to a flag it does not know.

| flag | value | meaning |
|------|-------|---------|
| `JF_SINGLE_FILE` | 1 | the root is a file path and the manifest has one file entry; the part file is `<root>.ava-part` (§11.6). On `job.copy` the node derives it from the source, and passing it for a directory source is `ERR_PROTOCOL` |
| `JF_ORDERED` | 2 | the receiver consumes the files in manifest order (a download written into a zip, a relay); the sender then reads with one reader |
| `JF_UNSAFE_READ` | 4 | a sender may read outside the roots its read policy allows (system files); a client sets it only for a download its user marked unsafe |
| `JF_MOVE` | 8 | `job.copy`: delete each source file after its destination is durable (§12.6, §15.5) |
| `JF_OVERWRITE` | 16 | `job.copy`: replace destination files that already exist; unset, an existing destination root is refused with `ERR_EXISTS`. Not valid on `JobOpen` |
| `JF_READBACK` | 32 | upload `JobOpen` and `job.copy`: the receiver reads each large file back from its drive before it commits it (§13.5). A request for this attempt, not part of the job: a resume or a re-issued copy may turn it on or off, the receiver compares and journals the other flags only, and the latest `JobOpen` decides. Sent only to a node that advertises `CAP_READBACK` |
| `JF_REVERIFY` | 64 | upload `JobOpen` under `POLICY_VERIFY`: a resume keeps a stored file's progress by path and size whatever its mtime, and a finished file only when it hashes to the new root (§11.5). A request for this attempt like `JF_READBACK`, not part of the job's identity. Sent only to a node that advertises `CAP_JOB_RECOVERY` |

11.9 Messages. All are data-plane messages (§11.1). "Sender" and "receiver" are the roles of the two
peers for the job (§11.3), not who opened it.

| type | message | direction | where |
|------|---------|-----------|-------|
| 0x20 | `JobOpen` | opener → peer | control |
| 0x21 | `JobOpenAck{status, credit, staged, workers}` | answerer → opener | control |
| 0x22, 0x23 | `ManifestPage`, `ManifestEnd{files, bytes, manifest_hash}` | sender → receiver | control |
| 0x24 | `JobMap` | receiver → sender | control |
| 0x25 | `Resume` | sender → receiver | control |
| 0x26, 0x27 | `Chunk`, `Bundle` | sender → receiver | a lane |
| 0x28 | `Received{lane, seq}` | receiver → sender | control |
| 0x29 | `Credit` | receiver → sender | control |
| 0x2A | `Durable` | receiver → sender | control |
| 0x2B | `FileRoot` | sender → receiver | control |
| 0x2C | `FileRetry{file_id, reason}`, ext `offset`, `len` | receiver → sender | control |
| 0x2D | `Status` | receiver → sender (IGNORABLE) | control |
| 0x2E | `JobDone{status, files, bytes}` | receiver → sender | control |
| 0x2F | `JobCancel` | either | control |
| 0x30 | `SkipProgress{bytes_skipped}` | sender → receiver | control |
| 0x31 | `SourceChanged{file_id}` | sender → receiver | control |

`FileRetry.reason` is `RETRY_VERIFY` (1, the root did not match), `RETRY_IO` (2, the receiver lost
the part file or outboard) or `RETRY_CHANGED` (3, the record's length disagrees with the manifest).
What a `JF_ORDERED` receiver asks for goes before all that is queued, without waiting for room in the sender's queue: the
receiver holds everything that comes after it, and no frame behind it may use up the window first.
A sender queues a file at most once until it has re-read it: a repeated `FileRetry` for a file
still waiting is ignored, and a `file_id` past the manifest closes the session. With the extension
fields `offset` and `len` it asks for that range of a large file alone (§13.6).

## 12. Data frames and credit

12.1 `Chunk` and `Bundle` travel on lanes; everything else on the control connection.
The header `channel` of a lane data frame is the sender's per-job sequence number.

12.2 `Chunk.offset` is a multiple of 1 MiB (one verification group, §13); its length is
a multiple of 1 MiB unless the chunk ends the file. A file is a *large* file when its
size is at least `LARGE_CUTOFF` (256 KiB), a protocol constant both sides use (`JobOpen`
carries no cutoff); smaller files travel whole, as `BundleRecord`s. A receiver ends the job
with `ERR_PROTOCOL` on a `Chunk` for a small file or a `BundleRecord` for a large one. A piece is
never larger than the credit the receiver granted (§12.4): the sender caps a piece at the smaller of
the chunk size and a quarter of the granted window, floored to whole verification groups, and a grant below
one group fails the job loudly instead of stalling.

12.3 `Received{lane, seq}` is sent as soon as the receiver has a lane frame in memory,
before any disk work. A sender requeues, on any lane, the frames of a lane that closed
before they were `Received`. Applying a frame twice is harmless. A lane's death releases
window credit only for frames that provably never left the sender: frames the lane's writer
never dequeued (still queued when the writer is confirmed dead) are dropped and their bytes
returned to the window. A frame the writer may have put on the wire stays charged until the receiver accounts for it (its `Credit`
after the apply): released at once, the sender could spend the same window twice, and the receiver's
`ERR_CREDIT` (12.4) would close a healthy lane. But a frame that was lost with its lane is never accounted
for, since a receiver counts only frames it has whole. So a frame with no `Received` 20 s after its lane's
death, on a session that is still alive, counts as lost, and the sender takes its bytes back into the window.
Should its `Received` come after all, the bytes are charged again. Without this every lane that dies with data
on the wire makes the window smaller for the rest of the job, until nothing fits it.

A lane frame names its files by the list of its run, and a job may be opened again on a session whose lanes still
carry frames of the run before. `ManifestEnd.first_seq` (ext) is the sequence number the sender gives its next lane frame:
the receiver drops every earlier one, unacknowledged and uncounted (the number wraps, so earlier is the half of the
numbers before it). A sender that predates it says nothing, and its frames are taken as they come.

A `JobOpen` whose session has ended by the time the receiver comes to it changes nothing: the same device's next
session may have opened the job since, and taking the job over for the dead one would lose the manifest the new one
sent.

12.4 Credit: `JobOpenAck.credit` (uploads) or `JobOpen.ext credit` (downloads) is the
number of lane-frame body bytes the sender may have outstanding — the window counts the whole
body, so a `Chunk` costs its data plus 34 bytes of framing (and, with `cvs` (§13.6), 10 bytes and 32 per
group more); `Credit{bytes}` returns space as the
receiver frees buffers. A version 1 receiver grants 64 MiB, and never less than 8 MiB; a sender may
use less window than it is granted (the C sender uses at most 64 MiB: what it has in flight stays in
memory until its `Received`), never more. A node whose
global buffer budget cannot cover 8 MiB refuses the job with `ERR_BUSY`. A receiver that sees a
lane frame exceed the credit still outstanding sends a sealed `Error{ERR_CREDIT}` on the offending
lane and closes that lane only: the session, the job and its other lanes go on. Nothing of the frame is
buffered or acknowledged, and the sender observes ERR_CREDIT on that lane; it requeues the frames the
lane never had `Received`, as for any dead lane (§12.3). A sender never sends a piece larger than the credit already granted: pieces are sized at
read time to fit the window (whole verification groups, one group minimum; a file's final piece keeps
the whole-file rule), and a window that cannot hold one group — or whose smallest queued frame fits
no lane for 10 s with nothing sent, received or credited — ends the job (`ERR_PROTOCOL`) instead of
stalling. The 10 s applies while the receiver holds no window bytes (a window that can never fit the
frame). While it still holds some — a drive in a long flush has not yet returned its `Credit` — the
receiver is slow, not dead, and the sender waits (a dead one is caught by §6 liveness), failing only
after 10 minutes without progress. A lane's death does not refund window credit that the receiver has not accounted for at once
(§12.3): its un-received frames are requeued with their bytes still charged, and the charge is released
when the receiver accounts for them (its `Credit` after the apply), when they count as lost, or when the job ends.

12.5 Per lane, the sender keeps at most `max(chunk size, lane rate × 2 s)` bytes sent
and not yet `Received`.

12.6 `Durable{files, ranges}` follows the order: data synced → journal appended and
synced → `Durable`. What "data synced" means for a small file is the receiver's choice, but what
the journal proves is not: a file reported durable can be reproduced by the receiver alone, either
because its bytes and name are on stable storage in place, or (durable-by-log, §15.7) because a
log record that holds them is, and a durable journal record names it. `JobDone` follows the last durable commit (and the staging rename).
A failure after every byte is durable (`ERR_EXISTS`, `ERR_CROSS_DEVICE` on the final
rename) is reported in `JobDone` and never causes a resend. A rename is durable only once its
directory is synced: the receiver fsyncs the parent directory after every commit or staging
rename, before it journals that commit. Likewise for new names: before a batch is journaled, every directory
that gained a file in it is synced once, after the file data. Where fsync does not reach stable
storage (macOS), a receiver flushes the drive's cache once per batch after the per-file fsyncs.

12.7 Download pipeline (the Rust receiver, informative; §12.6 is what binds). The pipeline is
tuned so a download is bound by the wire, not by the receiver: (a) a job with nothing to resume sends
its (empty) `JobMap` before the journal and the destination folders are made durable, so the sender's
turnaround to its first data frame overlaps that setup; (b) the files of one `Bundle` are root-checked
and written on a blocking task of their own, several bundles at once, while the receiver goes on
draining the inbox; a bundle's `Credit` is returned when its files are written, not when its frame
arrived; (c) the sync batch is due every 250 ms and at once when every file of the job has been
written (waiting for the next tick there only adds latency); (d) what a batch or a sweep makes durable, it syncs eight
files at a time, since a drive takes many syncs in one go and one after the other each waits for the one before. None of this weakens §12.6: a file is
reported durable, and `JobDone` sent, only after its data, its names and its journal record are
synced. A sender starts its reader and writers when the map arrives, not at the next 25 ms tick, and
its walk stats each path once (`lstat`; `stat` only for a symlink).

A transient `fsync` error does not fail the job at once. A receiver retries a failed `fsync` (file
data, directory, journal append, final commit sync) up to four more times, waiting 20, 60, 200 and
600 ms, when the error is one a drive can recover from: `EINTR`, `EAGAIN`, `EBUSY`, `ETIMEDOUT`,
`ENOENT`, `ENXIO`, `ENODEV`, also in a platform's own encoding of them where its system calls
return one (one platform the C node runs on reports a USB drive's hiccup as `0x80020002`, its
`0x8002xxxx` form of `ENOENT`). `EIO` is never retried: it is the kernel saying the data did not reach the
drive, and an fsync that "succeeds" afterwards proves nothing (the kernel may have dropped the dirty
pages that failed). A retry that finally succeeds is not trusted alone either: the receiver reads
back what that fsync covered — each small file is re-read and its BLAKE3 compared with the root it
arrived with, each large-file range of the batch is re-read and its group chaining values compared
with the outboard's — and a mismatch ends the job with `ERR_IO` before anything is journaled or
acknowledged. Nothing is acknowledged while a retry is pending; every retry is logged
(`[ava1] fsync failed (errno 0x80020002), retry 1 of 4`). Exhausted retries end the job with
`ERR_IO` ("fsync failed"), as before.

The node-local copy and move (§15.5) use the same standard in memory: a copy is a receiver job
fed by an in-process reader, with no read-back of the destination; a move deletes a source file only
after every destination group of that file is verified in memory, the file and its directory are
fsynced and the destination's `Done` is journaled; a copy that fails deletes nothing.

12.8 Progress watchdog. A Ping is a byte, so §6 cannot see a sender that heartbeats
while its data pump is wedged (a source read stuck on a network share): such a job would stay open
with no byte of file data moving. A receiver therefore ends a job that has made no progress for
the progress deadline while the sender still owes bytes: a file is neither written nor in a sync
batch, the receiver has nothing of its own in flight, and the sender is attached. Progress is a
lane data frame admitted, more bytes of one that is still arriving (over a slow link one chunk can take longer than the
deadline; whose it is shows only at its end, so after 16 whole frames of other jobs in a row it no longer counts), a `FileRoot`, a finished bundle write, or a sync batch that made
something durable. The deadline is 3 x `dead_after` (36 s at the default 12 s); a job that resumed
whose journal held finished or partial files when it opened (decided once, at open, or at a reattach that finds durable work) gets 15 minutes,
since its sender may hash or skip what is durable for a long time without producing a frame. The clock runs only while the sender is attached
(a lane is up on the Rust receiver, which gives up after 10 minutes with none; a session on the C node), and any finished sync batch that had work counts as progress. A slow drive never counts: any queued or running write, or a
running sync batch, holds the clock. The Rust receiver sends `JobCancel{reason: ERR_STALLED}`
and fails the job (a client's session retry resumes it); the C node ends it with `JobDone`
status `ERR_STALLED` and keeps the journal, as for every failure on its side. The sender
observes the code like any receiver-ended job and may resume.

`SkipProgress{job_id, bytes_skipped}` (0x30) is job-scoped liveness. A sender that reads past
data the receiver already holds (a solid archive decoded from its start on resume, §17.2, or the
durable stretches of a partly held large file) sends no data frame while it does; it sends a
`SkipProgress` at least every 10 s instead (the Rust sender: every 5 s while its skip counter moves).
`bytes_skipped` is the running total the sender has read past for this job (informational). A
receiver counts it as progress for that job, only from the session the job is attached to, and
answers nothing. Receivers that predate it ignore it as an unknown data-plane type.

12.9 A source that changes. The roots prove that the receiver has what the sender read, not that the
sender read one version of the file. A sender that can ask an open file for its size and last write
compares them before and after it reads the file. A small file that was written to meanwhile is read
again (both senders: up to four reads), so what is sent is one version. For a large file, or a small one
that never holds still, it sends `SourceChanged{job_id, file_id}` (0x31) before the file's `FileRoot`
(a small file's: before its `Bundle` is queued) and goes on. A resumed large file counts as changed too
when its last write is not the manifest's, since its durable start was read from the older version.
`SourceChanged` is a warning for the application: the receiver takes the file as it comes, answers
nothing, and the job ends as it would without it (a log file that is always written to must not fail a
folder). A `FileRetry` or a new start of the file voids it. It is best effort: a write that leaves size and time as they were
(within a filesystem's time step, 2 s on exFAT) is not seen. Receivers that predate it ignore it as
an unknown data-plane type. The Rust side lists the files in `Progress::changed_files`; the C sender also logs them
(`source-changed`), for its on-device copies too.

12.10 A link that is cut all the time (informative; nothing on the wire). A session must get something new through,
however short it is, or a transfer starts the same work over and over. A sender therefore begins every session with
a few chunks of one group (8 in both implementations), and it does not read again for a file's root what an earlier
session has read: it keeps the hashes of the groups, in a file (`SendOptions::persist`) or in memory (at most 8 files
and 8 MiB of hashes), and uses them as long as the file has the same size and time of last write (in memory also the same
number and time of last change, which nobody can set back, where the drive has them). A file without any date (a save of the
Switch) is believed after a look at eight of its blocks, and the C sender reads what it only believed once more before it sends the
root; cut off in that twice, it leaves it at the look. A wrong one is
found by the receiver, which compares the root (§13.4) and asks for the file again.
Small files wait for a full bundle for 250 ms at most in the C sender (the Rust sender never waits for one).
Nor does it list a big folder again for each session: the C sender goes on with the listing of a download when its
session ends, for 20 s, or longer when a session of the same device, job and source asks for it again. A listing
that took 1 s or more is kept for 60 s, but only to go on after a lost connection: a new run under the same job id
must see what is new. So it is forgotten when the job is done, cancelled (`JobCancel{ERR_CANCELLED}`; another reason is
a lost connection, §11.7) or fails, and when the receiver has every file
for good (the last JobDone may be what got lost); and it is not used while the job's last session still lives, nor by a
session that comes more than 10 s after that one ended, or 2 s when every file had been received, nor by an open
whose `run` has other upper 16 bits: the program was started again, and may have missed what is new. Another job always lists the folder itself.

## 13. Verification

13.1 A file's root is its standard BLAKE3 hash. Files are hashed in groups of 1 MiB
(`GROUP_SHIFT` = 20): group i covers bytes [i·2^20, (i+1)·2^20). For a file of two or more
groups, each group's chaining value (BLAKE3 `finalize_non_root` of that subtree) is
computed where its bytes are, and the root is merged from the group CVs along BLAKE3's
tree (left subtree = the largest power of two of groups strictly less than the count);
every merge is a non-root parent compression except the last, whose compression carries
BLAKE3's ROOT flag. A file of zero or one group: root = BLAKE3(bytes).

13.2 Senders compute the root while reading. Small files carry it in their
`BundleRecord`; large files send `FileRoot` once their last group is read (or, on a
resume, once all group CVs are known from the sender's outboard).

13.3 Receivers compute each group's CV from the bytes they write and store it in an
outboard (32 bytes per group, in the job directory). At commit the root merged from the
outboard must equal the sender's root; otherwise the file is reset and `FileRetry` sent. A chunk that
carries what its sender hashed is compared before that, block by block (§13.6). A file whose root does
not match 3 times ends the job with `ERR_VERIFY`; the count goes on over the job's reconnects.

13.4 Resume verification: before answering a resumed job's map, the receiver re-hashes the groups
of each partial file that its last durable batch covers and compares them with the outboard; a
mismatch drops those ranges from the map. The C node re-hashes only that batch and trusts older
durable groups to the journal — version 1 never requires re-verifying every durable group of a
partial file. A receiver may check more: the Rust receiver re-hashes every durable group of
every partial file and resets a file on any mismatch, except those that the same run of the program has written or
checked before, as long as nobody else has written to the file since (its times and size are those of the run's own
last write; on a drive with coarse times, up to 2 s on exFAT, a change right after it is not seen): read again at every reconnect, a large file would never get on (§12.10). The verify policy re-hashes whole files.
A finished file whose path no longer exists (someone deleted it since) is not in the map either, also when
the job had ended: the receiver looks for each one, and the sender sends the missing ones again. A path that
exists counts whatever it holds, since a finished file is its owner's to change. (A staged tree is the job's alone
until its rename: there a receiver may also ask again for a finished file of the wrong size, as the Rust one does.) When the job was staged and
its tree is already at `<root>`, the receiver goes on there as in a merge and journals an Open that is not
staged; a changed manifest for such a job (§11.5) is taken up the same way. So is a job whose progress cannot be
used (its manifest is unreadable, or is not the one the journal names: a stop between the two writes) when its journal
says it held `<root>` and the tree has reached it. When the tree has not, the job stages afresh, and what earlier runs
left in `<root>.ava-part` is removed first.

13.5 Read-back (`JF_READBACK`). Every check above hashes the bytes as they arrived, so a write that
landed wrong on the drive (a short or misplaced write, a filesystem or drive fault, another process
writing the file) commits unnoticed. With `JF_READBACK` the receiver reads every group of a large file
back from the drive and compares its CV with the outboard's before the file is committed (a file of one
group is already hashed from the drive at commit). A group is read back only once it is durable: the
sync batch that wrote it has fsynced the part file and the outboard and journaled the range. It may be
read then, while the rest of the file still arrives, in any order; the groups a resumed job holds durable
from before (its journal's ranges) may be read the same way once the job's map is answered. A receiver may
also count as read back what an earlier run of the job in the same process read back, of ranges still durable by
the journal, when the part file and the outboard have not changed since (the C node keeps it in memory with each
file's device, inode, size and modify and change times, and forgets it all when its data layer stops): a Stop
and a resume then do not read the first run's bytes again. Nothing is carried across a restart. The commit,
once every byte is durable and the outboard's root equals the sender's root, reads back the groups that
were not (the last batch's and those the early reads had no time for). A group
written again after it was read back (a duplicate chunk) is read back again once that write is durable,
so each group is read back once after it was last made durable. A mismatch found while the file arrives
is acted on at the commit, not before (the sender is still sending the file). A mismatch resets the file
and sends `FileRetry{RETRY_VERIFY}`, so the sender sends the whole file again; the receiver logs it.
After 3 mismatches of one file in a job the job ends with `ERR_VERIFY` (journal kept). A `job.copy` has
no sender to resend: there the first mismatch ends the copy with `ERR_VERIFY` ("a copied file did not
verify", as any copy retry does) and a re-issued copy goes on from its journal. A read that fails ends the
job with `ERR_IO`. The early reads run on a few threads of the receiver's own, apart from the ones that
write the data, and read no more than the batches have made durable; while the data waits for a writer
the C node keeps one early read in flight. A receiver whose early reads fall behind the writes may hold back
the credit it frees (§12) until they catch up, so the data waits for the read-back instead of the read-back
running alone after the last byte: the C node does so past 1 GiB of durable bytes not yet read back, down to
half that, never for longer than 8 s at a time, and lets go of a hold during which no read finishes for 5 s.
That decides only when the sender may send more, never what is read back. Or it may leave a file whose early
reads fall behind to its commit, and the job's later ones too: the writes then have the drive to themselves, the
reads after them as well, and nothing waits. The C node does that by default since 1.0.18 (`rb_defer`, ava1_tune.h;
0 holds the credit instead). The commit's reads run on its worker, before the rename, and a
big remainder may be read on several threads; they should take the next stretch in turn, so their reads stay
together on the drive: readers far apart in one file read a console's M.2 several times slower. What the read-back proves is what the drive held
once each group was durable: a byte that changes after its group was read back, while later groups still
arrive, is not found (no more than one that changes after the commit). Read right after its batch, a
group is still in the page cache, and a read answered from memory proves nothing about the drive: a
receiver should read past the cache. The C node drops each range's cached pages first (they are clean:
`posix_fadvise(POSIX_FADV_DONTNEED)`, and on FreeBSD, where that only deactivates the pages, also
`msync(MS_INVALIDATE)` over a mapping of the range) and reads through an `O_DIRECT` descriptor where the
filesystem allows one; it logs which, once per job. Where neither is possible the read goes through the
cache, and what it proves is what any later reader of the file will get. While the job runs, the C node's
`Status` carries ext `readback_left`: the bytes of its unfinished large files (those it has opened) not read
back yet, so a sender can show the read-back after the last byte, which on a large file takes minutes, as
progress. It is absent from a job without the flag and from a receiver that does not send it; a sender must not
rely on it. Small files are out of its scope (their roots are checked from the
log record or the file when they are recovered, §15.7).

13.6 Damaged blocks. Bytes can change after the sender hashed them and before the receiver does: in a
faulty memory module, a network card, a driver. The session's encryption does not notice what changed
before it. Found by the root alone, at the commit, one wrong bit costs the whole file, however large.
So a sender that can read a range of its source again says in each `Chunk` what it hashed each group to
when it read it (ext `cvs`: 32 bytes per group in order; the group's chaining value, or, for a file of one
group, its root). A sender that cannot (a relay, a sequential source, §17) leaves `cvs` out, and its files
are checked at the commit as in §13.3.

A receiver compares `cvs` with what it hashes the bytes to before it writes any of them. A `cvs` of
another length than 32 bytes per group ends the job with `ERR_PROTOCOL`. Groups that differ are not
written and not recorded: the receiver sends `FileRetry{RETRY_VERIFY}` with `offset` and `len`, the run of
damaged groups, and keeps the chunk's other groups. Their credit returns as for any frame. Groups that
are here already (a duplicate) are dropped without a request. It sends this only to a sender whose chunk
carried `cvs`: an older one would send the whole file again.

A receiver that is sent more than it asked for (the whole file again) takes what it lacks and drops the
rest as duplicates.

The sender answers by reading the range from its source, never from memory, and sends it as one or more
`Chunk`s with new `cvs`, before what it has queued (an ordered receiver holds everything after it). It
sends the file's `FileRoot` again once every group is hashed, since the first read of the range may have
been the wrong one, or the file was written to since; in that case `SourceChanged` (§12.9) goes first.
Unlike a request for the whole file, one for a range does not take back an earlier `SourceChanged`. A range that is not whole groups inside a large file of the manifest, or is longer than
16 MiB (what a chunk can carry), or only one of the two fields, is a protocol error.

After such a request the root at hand may be an old one: when every byte is durable and the root does not
match, the receiver waits up to 30 s for the next `FileRoot` before it resets the file as in §13.3. Only a
root of the session at hand starts a file over: one of an earlier session, or from the journal, may finish the
file, and is dropped when it does not match, since the sender sends the root of every unfinished file anew.

A block that arrives damaged 8 times in a row ends the job with `ERR_VERIFY`; damage spread over a file
does not, whatever its amount. The receiver counts for as long as it keeps the job (the C node) or its
caller the job's progress (the Rust receiver), so sessions that drop do not start the count over; a
sender counts the same way. The job's message says that the data was damaged on the way; a later try of the
job starts its counts anew. Both sides log each block (the first 20 of a job, then one in a hundred) and
each file that starts over.

## 14. Journal and resume

14.1 The journal: `<job dir>/journal` = magic `AVA1JNL1` (8 bytes), then records
`u32le(len) ‖ u8 kind ‖ body ‖ u32le(crc32c(kind ‖ body))`, `len` = 1 + body length. Kinds:
1 `JnlOpen`, 2 `JnlBatch`, 3 `JnlReset`, 4 `JnlSnapshot`, 5 `JnlDone`, 6 `JnlSweep` (bodies are the
generated structs). Replay stops at the first record whose length runs past the file, whose CRC fails, or
that the visitor refuses; the file is truncated there before the next append. Every append is
followed by `fsync`. When the file passes 1 MiB it is compacted: `journal.tmp` =
magic + `JnlOpen` + `JnlSnapshot(current state)`, `fsync`, `rename` over `journal` (same
directory), `fsync` of the directory. `JnlOpen` carries the opener's static key in ext `owner` (§7.1.2); a
reader that does not know the extension skips it (§3). The job's manifest is stored once as `<job dir>/manifest`:
exactly the content of a `records(ManifestEntry)` field (written as `manifest.tmp` → `fsync` →
rename).

14.2 State: a `JnlBatch` marks files done (dropping their ranges), adds durable ranges and
records roots; `JnlReset` forgets one file; `JnlSnapshot` replaces the whole state; `JnlDone`
records the job's final status. A `JnlBatch` carrying the pack extension (§15.7) also marks its
files *unswept*; a `JnlSweep` clears that for the files it lists; a `JnlSnapshot` carries the
unswept files (`unswept`: the `FileRun` item stream) and the pack ranges that still hold them
(`segments`: the `PackRef` item stream, one per segment, spanning its unswept records). Replay's
unswept set is "done, minus swept". The map answered for a resume is the replayed state (done files;
durable ranges of the others), after the check in §13.4.

14.3 Location: a receiver keeps its job directories in a jobs directory the application chooses
(C: `ava1_data_cfg_t.jobs_dir`; a Rust client conventionally `<data dir>/ava/jobs/`). Each holds `journal`, `manifest` and one `<file_id>.ob` outboard
per large file, and `drive`: the mount point of the drive the job writes to (`/` when it has none of its
own; not on Windows; the C node puts a zero byte and the drive's size behind it, so that two drives in one port are not taken for one), which tells a drive that is away from a folder that was deleted. A node removes a directory 7 days after its last write (directory or journal mtime), on
start and then once a day, with the job's unfinished files: those first, and the directory only when they are gone. It waits
four times as long when the drive is away, or for a finished staged folder whose place was taken (§11.5). Nothing is
removed while another transfer uses the place, and the clean-up stops when the job itself is opened. A Rust client also sweeps its sender outboards (`<data dir>/ava/send`) and never
touches the directory of a job that is running in the process. A job whose session ended is parked for 10 minutes first (§11.7).

## 15. Apply (receivers)

15.1 Directories first: every directory entry of the manifest is created before any file data
is applied, and the directories a batch created are fsynced before that batch is journaled. One that is there
but was made or written to less than 10 minutes ago is synced into its parent like a new one: a run that was stopped
may have made it and not come to that. A
file whose parent is not a manifest entry still gets its parents created when it is opened.

15.2 Small files (a `BundleRecord` chunk): `open(O_WRONLY|O_CREAT|O_TRUNC|O_NOFOLLOW)` → write →
mode → mtime. In a folder that was there, a file that replaces one is written beside it (the C node:
`.ava1-<job>-<file id>`) and renamed over it, so a full drive or a stop leaves the old file or the new one, never half of
it. The descriptor stays open until a sync batch covers the file; a duplicate record
for a file that is already durable or already pending is dropped without truncating it. A
record whose length disagrees with the manifest is answered with `FileRetry` reason
`RETRY_CHANGED`, and one whose BLAKE3 disagrees with the root it carries with `RETRY_VERIFY`;
the record is not applied and the job continues.

A receiver may instead take the durable-by-log path of §15.7 for these records.

15.3 Large files: `pwrite` at the chunk's offset into the part file (preallocated when new),
group CVs into the outboard. Bytes are durable after a sync batch. When every byte is durable
and the root merged from the outboard equals the sender's `FileRoot`, the file commits: mode →
truncate to size → mtime → fsync → a same-device check (§12.6) → a rename in the same directory
→ an fsync of that directory. The part file of a single-file job is `<root>.ava-part`; in a
merge it is `<path>.ava-part` beside the final file; in a staged tree (§15.5) it is the file's
final relative path inside the staging tree, so the file's own commit renames nothing. A part file or
outboard that is missing at commit time is a reset (`FileRetry` `RETRY_IO`), never a new empty
file.

A receiver opens and preallocates a new part file (so that ENOSPC is found first, and so that a
sparse file cannot collapse the drive's write rate under dirty-buffer throttling) without
holding the job's lock, and runs a commit on a worker rather than on the thread that batches
fsyncs. Journal appends from several commits and a batch are serialised, so their records land in
some order; each is independent, since a commit's record names one file and only follows that
file's rename and directory fsync. A journal compaction waits until no commit is between its
rename and its record. Where a drive's fsync of a batch takes longer than the credit window
holds data at the intake rate measured between batches, a receiver may fsync each chunk right
after writing it (the batch fsync then finds little to flush); this changes no ordering.

15.4 Sync batches: every 250 ms, or after `batch_max` small files (tuned 16–512, starting 256:
halved when a batch takes over 1.5 s, doubled when under 0.5 s) or 64 MiB of large-file bytes, and at once when every byte
of the job has been written: nothing more will come that it could take along.
Data fsyncs run in parallel on the workers, then the new directories are fsynced (also in
parallel on the workers: each is an independent descriptor, and a directory is synced once per
batch however many files it gained), then the batch (`JnlBatch`) is appended and the durable
ranges are reported. A stop in the middle of a sync journals and acknowledges nothing.

(A logged batch, §15.7, replaces the small files' data and directory syncs with one fsync of the pack
log; the invariant below then applies to the sweep, which is where those directories are synced.)

The directory-sync invariant (the journal never runs ahead of a name): a `JnlBatch` naming a
file is appended only after every directory that gained an entry in that batch has returned from
`fsync`, and a prepare's new directories are likewise all synced before the map is sent. The
syncs are never deferred past the record; a crash with some of them still to do therefore leaves
no record naming those files, and the resumed job resends them. A receiver may run the syncs in
any order and on any threads, but not after the append.

15.5 Staging and merge: a new destination is staged — the tree is written to `<root>.ava-part`,
a sibling of the destination, while `<root>` itself is created as an empty lock folder; at the
end the finished tree is renamed over that empty folder (never over content). If the
destination appeared in the meantime the job ends `ERR_EXISTS` and the files stay in
`<root>.ava-part`. A job whose staged tree has lost a file by then must not end well: a receiver that finds
one missing ends it with `ERR_IO`, and a resume sends that file again (§13.4). Both receivers look at every
finished file right before the rename, the C node also when it commits a large file. A merge into an existing
folder refuses a manifest directory that is a symbolic link or not a directory (`ERR_PATH`), and a file
already where one must go ends the job with `ERR_EXISTS`.

Version 1 has two walk modes and they are deliberately different. The sender/download mode
follows directory symlinks (the C and Rust senders walk the same tree the same way); a symlink cycle is
an error, never a spin, and a dangling link — the link's target cannot be stat'd — is an error
in both modes. The node-local copy/move mode skips directory symlinks: the copy writes into
a namespace it must not be able to be led out of by the source tree. Both are contracts, not
bugs; the sender's descend behaviour is not normative for the copy path.

A cancel can come too late: from the moment the last of a copy's files gets its final name (a new folder: its rename to
`<dest>`), `job.cancel` is answered `STATUS_OK` but changes nothing. The job stays listed and ends as it would have:
`state` 1, after a move has deleted its source, or 2 when that last step fails. So a caller that cancels a copy asks
`job.status` until it is `ERR_UNKNOWN_JOB` (cancelled) or an end.

A copy (`job.copy`) is a receiver job whose sender is the in-process reader, so this section
applies to it unchanged. The job is owned by the peer key that issued it: `job.status` and
`job.cancel` from another key answer `ERR_UNKNOWN_JOB`. A `job.copy` for an id the node already
lists, from the same owner with the same parameters, answers with that job's `Status` instead of
starting a second one — which makes re-issuing after a lost connection safe; a failed job is retired
and restarted by a re-issue. `job.cancel` stops a job that is not done and unlists it, so a
caller never cancels a job whose terminal status it still needs. A copy that is cancelled or fails before
its files are in their place leaves nothing unfinished: of a new folder the whole `<dest>.ava-part`, the empty
folder that held its place (one with something in it stays) and the job directory go; of a single file, or in a
folder that was there, the part files go, while the files already finished stay and nothing that was there is
removed. The source is complete in every case. `job.status` answers `state` 0 until a failed copy's leftovers are
gone, and until then (and after a cancel) a job that would write to the same destination is answered `ERR_BUSY`.
A copy cut off by a restart keeps everything: a re-issue goes on with it, and one nobody asks for again is
collected with the abandoned uploads. So is one whose drive was gone when its leftovers were to be removed. A finished local job stays listed for the park age, so `job.status`
keeps answering for it.

`job.copy` uses the source and destination paths, a stable job id, and flags including
`JF_OVERWRITE` and `JF_MOVE`. It is refused when the source and the destination are one folder or one is inside the other, by
whatever paths (links, two mounts of one folder), when the source is the `.ava-part` of the destination, and with `ERR_BUSY`
while another job writes to either; before it lists the source, the node finishes what earlier uploads have there only in
their logs (§15.7). Without `JF_OVERWRITE`, an existing destination root is refused
with `ERR_EXISTS`; with it, colliding files are replaced and destination-only files remain.
A move deletes source entries only after the destination rename, parent directory sync and
successful Done journal append. It deletes a source file only when it is still the version that was copied, or its
bytes are those of the copy, and reports any paths left behind as a failed job. Until the last one is gone the job
directory has a file `moving`, so that a restart in between is not taken for the end: `job.status` answers
`ERR_UNKNOWN_JOB` then, and a re-issue goes on with the deletion; `job.status` stays running (`state` 0, `current` =
"deleting source") during deletion, so `state` 1 is the only point at which a move is done.

15.6 Open files. The number of descriptors a process may hold open is a resource, and on some
platforms it is smaller than `RLIMIT_NOFILE` says (on one platform the C node runs on, the measured
ceiling is about 619 open files while the limit reads about 13,952). At data-plane start a node therefore probes
(it opens `/dev/null` until the system refuses, bounded at 4096), and its open-file budget is the
smaller of the raised limit and the probed count, each less 128 descriptors held back for sockets
and the other services. Half of the budget is the share of pending small-file descriptors (§15.2) all
jobs together may hold, never fewer than 4; a worker that finds the share used up runs queued sync
work or waits, and the job thread syncs early so that the batch frees slots. A single job holds at
most 512 pending small files regardless of the budget. `disk.calibrate` (§16.10) works within the same
budget instead of opening every file at once.

15.7 Durable-by-log (small files; optional for a receiver, the C node and the Rust receiver implement it).
A batch of N small files costs two fsyncs (the log, the journal) instead of N + D + 1; files are made
durable in place later, off the transfer's critical path.

Pack log. `<job dir>/pack.<n>` (n from 0; a number is not reused while a journal record names it, and
numbering restarts at 0 only after every segment has been swept and removed) = magic `AVA1PCK1` (8 bytes), then
records `u32le(len) ‖ u8 kind ‖ body ‖ u32le(crc32c(kind ‖ body))`, `len` = 1 + body length, appended
sequentially; kind 1 `PackFile` = a `BundleRecord` as received. A reader stops at the first record that runs
past the extent or fails its CRC. A record never spans segments; a segment is closed when the next record would
pass `PACK_SEGMENT` (64 MiB) and a new one starts. Segments are not preallocated (the log is fsynced every
batch, so dirty data never piles up the way it does under a part file). A new segment's directory entry is
synced when it is created, so a journal record may name it.

Receiver steps for a small file: validate as in 15.2; append the record to the log (the offset is taken and the
record written under one lock, so every record below a written one is written); create the file, write, mode,
mtime, close, with no fsync and no descriptor kept. A batch then (1) fsyncs the log segments written since the last
batch (a retried fsync is followed by reading the batch's records back and checking each CRC and root), (2) fsyncs
large-file data as today, (3) appends one `JnlBatch` per segment its records sit in, carrying the files as runs and
the pack extension (`pack_segment`, `pack_offset`, `pack_len`: the byte range of its records), fsynced, (4) marks the
files done and sends `Durable`. No directory is synced here.

Invariants. I1 A file reported `Durable` can be reproduced by the receiver alone: its bytes are in the file (swept)
or in a log record named by a durable journal record. I2 `Durable` and `JobDone` are never sent before the journal
record that proves I1 is fsynced. I3 A segment is deleted only after every file whose record it holds is swept and
the sweep is journaled durably. I4 Large files are unchanged. I5 Recovery is idempotent: re-making a file that exists
with the right bytes changes nothing, one with wrong bytes is rewritten. The exception is a file changed since its
record was logged (its mtime is not the manifest's, and it was modified more than 2 s after the segment's last
append): it is the user's, or a newer transfer's, and is synced as it is. (A drive may keep only every other second, as
exFAT does; the node asks it, with a file it dates itself, before it takes an mtime one second off for the manifest's.)
Nor does recovery bring back a folder that somebody deleted: when the drive is surely there and the job's folder is not,
what its log holds is dropped.

Sweep. A worker with no other work (or one that would push the log past the cap) takes up to 64 done, unswept
files whose batch is at least `SWEEP_AGE` (3 s; every one when the job has ended) old: each is opened, re-made from its
log record if it is missing or the wrong size, and fsynced (a retried fsync re-makes it and syncs again); then each
distinct parent directory is fsynced; then `JnlSweep{files}` is appended and fsynced; only then does a segment whose
files are all swept get deleted. The sweep is the only place the directories of logged small files are synced.

Backpressure. The pack bytes of files not yet swept (pending ones included) are capped at `UNSWEPT_MAX` (256 MiB): a
worker that would pass it sweeps (or runs queued sync stripes) instead of writing, so the disk holds at most one cap
of duplicated bytes and throughput falls back to the per-file path's, never below it.

Recovery. On `JobOpen` of a known job, and for every job directory at node start, the receiver replays the journal;
for each file done but unswept it locates the record in the pack ranges the replay kept, checks the record's root,
and re-makes the file when it is missing or its size or BLAKE3 differs, then sweeps. A file whose record cannot be found
or fails its CRC (a missing segment, a torn tail) is not done: a `JnlReset` forgets it and the sender resends it (a
`JnlDone` before that reset no longer holds). Any other failure (a full drive, no permission, no descriptors) gives
nothing up: the log stays, the `JobOpen` is answered `ERR_BUSY`, and a later recovery tries again. A
successful recovery leaves no segment behind. Cost is bounded by the cap.

End of job and reporting. `JobDone` is sent once the final batch is journaled (I2), with ext `settling` = 1 while
files are still unswept; `Status` ext `unswept` carries the count (absent = 0) and the job stays listed, its sweep
running, until it reaches 0 (a session that ends does not stop it). A staged tree settles fully before its final rename
(the sweep addresses files by path), so `JobDone` carries no flag for it; so does a node-local copy or move, which must
not delete its source before what it copied is durable in place; merges and single files settle behind `JobDone`. A
sender that sees `settling` may keep the job open, reading `Status`, until `unswept` is 0 (the Rust sender does, for up to 30 s,
so a client can show "finishing on the receiver"); the report is true either way. A power cut inside the sweep's lag leaves the last files to be re-made by the next recovery.

Failure. A sweep that fails loses nothing: its files go back to the front of the queue and are tried again after a
backoff (100 ms doubling to 3.2 s). After five failures in a row the error is sticky: `Status` carries `code` =
`ERR_IO` and the reason in `current` until a sweep succeeds, and a job that is still running fails with it. A sender
that waits for `unswept` = 0 fails the upload on that `code` (the receiver cannot make its files durable); on its own
timeout or a cancel it ends the wait and reports the job with a warning, never as a clean success, because the
bytes are safe in the log. A drain (a staged tree's rename, a copy's end, a manifest change) retries a few times and
then fails; a drain cut by a stop writes nothing (no terminal `Done`). A manifest change is refused with `ERR_IO` when
the unswept files cannot be settled first (the sweep queue names ids, which the new manifest would renumber).

Nobody holding the job. A job directory that holds a pack log is never garbage-collected. A settling job that is
reaped (after the park age) is destroyed with its log on disk; the receiver's housekeeping takes such directories (and
those a crash left) through the same recovery as `JobOpen`, a bounded number per pass, every few seconds and at start.
Beside the per-job `UNSWEPT_MAX` there is a cap across jobs (512 MiB); it gates a job only past its own share (4 MiB),
and the bytes of a job in a sticky sweep error, or of a recovery pass, do not count against the others. Recovery runs on a
thread of its own (the reaper is never held up), takes a bounded number of directories per pass and moves on from one it
cannot settle, so a stuck directory never starves the rest; while it holds a job id a `JobOpen` for it is answered
`BUSY` (the sender retries with a bounded jittered backoff, honouring cancel, and then resumes; a client bounds the tries, for example 12, and then fails the job). A log nobody could recover is garbage-collected a week after the normal
age, with a log line.

## 16. Governor

The sender and the receiver each keep one small control loop; both are pure functions of the
numbers they are fed, so both are tested against models rather than sockets.

- Start: 2 lanes, a 4 MiB chunk and a 1 MiB bundle target; receiver workers start at 4.
- Lanes: add one while the bottleneck is the network and the last addition raised throughput by
  ≥ 10 % (≥ 5 % while the rate is below 90 % of the best rate seen in the job); otherwise revert
  it and hold for 30 s. A tick with a lane death or requeue drops one
  lane (min 1) and halves the chunk. At most 8 lanes: on a link that scales past that the count
  simply stops growing.
- Chunk: 1–15 MiB in whole groups; halved on a stall, doubled after 10 stable ticks; never more
  than half a second of one lane's throughput (min 1 MiB). Lanes before chunk: while the network
  is the bottleneck, fewer than 4 lanes are open and no lane probe has failed yet, the chunk is
  not doubled past 4 MiB (a bigger frame lengthens every decrypt stall on the receiver); once a
  probe fails or 4 lanes are open, growth resumes. The sender can switch this policy off
  (`AVA1_LANES_FIRST=0`) to A/B it; it is on by default. 15 MiB, not 16: the frame cap (§2)
  counts the header and the MAC, which a 16 MiB body would not fit under.
- Benchmark pins (sender-local, never on the wire): `AVA1_LANES=n` holds the lane count
  at n (1-8) and `AVA1_CHUNK=m` holds the chunk at m MiB (1-15); a pinned value ignores
  stalls and the link. Out-of-range values are ignored. For measurement only.
- Bundle target: a quarter second of one lane's throughput, clamped to 256 KiB–15 MiB. It moves
  with that rate; the effect is that it grows while the network is the limit and shrinks when
  the rate falls (a receiver whose workers wait shows up as a receiver-reported bottleneck, §16.9
  — the target itself is not fed by worker pressure).
- In-flight cap per lane: `max(chunk, lane rate × 2 s)` — the same bound §12.5 states.
- Mixing check: once per job — after 3 warm-up ticks, if both classes still have work queued,
  the sender probes 5 s mixed, 5 s stream-only, 5 s bundle-only, then picks sequential if its
  estimated finish time is < 90 % of mixed. Sequential runs bundles first. The choice is the
  sender's, and the sender reports it to its own application (Rust: `Progress.sequential`,
  `SendReport.sequential`); `Status` comes from the receiver, which does not know it, so version
  1 receivers send `Status.sequential = 0`. The probe never runs twice.
- Priority: beyond the bundle floor, the class with the longer estimated remaining time is
  preferred. The small/large cutoff is the protocol constant `LARGE_CUTOFF` (§12.2); it is not
  governed in version 1 — the design's 64 KiB–4 MiB auto-tuning is deferred.
- Receiver workers: every 2 s; add one while work is queued and the last addition raised
  files/s by ≥ 10 %; revert and hold 30 s otherwise; release one after 3 idle steps; range
  2–16, start 4.
- Bottleneck: source starved → `BN_SOURCE`; credit starved → the receiver's reported bottleneck
  (`BN_DISK`/`BN_WORKERS`; `BN_NETWORK` when its queue ran dry, the credit being slow in transit),
  else `BN_CREDIT`; otherwise `BN_NETWORK`.

16.9 Status: the receiver sends `Status` (IGNORABLE) every 250 ms while a job is open, and while it is busy with it for long
before the map or after the last file (it reads files again, makes or renames thousands; the Rust receiver every 5 s then), as
long as that gets on: silence is what a sender gives up on (§11.7). It names files
and bytes done, durable bytes, its own bottleneck (`BN_DISK` when workers are at their maximum
or adding one did not help, `BN_WORKERS` while it is still adding, `BN_NETWORK` when its queue
ran dry), workers, lanes, and whether it runs sequential. A client shows the sender's
bottleneck, which already folds in the receiver's.

16.10 disk.calibrate: method 19 accepts `DiskCalibrate` and returns `DiskCalibrateResult` with
measurements at 1, 2, 4, 8 and 16 workers. The request allows at most 20,000 files of at most
1 MiB each, and `dir` must pass the node's write policy. The answer is a hint for a client's

starting worker count, never a contract. The node deletes every file and directory it created.

## 17. Sequential sources (sender-local, no wire change)

A sender may read a source that can only be read forward (a 7z folder, a solid RAR): a
`SeqSource` (`crates/ava1/src/seq.rs`). The receiver cannot tell: it sees ordinary
`Bundle`, `Chunk` and `FileRoot` frames, and the manifest (sorted, §11.3) is built from the
archive's headers before the job opens.

17.1 One decode thread replaces the random readers. It calls `SeqSource::pass`, which visits
entries in *decode* order, asks `want(path, size)` for each (`Keep::Skip`, `Keep::All` or
`Keep::Ranges(lacking)`) and feeds the wanted ones to an `EntrySink` (`begin`/`data`/`end`).
The thread maps the entry's path to its manifest id (the archive's order is unrelated to the
manifest's), cuts files below `LARGE_CUTOFF` into records and the rest into group-aligned
chunks exactly as the random readers do (§12.2, §13), and queues a `FileRoot` after a large
file's last chunk. It takes the same read-ahead permits, so a slow lane parks the decoder
and its memory stays bounded.

17.2 Resume (§14). Files the receiver reports done are `Skip`. The pass starts at the minimum
`restart_for(id)` over the unfinished files (7z: the folder's first entry; RAR non-solid: the
entry), so everything the receiver already has before that point is not decoded. A partly
durable large file is decoded from its start (a decoder cannot seek inside an entry); only the
groups the receiver lacks are sent, durable groups are hashed only when no persisted outboard
CV exists, and a file whose every CV is known needs no decoding at all. There are no decoder
checkpoints: a resume costs a decode of at most the restart folder's prefix.

17.3 A sequential sender puts no `cvs` in its chunks (§13.6), so it is asked for whole files only. `FileRetry` (§13) queues the file for a further pass over only the retried files
(`Keep::All`, their outboards dropped). A job makes at most 3 decoding passes (the first plus two retry passes; a pass that
has nothing to decode is not counted); a further retry request fails it. An entry that a pass never delivers, delivers twice, or delivers with a different size
than the manifest fails the job (the archive changed between listing and sending).

17.4 Cancellation. `pass` receives a flag raised by the job's cancel *or* by any other way the job ends (a lane,
protocol or receiver failure) and must poll it at least every 1 MiB of input, including while
skipping, and every `EntrySink` call fails
once the job is ending; `SeqSource::close` is called at teardown before the decode thread is
joined. The sender attributes the bottleneck itself: it is `BN_SOURCE` when lanes find nothing queued, except
in a tick in which the decode thread parked on its read-ahead budget (the budget is held by frames in flight,
so the lanes, not the source, are the limit then).

17.5 Entry metadata. The manifest carries each entry's own last-modified time as `mtime` (it is content, not
container metadata) where the format exposes it: 7z (the entry's FILETIME), zip (its DOS time, read as UTC) and
RAR (UnRAR's DOS time in the host's zone and 2 s resolution; a stamp in the future is read as absent, and
non-Unix hosts carry none). 0 means the archive has none. Directory mtimes are 0, and modes stay `0644` for files
and `0755` for directories: archives' Unix permission bits are not carried (zip's `unix_mode` excepted).

17.6 Refusals. A duplicate name, a path that is both a file and a directory (and, for RAR, two names that differ
only in case) fail the job terminally (`ava1_7z_unsupported`, `ava1_rar_unsupported`), and so does an
unsupported 7z coder method (`7z_unsupported`). A RAR's listing order is compared with its extraction order only when a
non-solid resume skips entries by position; any other pass binds entries by path.

## 18. Node to node

One node can send a job straight to another, without the bytes passing through the device
that asked. Neither node is paired with the other; a client paired with both introduces them for
one job. (The method names keep the prefix `c2c`.)

18.1 `c2c.allow` (22), on the receiving node B: `C2cAllow{job_id, key, root}`, where `key` is the
sending node A's identity. B answers `C2cTicket{token}`: 16 random bytes. A ticket admits that
one key, showing that token, for that one job into that one `root`, acting for the device that
called `c2c.allow` (the job on B is that device's own, so it reads its `job.status` and can resume
it over any route). A ticket lasts 10 minutes from its last use, and ends (with
the sessions it admitted) when the device that asked for it is removed or blocked on B; the same key and job again
replaces it. A node holds at most 8.

18.2 `c2c.send` (23), on A: `C2cSend{job_id, host, port, key, token, src, dest, flags}`. A dials
`host:port` (IPv4), runs the handshake as the client and refuses unless the static key the server
proves in message 2 is `key`. Its `ClientInfo` carries the ticket in ext tag 2 `token`. B admits a
key it does not know only with a live ticket for it: it answers `Welcome{knows_you = 1}` and marks
the session restricted. A live ticket decides even for a key B has paired: that session is the
ticket's restricted one too, never a full paired session. A joins up to 4 lanes (§9), sends `JobOpen{job_id, JOB_UPLOAD,
POLICY_REPLACE, JF_SINGLE_FILE when src is a file, root = dest}` and then runs the job as the
sender (§11–§13), exactly like a download's sender except that its window is the grant in B's
`JobOpenAck` and the job ends with B's `JobDone`. The reply is the sending job's `Status` once it
runs; a dial, handshake or ticket failure is `ERR_IO` with the reason as text. A source the read
policy denies is `ERR_PATH` whether or not it exists. A's job is listed under `job_id` and its
`job.status` / `job.cancel` answer the device that called `c2c.send` (and, on a node with `CAP_SHARED_JOBS`, any paired device: §18.5). A `c2c.send` from that device
again under the same `job_id` replaces its earlier send; any other job listed under that id is
left alone and the call is `ERR_BUSY`. When the session drops before the job ends, A fails the job
(`ERR_IO`); a cancel on A sends B a `JobCancel`, unless the job on A was replaced under the same id
(the relay took it over), which only hangs up. B acts on a `JobCancel` only for a job that is parked
or attached to the session it came on: a late one from an earlier session never stops the job
another session (the relay) now drives. Either way B keeps its journal, so a later `c2c.send` or upload with the same
`job_id` resumes.

18.3 A restricted session may send no RPC (`ERR_NOT_PAIRED`), and only data frames whose
`job_id` is the ticket's: a `JobOpen` only of kind `JOB_UPLOAD` without `src` into the ticket's
`root`. Any other frame closes it. A ticket's session replaces (§8) only an earlier session for
the same job from the same key, so one node's sends of different jobs run side by side.

18.4 The session A dialled is held to the same rule from A's side: B may send no RPC, nothing
on the lanes, and on the control connection only a receiver's frames (`JobOpenAck`, `JobMap`,
`Received`, `Credit`, `FileRetry`, `Durable`, `Status`, `JobDone`, `JobCancel`) for the one job;
anything else closes it. No lane may join it, and no handshake to A replaces it.

18.5 Sharing a transfer among paired devices (`CAP_SHARED_JOBS`, bit 2 = 4). A node that
advertises it relaxes ownership for transfers only: `job.status` and `job.cancel` answer any fully
paired session for a job of kind `JOB_UPLOAD` or `JOB_DOWNLOAD` (an upload, a download, a send to
another node and its receiving half), so another device can watch a send or end it to take it
over. Operations (`job.run`) and local copies (`job.copy`) stay their owner's: another key still gets
`ERR_UNKNOWN_JOB`, and `job.list` (21) still lists only the caller's own jobs. A `JobOpen` of
`JOB_UPLOAD` for a listed upload of another key moves the job to the new key when no session is
attached to it (parked: its device paused it, lost the link or went away): the node retires it
from memory and reopens it from its journal, which is keyed by the job alone, under the new owner
(the same root, kind and flags rule as any reopen). One attached to a session is still refused with
`ERR_UNKNOWN_JOB` ("this job belongs to another device"); one still settling its files, or held for
a moment by another thread, is `ERR_BUSY` (try again). A `Resume` for another key's job is answered
`JobMap{status = ERR_UNKNOWN_JOB}` as before (§11.5), and the `JobOpen` the sender then sends is the
one that moves the job. A node without the bit keeps every job its owner's; a client decides by the
bit, never by version,
 whether it may watch or take over a send another device runs.

18.6 The shared send record (a client convention, not wire; informative). Clients that share a
send (§18.5) need a place to agree on who drives it. A workable convention: the device that drives a
send keeps a small record on the receiving node, written through an application method that writes
files: both nodes (address and key), paths, route, the driving device's key and name, a lease (45 s,
refreshed every 15 s), state (`running`, `paused`, `failed`) and progress; it is removed when the
send finishes and records not updated for 7 days are removed when listed. A device that takes a
send over moves the lease to itself, ends both halves (`job.cancel` on both nodes) and sends again
under the same `job_id`, which resumes from the receiving node's journal; the device that had it
reads the lease before anything that would end a half or fall back to a relay, and stops driving
the send without ending anything once the lease is another device's. A pause ends both halves, so a
paused send resumes from any device. (The example profile named at the end of §7.3 gives the
record's path and format for that application.)
