# Security policy

## Report a security problem

**Please don't write about it in public first:** no issue, no pull request, no Discord message with
details. Programs and devices in the field use AVA1, and others could use the problem before there is
a fix.

**With a GitHub account (best):**

1. Open **[Report a vulnerability](https://github.com/phantomptr/ava1/security/advisories/new)**.
   Or in the repository: **Security** tab, then **Report a vulnerability**.
2. Give it a short title, for example "A node accepts a device it should refuse".
3. In the description, write:
   - **What happens**, and what the attacker needs for it: a place on the network, a paired device, or
     a malicious node or client.
   - **How to see it**: the steps, a test or a frame dump.
   - **Your versions**: the crate, the C library or the commit, and the program that uses them.
   - What you tested, and what you only suspect.
4. Leave the fields you don't know empty and send it. Only you and the maintainers can see it.

Please use made-up addresses and keys in examples, and never test on someone else's device without
their yes.

**Without a GitHub account:** write on the [UndefinedLab Discord](https://discord.gg/fzK3xddtrM) only
that you have a security problem in AVA1 to report, **without any details**. You then get a private way
to send it.

**What happens next:** you get an answer in the report. We check it, fix it with priority, and tell you
when the release is out. Then the report is published, with your name if you want that. This is a free
project run in spare time, so there is no fixed deadline and no paid bounty.

### Is it a security problem?

| Report it privately | A normal [issue](https://github.com/phantomptr/ava1/issues/new/choose) is right |
|---|---|
| A way past pairing, the handshake, or the check of who may connect | A transfer that fails, stalls or is slow |
| Someone on the network can read, change or replay what is sent | The Rust crate and the C library disagree, with no way to misuse it |
| A peer can write outside the destination, or crash or take over the other side | The spec or the docs are wrong or unclear |
| Keys or pairing codes end up in a log or a file they don't belong in | A question or an idea |

Not sure? Report it privately. That is never wrong.

## Known limits

By design or not yet closed:

- A receiver refuses a destination whose folders lead through a symlink, but checks them just before it
  opens the file, not in one step. A program on the receiving device that can already write to the
  destination could swap a folder for a link in between.
  The same goes for removing unfinished files and for a move deleting its source: each path is checked,
  then deleted.
- A node that says it already trusts a device the client does not know shows no code.
  `Session::confirm_pairing` refuses it; `Session::confirm_trusted` accepts it on the caller's word.

## Supported versions

The latest 1.x release gets the fixes. The design notes in [spec/SPEC.md](spec/SPEC.md) (§4 keys and
sealing, §5 handshake and pairing) and the nonce audit in
[spec/AUDIT-nonce.md](spec/AUDIT-nonce.md) describe what the protocol is meant to guarantee.
