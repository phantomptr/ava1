# Changelog

All notable changes to the AVA1 crates and C library. The wire format is version 1 throughout;
see [README](README.md#versions).

## 1.0.37

Three faults of 1.0.36, found by the tests of PS5Upload and PS4Upload, and an older one that NS2Upload found. Update both sides,
and use this version instead of 1.0.36.

- Rust: an error that an application's own source gives (a damaged archive, for example) reaches the application unchanged
  again. In 1.0.36 only its text was left. An error of the system still names the file, in the new `source::FileError`, which
  has the error itself as its `cause`.
- A download from a console whose program was closed or killed and started again within ten seconds: it could get the list of
  files from before, miss what was new since, and call itself complete. Needs the new version on both sides.
- Progress: after a broken connection the same part of a file could be counted twice, so that more than 100 % was saved.
- Console: an upload that is discarded right after it was cancelled is no longer refused with "another transfer is writing to
  the same place".
- For applications, new since 1.0.36 but not said there: a `JobOpen` for a job that still runs on the same connection takes its
  place. Before, it was answered "busy".

## 1.0.36

Both sides were read line by line and tried with many thousands of interruptions: connections that break, drives that are
pulled out or get full, programs and consoles that stop in mid-work. What that found is fixed here. Most of it needs an
interruption at a bad moment, but some of it could leave a wrong or an old file and call it done. Update both sides for the
full effect. Old and new versions work together, and unfinished transfers go on.

Files that could be wrong, old or missing after a transfer that said "done":

- A transfer that is stopped and started again at once, on the same connection: pieces of the first run that were still on
  their way could end up in other files of the second one.
- Two unfinished uploads to the same place: the one that was taken up again could be a mix of both. Now the newer one has
  the place, and the older one sends again what it lost.
- A download that is taken up again after its folder was deleted and another one came to the same place: it could take the
  files of the other one for its own.
- A large file that was replaced between two connections could arrive as a mix of the old and the new one, when the new one
  had the same size and time.
- A folder that could only be read in part, because of a read error, counted as read.
- A drive that is pulled out while its folder stays (an empty mount point): uploads and copies went on beside the drive.
  Now they stop, and go on when the drive is back.
- Two files whose names differ only in upper and lower case, or in the way an accent is written, on a drive that takes them
  for one name: now refused before anything is written, with both names in the message.
- Small files that replace old ones are written beside them first. So a full drive leaves the old file, not half of the new
  one.
- After a crash or a power cut: a damaged small file could pass for one you had edited, a file that had been removed
  could come back empty, and an empty folder could be missing.
- A source on a drive or a network folder that is away for a moment while it is listed: what it had was missing without a
  word. Now the transfer says so.

Faster:

- Downloading folders with many small files: two to seven times as fast, depending on the drive. The computer now saves
  eight files at a time.
- Transfers of a single file no longer wait a quarter of a second at the end, in both directions. A small file takes a
  twentieth of a second instead of a quarter.

Copies and moves on the console:

- A move could delete its source when both paths led to the same folder in two ways, when the source was still being
  finished by an upload, or when a file changed while it was copied. Now it deletes only what is surely in the new place.
- Cancel works while the source is still being listed. Afterwards the unfinished files are gone.
- A move that was interrupted before its source was deleted is no longer reported as done.
- More than 32 copies in ten minutes are no longer refused.
- When a copy is refused, the answer says why.

Transfers that stood still, were refused or started over:

- An upload whose folder name was taken at the end can go to its place once that is free. Before, it could neither go on nor
  be discarded.
- Cancelling an upload on the console in its first moment: the computer was not told and began it again.
- The sender hears from the receiver while that checks or prepares files for a long time, and no longer gives it up.
- On slow connections a transfer was ended as stalled although its data was still coming in.
- A drive that does not answer no longer holds up transfers to other drives.
- A moment without memory, or a single read error, no longer makes a transfer start over.
- A console-to-console transfer opens its data connections again when they break.
- Downloads in a fixed order (into an archive) go on after a damaged small file or block, after a pause, and when one data
  connection goes silent.
- An upload that the application drops in mid-work lets go of its folder in a few seconds. Before, the next one to the same
  folder was refused for 40 seconds.
- Two USB drives used one after the other in the same port: the unfinished upload on the first one is kept.
- A file that is deleted while its folder is being listed no longer stops the download.
- Pairing: the code on the screen is the right one, also when a device asks twice within seconds.
- Skipping files that are already there works on drives that keep time in steps of two seconds, such as exFAT.

Leftovers and messages:

- Abandoned uploads are cleaned up completely after a week. The clean-up waits four weeks when the drive is not connected,
  and never touches a transfer that is running.
- A finished transfer is no longer reported as "connection lost" when the connection ends with it.
- Progress no longer goes above 100 %. A file that cannot be read or written is named. A file that grew while it was sent is
  reported.
- Received files keep their date, in downloads too.

For applications:

- C: a folder that was just uploaded may still have small files that are safe only in the log. Call the new
  `ava1_recv_settle(path, 1)` before you move or delete such a folder yourself. Copies and moves of this library do it.
- C: `ava1_job_attach`, `ava1_copy_walk` and `ava1_part_shared` have changed, `ava1_staged_part_of` is gone. No application
  we know calls them.
- Rust: a `Sink` of your own that writes to a `LocalSink` must still pass on `untouched`, `enable_log` and `position`. A
  `ReadAt` of your own may pass on the new `identity`, so that a replaced file is noticed. `Outboard::sync` now says whether
  the file is new, and no longer syncs its folder.
- The wire format has three new optional fields (`JobOpen.run`, `JobOpenAck.run`, `ManifestEnd.first_seq`) and a capability
  bit (`CAP_JOB_LEFT`, which the library sets by itself), which older versions ignore. The journal is unchanged.

## 1.0.35

Downloads over a connection that keeps breaking, second part. The wire format and the journal are unchanged. The first
three points are the console's side (C), the last one is the computer's (Rust).

- Downloading a folder with thousands of files from a console over a connection that keeps breaking: to list the folder
  takes the console several seconds, and every new connection began that again, so the download could never start. Now
  the listing goes on without a connection, and the next one uses it. It serves only to go on after a lost connection:
  a new run of the same download always sees what is new in the folder.
- Thousands of tiny files from a slow drive over such a connection: the console sent the first of them only when it had
  read about 1 MB, which can take seconds. Now what it has goes out after a quarter of a second at the latest.
- A new download under the id of one whose connection has just ended is no longer refused as "still closing" while the
  console reads the old one's folder.
- A download stood still when its data connections broke while the console was still listing the folder and the control
  connection lived on. It now opens new ones.

## 1.0.34

A transfer over a connection that breaks again and again now gets on every time. The wire format and the journal are
unchanged; for downloads both sides have to be updated for the full effect.

- After every reconnect the sender read everything again that it had already sent of a file, and the receiver of a
  download checked everything again that it already had. For a file of 100 GB that can take many minutes without a new
  byte, and when the connection broke sooner, the transfer never ended. Now both remember it, as long as the program runs
  and nobody else changes the file. After a restart of the program everything is read and checked once, as before.
- Every connection starts with a few small pieces, so that even a very short one gets something through.
- For applications with a `Sink` of their own that passes its calls on to a `LocalSink`: pass on the new
  `Sink::untouched` too, or large files are still checked again in full at every reconnect.

## 1.0.33

A copy or move on the console that is cancelled in its last moment now says what happened, and two small fixes for
unfinished uploads. Only the C library changes;
the wire format and the journal are unchanged.

- When every file already had its final name, a cancel was still accepted: the answer was "cancelled", and the whole copy
  lay at its destination. On a slow USB drive that was easy to hit. Now such a cancel comes too late: the copy goes on for
  that moment and ends as done, and a move deletes its source as usual.
- A cancel before that works as before: nothing unfinished stays, and a file that was to be replaced is still the old one.
- Cancelling a copy that is already done no longer makes the console forget it. Its status still says done.
- An unfinished upload is also listed (`job.parked`) and can be discarded while the console still has its files open.
  On a Switch it was missing from the list until then.
- While an unfinished upload is being discarded, a new one to the same place is answered "busy". Before, it could lose its
  still empty folder to that.
- For applications: after `job.cancel`, ask `job.status` until the job is unknown (cancelled) or has ended.

## 1.0.32

Two fixes in the C library. The Rust code, the wire format and the journal are unchanged.

- A new upload or copy could get into the unfinished folder of another upload that was just being closed, when that
  one's empty destination folder had been deleted. It then failed with an input/output error, or removed what the other
  upload had sent so far. Seen with a simulated Switch on a very busy computer. Now a folder counts as in use until the
  upload is closed completely, and a job file that cannot be read at that moment means "busy, try again", not "nobody".
  The same goes for clearing old unfinished uploads and for discarding one.
- An upload whose job files cannot be read for a moment (too many files open) no longer starts over; it is answered
  "busy" and goes on where it was.
- Sending a folder with a link to a file could end the program on Linux: always in builds with hardened C library checks
  (`_FORTIFY_SOURCE`), otherwise when the path behind the link was longer than about 1,600 characters.

## 1.0.31

A copy or move on the console that is cancelled or fails no longer leaves its unfinished files behind. The wire format
and the journal are unchanged; only the C library changes.

- A new folder: everything copied so far stayed in `<name>.ava-part`, next to an empty folder that made the next try
  fail with "it exists". For a game that was many gigabytes, and nothing ever removed them. Now both are removed when the
  copy is cancelled, and when it fails, before it is reported as failed (a full drive has its space back by then).
- A copy into a folder that exists: when it failed, the unfinished parts of large files stayed. Now they go, and so does
  the job's own log after a cancel. Files that were there, and files already copied whole, stay.
- The source is complete in every case, also for a move.
- While the leftovers are being removed, another copy or upload to the same place is answered "busy" instead of "it
  exists". Try again a moment later.
- An unfinished folder left by an earlier version no longer gets into a new copy or upload to the same place. Its old
  files used to end up in the new folder, which was reported as done. If an unfinished upload can still go on in it, the
  new copy or upload is refused as busy, with a message that says so.
- A copy or move the console refuses to start now comes with the reason in words, not only its code.
- Nothing mounted inside an unfinished folder is entered when it is removed, and links in it are not followed. If the
  drive is gone at that moment, its leftovers are removed later.
- A copy that a restart of the console cut off can still be taken up again. If nobody does, its files are now removed
  with those of abandoned uploads.

## 1.0.30

Two fixes: a transfer that stood still after bad moments of the network, and a file missing from a folder that was
reported as done. The wire format and the journal are unchanged.

- Rust and C senders: when one of a transfer's data connections broke, what was on its way was sent again, but its share
  of the send window was never given back. After enough broken connections the window was used up: the transfer stood
  still although the network was fine again, and ended with an error after 10 minutes or more. What was lost now counts
  as lost after 20 seconds, and the transfer goes on. The sender logs how much it was. Only the sending side needs this
  version.
- C library as the receiver: before the unfinished folder (`<name>.ava-part`) is put in its place, every file in it is
  looked for. If one was deleted meanwhile, the job ends with an error that names it, and resuming the job sends the
  missing files again. Before, it ended as done without them; version 1.0.29 only noticed a large file that was deleted
  while it was still being written. The Rust receiver has this check since 1.0.29.

## 1.0.29

A folder received by a Rust application could end as done with a file missing. The wire format and the journal are
unchanged.

- It took an application that keeps one `LocalSink` for all attempts of a job, and a connection that dropped. When the
  source's list of files had changed by the next attempt, or the unfinished folder (`<name>.ava-part`) had been deleted,
  the sink still wrote to the files it had open from before. In a new folder those bytes were lost without an error; in
  an existing folder the job ended with an error. Applications that make a new sink for each attempt were not affected.
- Before a new folder is put in its place, every file received is checked to be there in its full size. If one is not, the
  job ends with an error, and resuming it sends that file again.
- An attempt that was cancelled from outside could leave a write running, which could land among the next attempt's files.
  The next attempt now waits for it.
- A finished job whose list of files has changed since is updated in place, also with the sink that finished it. Before,
  everything was received again and then refused, because the folder already existed.
- C library: a large file deleted from the unfinished folder while it was being written is noticed. The job ends with an
  error, and resuming it sends the file again; before, it ended as done without the file.

## 1.0.28

One damaged block no longer costs the whole file (Rust and C). The wire format gains three optional fields, which older
peers skip; the journal is unchanged.

- When bytes changed between the sender's read and the receiver's check (faulty memory, a network card), only the hash of
  the whole file showed it, at its end. The file was then sent again from its first byte, without a word, up to three
  times per connection and without end over reconnects. A 198 GB upload was seen to go through twice and start a third
  time.
- A sender now says with each piece of a large file what it hashed every 1 MiB block to. The receiver checks the blocks
  before it writes them, keeps the good ones and asks for the damaged ones alone. The sender reads those from the source
  again. Both sides need 1.0.28 for this; with an older peer the whole file is checked at its end, as before.
- A block that arrives damaged 8 times in a row, or a file that fails its whole check 3 times, ends the job with
  `ERR_VERIFY` and says which file. The counts go on over reconnects. Before, a download could start over for ever.
- A complete file is no longer sent again because of a hash from before a dropped connection or a restart: only one from the
  connection at hand can start it over.
- Every damaged block and every file that starts over is logged on both sides, and counted for the application: Rust
  `Progress::damaged_blocks` and `files_restarted` (also in `SendReport`), C `damaged_blocks` and `files_restarted` of
  `ava1_job_t`.

For Rust applications: a `Source` that can give its bytes only once (a relay) should answer `false` to the new
`Source::can_reread`; sequential sources need nothing. `Chunk`, `FileRetry` and `SendReport` have new fields, and a file or
block that fails too often ends a send with `SendError::Refused` and `ERR_VERIFY`, where it was `SendError::Protocol`. A C
application must be compiled again as a whole: the job structure has grown.

## 1.0.27

A warning when a file is written to while it is being transferred (C and Rust). The transfer still ends as before. The
journal is unchanged; the wire format has one new message, which older versions ignore.

- A large file that was overwritten during a transfer could arrive as a mix of old and new content, and nothing said so.
  Its name is now in `Progress::changed_files`, on both sides, so that an application can suggest sending it again. The
  C library also writes it to its log, for copies on the device too.
- A small file (under 256 KiB unless configured otherwise) that is overwritten while it is read is now read again, so that
  it arrives as one version. It is named only if it keeps changing.
- For downloads, the sending side must be 1.0.27 or newer. For uploads from a source of your own (`ReadAt`), implement the
  new `ReadAt::stamp`; without it nothing is noticed, as before.

## 1.0.26

Settings for hosts with little memory, and downloads of very large folders (C). The wire format and the journal are
unchanged, and without the new settings everything works as before.

- Opening a download could fail with "the job could not be attached" when reading its folder took longer than a parked
  job is kept (10 minutes, or less where an application sets `park_ms`). That time now starts after the folder is read.
- New settings: how much memory a download may use (`send_window`, `send_ahead`, `send_chunk`), how long an ended transfer
  keeps its threads (`ended_ms`), and how many files the program may have open (`fd_limit`), so that AVA1 need not find
  out by opening files until the system refuses. See [the C library's guide](docs/c-library.md).
- Log lines name what could not be sent when a connection breaks, and print addresses correctly on every processor.

An application built from the C source must be compiled again as a whole: the settings structure has grown.

## 1.0.25

Reopening a download right after its app was killed (C). The wire format and the journal are unchanged.

- When an app went away while the sender was still reading the folder to send, the sender read it to the end for nobody,
  and refused to open the same download again until then. It now stops soon after the app is gone. An app that reopens at
  once can still be refused for a moment and should try again.
- That refusal, and two rarer ones (out of memory, threads that cannot start), now say why.

## 1.0.24

Folder updates that got stuck, and downloads that could block the node (C). The wire format and the journal are
unchanged.

- A finished folder that was sent again with changes could get stuck: if the receiver could not save its records at that
  moment (a full drive, a failed write, a power cut), every later send under the same job id ended with "the destination
  is not empty". The folder itself was not damaged, but never got the update. It is now updated in place.
- An unfinished new folder that had to start over after such a failure could be delivered with files that are no longer
  in the source. What the earlier runs left is now removed first.
- A folder already stuck this way with an older version goes through once something in it has changed, or under a new
  job id. In the first case the copy left beside it (`.ava-part`) is now removed; before, it stayed for good.
- A download that ended or was cut off at the wrong moment could leave one of its threads asleep for good. Opening the
  same download again then hung, every other new download with it, and the node could not be stopped.

## 1.0.23

Files lost after a power cut when the receiver had been out of memory (C). The wire format and the journal are unchanged.
Small files are first kept in a log and written back to the drive a little later. In four places a failed memory
allocation made the receiver forget or skip that second step, while the files already counted as done:

- Shortening the job's journal left out the files that only the log was sure to hold. The longer journal now stays.
- Finished files that did not fit the list of files to write back were never written back. The job now fails and can be
  run again.
- Files put back on that list after a failed write-back could fall off it. Their place is now kept.
- A folder could go unsynced although its files were recorded as safe. The write-back is now tried again. The same check
  was added where a changed file list removes old files.

For Rust applications with their own `Sink`: the documentation now says that a sink wrapping another one must forward
every method, the ones with a default too.

## 1.0.22

A second audit, of the C library and the Rust crate. Most fixes have a test that fails without them. The wire
format and the journal are unchanged.

Lost or wrong data:

- An upload resumed after its source had changed at the same size could end as a mix of the old and the new file and be
  reported as good. It took a source without modification times, or an archive resumed with `JF_REVERIFY`. (Rust sender)
- A folder being moved could be uploaded into while its files were still being deleted: the new files went with them. (C)
- A changed file list whose journal could not be written (a full drive) was used all the same; a power cut could then
  lose finished files. The job now fails and can be run again. (C)
- After a power cut, a drive that could not be read for a moment cost the only copy of files not yet written back. The
  copy is kept and read again later. (C)
- A small file that arrived twice could, with a power cut at the wrong moment, be left empty. (C)
- Resuming a merge put back a small file the user had edited since. (Rust)

Files that should not be there, or were missing:

- A game merged into a folder left a stray `param.json.ava-hold` beside `param.json`. (C)
- A finished game folder could be left without its `param.json` when syncing the folder above it failed. (C)
- Files removed from the source during a stop were still delivered when the upload was resumed, and one that had become
  a folder (or the other way round) made every retry fail. (C and Rust)
- A single-file upload to the shared folder itself wrote beside the share. It is refused. (Rust)

Hangs and lost jobs:

- An upload from an archive hung when the receiver asked for a file again. (Rust)
- A failed job could hang without telling the sender, with the small-file log off. (C)
- A job opened right after its own cancel could be accepted and then vanish; a late cancel from an ended connection
  could end the new connection's download; a job could be dropped the moment it finished. (C)
- A call made right after reading a reply could be refused as "busy". (C; the same order in Rust)
- A download can be cancelled while the other side is still listing its files. (Rust)
- A `Resume` that arrived while the job's previous run was still writing could cost it recorded progress. (Rust)
- An empty owner file, left by a full drive, locked a job out for its own device. (Rust)
- Progress text cut inside a character made an operation's status unreadable. (C)

Sessions and pairing:

- A device that was just removed could still open the pairing window with calls already sent. (C)
- Two connections made at once left two sessions for one device. (Rust)
- `Session::confirm_pairing` no longer accepts any code from a node that did not ask for one: it returns an error, and
  `confirm_trusted` is the way to accept such a node. It also gives up after two minutes without an answer;
  `confirm_pairing_within` takes another limit. (Rust)
- A device's name is cut to one short line before it is shown or logged. (Rust)
- An approval hook may wait for a person without holding up the node. (Rust)

`ava1-gen` refuses structs that contain each other: their decoders could be made to overflow the stack.

The C library builds on macOS again: a name of its own clashed with one in Apple's headers.

New in the Rust API: `Sink::discard_staged`, with a default, and `Journal::read`.

Checks: publishing needs a green CI run of the same commit on main; the ThreadSanitizer job also fails on a crash; the
C library is built on macOS and the Rust unit tests run on Windows. Passed on a PS5 (firmware 13.60): a game merged into a
folder, the same game as a new folder, an upload stopped, changed and resumed, deleted files sent again, 3,000 small
files. The power-cut cases were only simulated.

## 1.0.21

One addition to the C library. The wire format and the journal are unchanged.

- `ava1_server_cfg_t.on_rpc_fail`: an application can decide which failed RPCs are worth a log line. Without it each
  one is a line on stderr, as before, also ordinary answers like "no such folder". (C)

The 1.0.20 fix for deleted files has since passed on two PS5s, on one of them also with the node restarted in between.
The new hook itself has not been tried on a PS5.

## 1.0.20

What the 1.0.19 audit had found and left open, and tests for the fixes it shipped without. The wire format and the
journal are unchanged.

- Files deleted from a finished upload or download are sent again when the same job is run again. It used to answer
  that everything was there. Files that are still there are left alone, also when they were edited. (C and Rust)
- A finished upload to a new folder that is sent again later with a changed file list no longer fails at its end: the
  changes are made in the folder. (C)
- Both also work at once: a finished upload that is run again is taken up from its journal, where 1.0.19 answered
  "try again" for about 10 s when the files had changed. Older senders get this too, with an updated node. (C)
- A receiver too busy to read for a while no longer takes the other device for gone. (Rust)
- A piece of a file that arrives twice no longer leaves a stray `.ava-part` file beside the finished one. (Rust)

New in the Rust API: `Sink::missing`, with a default, so existing sinks need no change.

Checks: ThreadSanitizer is a required check in CI. Not tested on a PS5 yet.

## 1.0.19

An audit of the C library and the Rust crate. The main fixes have regression tests; some of the smaller ones do not.

C library, lost or wrong data:

- After a power cut, a file that could not be written back yet (a full or read-only drive, no free descriptors) was
  given up: its log, the only copy, was deleted, and the upload was still reported as finished. The log is now kept
  and the next recovery tries again; until then the job answers "try again".
- A changed file list that arrived while a write was failing could put one file's bytes into another file.
- A file edited after its upload was put back to the uploaded version when another file of that upload could not be
  settled. A file changed since is now left alone.
- An upload opened again with changed files within 10 s of its end was reported finished without sending them.

C library, crashes and hangs:

- The node could crash when a job was opened again after its recovery had failed, and when a copy issued again with
  fewer files was cancelled at once.
- A changed file list hung the job when many large files were on their way; after a quick reconnect, a message left
  from the old session could do the same.
- A lane that reconnected before the node had noticed the old connection was gone never carried download data again.
- A late download open of a session that had ended ended the download its device had just started (uploads: 1.0.18).
- A download resumed far into a very large file could fail as stalled every time: the sender now says it is still
  reading (`SkipProgress`).
- A node-local copy never ended when its buffer grant was about 8 MiB.

C library, access:

- The tickets a device gave to other consoles end when it is removed (with the sessions they opened) or blocked.
- A console this one connects to can no longer choose a session id that is in use.
- `CAP_SHARED_JOBS` is checked: without it, only the device that started a transfer can read, cancel or take it over.

C library, smaller:

- An error message that names a long non-English path no longer makes the whole answer unreadable.
- `job.parked` no longer lists finished uploads; `job.list` gives a download's totals; an operation that must not run
  twice is remembered for the full 10 minutes; `job.discard` holds the job while it deletes.
- Shared job state and stop flags are C11 atomics (they were plain or `volatile`).

Rust crate, lost or wrong data:

- `FolderHost` refuses a second job to a destination that is being written (`ERR_BUSY`), a job that belongs to
  another device, and on Windows a path with a drive letter, which reached outside the shared folder.
- A single-file job refuses a folder, and a file list is refused when a name is in it twice or when the drive takes
  two of its names for one (`Foo` and `foo`): the job was reported finished with one of the files missing.
- The last rename of a download, and new folders, are synced before the job is recorded as done.

Rust crate, hangs:

- A download whose lanes all died opens new ones; lanes that died give their ids back.
- Each side hears why the other ended a job, with its reason: an unreadable source file, a full drive, a cancel.
- `serve_download` no longer waits for ever for an opener that gave up; a dropped upload stops sending.
- A job re-attached to a busy receiver waits for it instead of failing after 10 s; a bundle never exceeds the window.
- The receiver sends `Status`; pipes and devices in a folder are skipped; a repeated `FileRetry` counts once.

Checks: `make tsan` runs the interop tests under ThreadSanitizer, in CI too. Lockfiles: serde_json 1.0.157
(RUSTSEC-2026-0649, -0650, -0659; used by tests only). Not tested on a PS5 yet.

## 1.0.18

C library:

- A `JobOpen` of a session that has ended changes nothing. Its work runs on a thread of its own, so when a device
  reconnected quickly it could come to it after the new session had opened the same job: it took the job over for the
  dead session and dropped the manifest the new one had just sent. The new sender then waited for its map until its
  10-minute limit and failed. Seen on a PS5 whose sender reconnected several times in a few seconds.
- Local copies and downloads read large files ahead: a file of 64 MiB or more is read by a thread of its own, two
  pieces ahead, while the pieces before are hashed and written. A 16 GB copy from a USB drive to the internal drive
  of a PS5 went from 120 to 94 s; to an M.2 drive, limited by its writes, nothing changes.
- Read-back: what a commit has left to read back is read by four readers that take the next 16 MiB in turn, not by up
  to eight with a far-apart share each. A read-back that falls more than 1 GiB behind the writes is left to the commit,
  and the data no longer waits for it (the pacing of 1.0.14 is still there: `rb_defer=0`). On two PS5s, 16 GB copies
  with the read-back took 1 to 6 % less time. What is read back, and compared, is unchanged.
- A drive that never drops a page from the cache (the PS5's answers EBUSY every time) is asked 8 times a job, not before
  every read.
- How a job uses its drive can be changed for a measurement without a rebuild: `AVA1_DISK`, or the build's
  `AVA1_DISK_FILE` (ava1_tune.h). Tried and not kept: one writer per file (slower in one run), direct reads for copies.
- The end-of-job line says how many files were left to their commit, and the time spent dropping pages and opening.

## 1.0.17

C library:

- Read-back while a file arrives reads in large pieces (ps5upload issue #986). With `JF_READBACK`, an
  upload to a PS5's internal SSD fell from ~178 to ~161 MB/s and swung between 80 and 200 MB/s: six
  threads each read back every ~3 MiB range a sync batch had just made durable, right behind the
  writes, at ~36 MB/s a thread, and those small reads cost the drive more than they read. Now a
  live read takes a file's durable bytes only once at least 32 MiB of them in a row (up to 64 MiB)
  lie at least 256 MiB behind the file's write front, and what is left once the front reaches the
  file's end at once. One thread reads; a second joins only while the read-back is more than half
  its pacing lag (512 MiB) behind. The rest of a file after its last byte is read by its commit in
  parallel stripes, now of 64 MiB (was 256 MiB), so the ~256 MiB left behind reads in four. Every
  group is still read back from the drive after it was made durable and compared, as before.
- Pacing counts only what the read-back fell behind beyond what it leaves there on purpose, so a
  file's end does not hold the data back. The end-of-job line gives the live reads' average size
  ("N reads of X MiB on average"), and the start line the piece sizes.
- Runtime knobs: `ava1_readback_min_bytes` and `ava1_readback_lag_bytes`, or the environment
  variables `AVA1_READBACK_MIN_MIB` and `AVA1_READBACK_LAG_MIB` (decimal MiB), read when a job's
  read-back starts. 0 and 0 read every durable range at once, as before. Not tested on a PS5 yet.

## 1.0.16

C library:

- PS5: the reopen after preallocation (1.0.14) no longer fails a job (ps5upload issue #1178). On some
  consoles every file of 1 GiB or more to an exFAT USB drive failed about 2.5 s in with EIO, and the
  preallocated part file stayed behind at full size, so the next try failed its space check. Now the
  open is tried three times; a file with the same device, inode and size is accepted even when its
  change or modification time differs (exFAT keeps coarse times), with a log line; one that cannot
  be opened is removed and made again on the descriptor that keeps it (as before 1.0.14). Only
  another file under its name (a different inode or size) still fails the file, and is left
  alone; any other failure removes the part file, which holds nothing yet. The file's log line names its filesystem (read
  before the close) and what happened: open() errno and tries, or which field differed. New test
  hook `AVA1_HOOK_PREALLOC_REMAKE` (16).
- The reopen has a runtime off switch: `ava1_prealloc_reopen_on = 0`, or the environment variable
  `AVA1_PREALLOC_REOPEN=0` (also `off`, `no`). The build's `AVA1_PREALLOC_REOPEN_OFF_FLAG` file still
  works.

## 1.0.15

Unfinished uploads (ps5upload issue #1120):

- `job.parked` (method 24) lists the caller's unfinished uploads from the node's job directories:
  root, flags, files and bytes done of the stored manifest, last write, whether a session runs it,
  and the manifest's `shape` (paths and sizes only). `job.discard` (method 25) deletes one with the
  partial files it wrote. Both answer only the device that opened the job (`JnlOpen` ext `owner`,
  written at the journal's creation and at each compaction; older journals name nobody and are not
  listed), and run only when a client calls them. A node advertises them with `CAP_JOB_RECOVERY`
  (16); the C data layer serves them.
- `JF_REVERIFY` (64), an upload `JobOpen` flag under `POLICY_VERIFY`: a resume keeps a stored
  file's progress by path and size whatever its mtime, so a job can be taken up from another copy
  of its source. A finished file counts again only when it hashes to the new root; a part-written
  one keeps its durable ranges and is checked by its root at the commit (sent again whole on a
  mismatch). Not part of the job's identity, like `JF_READBACK`.
- Rust: `ava1::parked::{list, discard, supported}` and `Manifest::shape`.
- A job another device takes over (#444) names that device in its journal at once, so the former
  device neither lists nor discards it.

## 1.0.14

C library:

- Read-back pacing (ps5upload issue #986). Where a drive cannot write and read back at the data's rate,
  the read-back fell behind and the rest was read after the last byte, alone, which on a PS5 M.2 was
  slower than the drive does both together: a 64 GB file arrived in 182 s and then read back 31 GB for
  126 s more. A job with `JF_READBACK` now holds back the credit it frees once its read-back is more
  than 1 GiB behind what it has made durable, until it is half that close again, so the job ends at
  about the time the slower of the writes and the reads would. No hold lasts more than 8 s, and one
  during which no read-back read finishes for 5 s is let go (the commit reads the rest, as before). A
  local copy's reader waits the same way. What is read back, and when, is unchanged. The end-of-job line
  says how far behind the read-back got and how long the data waited; tests can lower the limits
  (`ava1_apply_rb_pace_bytes`, `ava1_apply_rb_pace_stuck_ms`). Nothing changes on the wire.
- PS5: large files written to an exFAT drive keep their speed. On the PS5's exFAT, a file written
  through the descriptor that preallocated it slowed down more and more (a 96 GB copy to a USB
  drive fell from about 300 to 23 MB/s, ps5upload issue #1049). A new part file of 1 GiB or more
  on exFAT is now fsynced, closed and, after 2 s, opened again (same device, inode and size, or the
  file fails with EIO) before any data is written to it. The new platform call
  `ava1_platform_reopen_after_prealloc` decides it (only the PS5 says yes, for `exfatfs`); a build
  can name an off-switch file with `AVA1_PREALLOC_REOPEN_OFF_FLAG`. Idea and first patch by
  Maxym77.
- The log says more about large files and local copies: one line per part file of 1 GiB or more
  (its filesystem, how it was preallocated, how long that took, and the reopen), and a copy job
  writes its progress once a minute (every ten minutes after the first hour) with the speed over
  that minute and since the start. `ava1_platform_preallocate` now names the call that answered,
  and `ava1_platform_fs_type` names a descriptor's filesystem.

- PS5: a received file keeps the time it had on the sender. The PS5 platform set it with the
  payload SDK's `utimensat`, a bare system call stub, and the console kept the write time, so a
  skip-existing upload that compares size and time sent every file again. It now uses `utimes`
  (then `futimes`, then `utimensat`) and logs the first failure.
- Every connection that ends says why. A new `on_end` callback in the server config gets an
  `ava1_end_t` for each connection that sent at least one byte: its session and lane (0 = the
  control connection, so its record is why the session ended), a reason code (`AVA1_END_*`: the
  peer said goodbye, closed, reset the connection or sent an Error; nothing arrived for
  `dead_after_ms`; a frame slower than the rate floor; a send that stalled because the peer stopped
  reading; a protocol, authentication or pairing failure; a refused device; credit or data budget;
  out of memory; a session, connection or descriptor limit; a newer lane or session replacing it; a
  hangup; the server stopping), the errno or code behind it, the peer's address and name, how long
  it lived and how long since its last byte. `ava1_end_format` makes it one line;
  `ava1_server_end_note` lets the data hooks say why they refuse a frame. Connections refused in the
  accept loop (a limit, no descriptor left) get a record too, at most one a second. Nothing on the
  wire changes.

Rust crate:

- `Session::session_id()`: the id the server gave the session, to match a server's records of it.

## 1.0.13

Fixes from an audit of what a peer can make a node do. The wire format and what is written on disk do
not change; a correct peer sees no difference.

C library:

- A FileRoot that arrives while a new manifest of the same job is being taken up waits for it. Before,
  it could be written into a large-file state the job thread had just freed (a use-after-free).
- A download `JobOpen` starts over only a download of its id, and only this device's or one no session
  drives. Before, it freed whatever job had the id: another device's upload, a copy, a send to another
  console. Another kind of job under the id is refused with `ERR_PROTOCOL`, another device's running
  download with `ERR_UNKNOWN_JOB`.
- An upload whose commit or end failed on an I/O error (a rename, a folder sync) resumes from its
  journal. Before, the journaled `Done(ERR_IO)` answered every later `JobOpen` with "all done" and the
  same failure. Only `OK`, `ERR_EXISTS` and `ERR_CROSS_DEVICE` end a job for good, as for a job still in
  memory; journals written by older versions resume the same way.
- A sender's `JobMap` is read against the manifest: each done file once, durable ranges inside a file
  and no more of them than it has groups. A map that names more ends the job with `ERR_PROTOCOL`
  (before, the pages were stored as they came).
- A FileRoot, ManifestEnd or Resume waiting in a job's inbox is kept at its own size, not as the 64 KiB
  frame it may come in.
- The download sender uses at most 64 MiB of window, whatever it is granted (its frames in flight stay
  in memory until their `Received`).
- A device blocked by the `refused` hook stays blocked when its ClientInfo carries a token: only a
  ticket this node holds for the key skips the device rules.
- A merge refuses (`ERR_PATH`) a manifest that names both a file `P` and `P.ava-part` in any letter
  case: `P` is written through `P.ava-part`, so the two shared one file. Refused before the manifest is
  stored or journaled. `ava1_mstore_part_clash`.

Rust sender:

- The receiver (`LocalSink`) refuses the same `P` + `P.ava-part` manifest in a merge, and runs the
  manifest checks that need no disk (`Sink::check`, new, default none) before it writes the job's
  journal and stored manifest. Before, a merge download of such a tree reported success with the two
  files mixed, and a refused manifest was journaled first. `manifest::part_name_clash`, `PART_SUFFIX`.
- `Need::add_page_bounded` reads a map against the job's manifest, and the sender uses it; a `Durable`
  naming files past the manifest ends the job with a protocol error. `RangeSet::len` and `is_empty`.

## 1.0.12

Read-back progress, and no second read-back of a resumed file in the same process. The wire format gains one
optional field (old peers skip it); nothing changes on disk.

C library:

- Read-back: a job taken up again from its journal in the same process (a Stop then a resume, a failed job
  resumed, a job parked past its age) no longer reads back what its earlier run already read back. The
  process keeps each unfinished large file's read-back ranges when a job is destroyed, with the identity of its
  part file and outboard (device, inode, size, modify and change times), and the next run counts those ranges
  as read back when they are still durable by the journal and both files are unchanged. A file written in
  between, one whose read-back found it wrong, and any job after a restart are read back whole as before
  (§13.5). Before, a 156 GB part file resumed after a stop was read back again, mostly after its last byte:
  minutes of "finishing" with the upload done.
- `Status` carries ext `readback_left` (tag 6) for a job with `JF_READBACK`: the bytes of its unfinished
  large files not read back yet, counting the commit's read-back as it goes, so a sender can show the
  read-back after the last byte as progress.
- A write of file data that failed part way over bytes already read back takes them out of what was read
  back, as a write that succeeds does.

Rust sender:

- `Progress::readback_left` holds the receiver's last `readback_left` (0 when it sends none).

## 1.0.11

Read-back of a resumed file while it arrives. Nothing changes on the wire format, on disk or in the
public API.

C library:

- Read-back: a large file resumed from the journal (a stop and a resume, a restarted node) had what it
  held durable from before read back only after its last byte, while the sender had nothing left to
  send; for a big file that was minutes of finishing with the upload done. Those bytes are now read
  back while the rest of the file arrives, like the bytes of this run, and one that reads back wrong
  still has the file sent again (§13.5).

Rust sender:

- A cancel while the up-front free-space check runs ends the job at once and tells the receiver. It
  used to wait for the check's answer first.

## 1.0.10

Fixes from a review of the read-back added in 1.0.8 and 1.0.9. Nothing changes on the wire format, on
disk or in the public API.

C library:

- Read-back: a block of a large file that was sent twice (a duplicate chunk),
  with the second copy written while the first was still being made durable, was read back before
  the second copy was on the drive and not again. It is now read back again once the second copy is
  durable, as §13.5 says, so a fault in that second write is found.

Rust receiver:

- A `JobOpen` with a flag the receiver does not know is refused with `ERR_PROTOCOL`, as §11.8 says
  and the C node does. It used to be accepted and the flag ignored, so a client that asked a Rust
  node for read-back (`JF_READBACK`) was not told it would not get it.

Other:

- `docs/c-library.md` says how a node offers read-back (`AVA1_CAP_READBACK`).
- The Rust tests remove their temp folders when they finish (a full run left about 1 GB behind).
- `toml` 1.2.1 and `cc` 1.11.1 (build and code-generation dependencies).

## 1.0.9

Read-back while the file arrives. Nothing changes on the wire format.

C library:

- The read-back now runs while a large file arrives: each part is read back as soon as it is safely on
  the drive, and only what is left (usually the last few MiB) is read after the last byte. It used to
  read every file again from the start after its last byte, which added about 30% to a large transfer
  (19.5 s on a 4 GiB file on a PS5 Pro). It runs on 6 threads of its own, so a busy upload does not
  hold it back, and it backs off to one read at a time while the incoming data waits to be written.
- The read-back now reads from the drive, not from memory. Read right after it was written, a file is
  still in the system's cache, and a check against that copy cannot find a fault on the drive. Each
  part is now dropped from the cache before it is read, and read with direct I/O where the system
  allows. The log says once per job which method is in use, or that the read may come from the cache
  (macOS has no way to drop it).
- A mismatch is still handled when the file is finished, as before. The read after the last byte uses
  8 threads of 8 MiB reads. The end-of-job line says how much was read back while files arrived (with
  how many ranges and reads that took), how much after, and how long the threads spent reading and
  hashing.
- Measured on a PS5 Pro, 4 GiB to the internal drive: 60.4 s with the check, against 83.5 s for the
  1.0.8 check and about 62 s with no check at all.

## 1.0.8

Read-back verification. Nothing changes on the wire format: the receiver advertises a new capability bit, and a sender that sets the new job flag gets the check.

C library:

- Read-back (`JF_READBACK`, `CAP_READBACK`, SPEC.md §13.5): on request, the receiver reads each large
  file back from its drive before it commits it and checks it against what it received. A file whose
  bytes on the drive differ is sent again; after 3 such tries the job ends with `ERR_VERIFY`. Every
  mismatch is logged to stderr and the event log, and the end-of-job line reports the files, bytes and
  time read back. Older receivers do not advertise the bit and never see the flag.
- A large file is read back on up to 8 threads in 8 MiB reads, and the end-of-job line says how much of
  that time went to reading and to hashing (on a PS5 the drive is the limit: 4 GiB in about 20 s).

## 1.0.7

Fixes from a review of both implementations. Nothing changes on the wire format, on disk or in the
public API.

Both servers:

- A device that opened handshakes and never finished them held one of the 16 session slots
  each until the handshake timed out, so 16 of them locked every paired device out. A slot is
  now taken only once the device has proved its key.

Rust server:

- A transfer frame sent before pairing finished was ignored and the session stayed open. It is
  now answered with `ERR_NOT_PAIRED` and the session ends, as the spec says and the C node does.

Rust receiver:

- A large file whose check failed and that the sender resent at once could be thrown away
  after it arrived, and the job then waited forever. The resend is now kept.
- In an ordered download (a zip, a relay), a file whose check failed was never accepted again
  when resent: the job waited forever. It is now taken from the start again.
- Sending into a folder that already exists no longer writes through a symbolic link: a link
  where a folder, a file or its `.ava-part` goes ends the job with `ERR_PATH` instead of
  writing outside the folder. Files that are already there are still replaced, as before.
- On Windows, a path with `\` or `:` in it (a drive, an alternate data stream) is refused with
  `ERR_PATH` instead of being written outside the folder.

C library:

- An upload or copy into an existing folder could write outside it: a file whose parent
  folder was a symbolic link in the destination (and not listed in the manifest) was written
  wherever the link pointed. The job now ends with `ERR_PATH` when any folder on the way is a
  symbolic link or a file.
- A download or console-to-console send whose source is relative or has a `.`, `..` or empty
  part is refused with `ERR_PATH`, the same rule uploads and copies already had.
- A single-file job whose manifest is not exactly one file is refused with `ERR_PROTOCOL`
  (SPEC.md §11.8); a second file would have overwritten the first.
- Saving the identity and the paired devices no longer reuses a leftover `.tmp` file (whose
  permissions it kept, or a link it followed), and syncs the folder after the rename, so a
  power cut cannot bring back an unpaired device or lose a new identity.
- Giving back a pairing guess no longer makes the address the first one dropped from the
  pairing table, which reset its limit on new pairing sessions.

## 1.0.6

Nothing changes on the wire, on disk or in the public API.

- Rust sender: a lane the governor closed because it wanted fewer lanes counted as a stalled
  lane. The next tick then dropped another lane and halved the chunk, which closed another lane:
  one failed lane probe took a job down to one lane and 1 MiB chunks, resending every closed
  lane's frames on the way, and the probes that followed did it again. On a shared 12 MiB/s link
  (`resume_perf`, `AVA1_BENCH_LINK=12`) a 384 MiB upload went from 9.4 to 12.1 MB/s fresh and
  from 8.0 to 11.5 MB/s resumed, holding 4-6 lanes instead of falling to one. The lane the
  governor retires is now the one with the least in flight.
- `ava1-chaos`: `link_bytes_per_sec`, one link every connection queues for (a Wi-Fi network).
- `ava1-ctest`: `resume_perf`, a by-hand probe of a large upload fresh and resumed.

C library:

- The server's accept loop replaces its listening socket after the process was frozen (a clock
  gap over a 5 s window) or after 3 s of failing `poll`/`accept`. A PS5 helper left its listener
  dead on the network after rest mode.
- `ava1_thread_set_start_hook`: every thread the library starts runs an embedder hook first.
- "write failed" names the file and the reason; "cannot create <folder>" adds the reason.

## 1.0.5

The repository history, squashed to one commit by the maintainer's account. No code changes;
nothing changes on the wire, on disk or in the API.

## 1.0.4

A fix for a transfer that is cancelled and resumed on the same session. Nothing changes on the
wire or on disk.

- A resumed job could stop for good after sending everything: frames of the cancelled run still
  on the wire reached the resumed run (same job id, same session), and their `Received` echoes
  carried the same frame numbers the new run had just given its own frames, so a frame that never
  arrived counted as delivered and was never sent again. Frame numbers now come from one counter
  per process in both senders (Rust `send.rs`, C `ava1_send.c`), so a run never reuses another
  run's numbers. Present since 1.0.0.

## 1.0.3

The logo, on crates.io and docs.rs. No code changes.

- A logo: the AVA1 mark and name in `branding/` (SVG masters, PNGs, `scripts/brand-assets.py`),
  shown in the READMEs and as the docs.rs logo and favicon.
- Issue and pull request templates, CODEOWNERS, and the Ko-fi and Discord links (README,
  `.github/FUNDING.yml`).

## 1.0.2

The known limits of 1.0.1, fixed. Nothing changes on the wire or on disk, and the public API only
grows.

Fixes, Rust:

- A job directory is also locked across processes (an advisory lock on `<job dir>/run.lock`),
  so two programs sharing one jobs directory never run the same job at once; 1.0.1 locked it
  within one process only.
- A frame that overran its credit is answered on the lane it came on: a lane joined since on
  the same id is no longer told `ERR_CREDIT` or closed for it.
- `Progress::phase`, `skip_done_bytes` and `skip_total_bytes` now report a sequential source's
  resume skip (a 7z folder or solid RAR decoded and discarded up to what the receiver lacks):
  `phase` is the new `PHASE_SKIP` from the start of the pass until every discarded byte is
  counted, then `PHASE_SEND`. The total is the held groups of partly durable files plus what
  the new defaulted `SeqSource::bytes_to_skip` returns; a source that keeps the default
  (`None`) leaves its own discards out of both counters.

Documentation:

- Comments and docs no longer cite private planning documents; the crate's front page notes
  that a crate on Rust 2024 writes `ava1::r#gen`.

## 1.0.1

Fixes, speed-ups, documentation and release work. Nothing changes on the wire or in the journal
and pack-log formats: either side of this release works with the other side of 1.0.0.

Fixes, Rust:

- A folder download retried right as the first attempt finished could fail with "appeared during
  the download" and leave the files in `.ava-part`. One receiver now runs per job directory at a
  time, and a resume keeps the staging decision its journal recorded.
- The receiver bounds a manifest as it arrives (consecutive ids, at most 4,000,000 entries, as
  the C node already did), gives up on a manifest that never comes, and honours `JobCancel`
  while waiting for it.
- A duplicate small-file record that arrived while the first copy was still being written or
  synced could truncate and rewrite a file the journal already called durable; it is skipped.
- A lane that overruns its credit is closed after `ERR_CREDIT`, not only told.
- The sender keeps draining acknowledgements and credit while a lane opens or settles, instead
  of stalling the whole job for up to 20 s; a burst of `FileRetry` no longer starts a reader
  set per retry.
- Pack-log segments found at recovery are removed once swept, and appending after recovery no
  longer fails on a read-only segment; a pack log never overwrites a segment it did not
  recover.
- `Ava1Error::Refused` no longer claims the other device refused when the refusal was local; a
  Pong that echoes no Ping of ours no longer sets the RTT; a loaded identity secret is wiped.

Fixes, C:

- A session whose Welcome could not be sent kept its slot until restart: a few connection resets
  could block pairing or every client.
- A manifest replaced mid-job could race the lane feeder (use-after-free); a late `JobMap` could
  race the download reader.
- A worker could deadlock committing a file it was opening; a reset could truncate another
  file's part file; directories made for a file's path, and a new job's directory, were not
  synced; a short journal write could hide later records; a failed sync after compaction left
  appends on the old journal; deep staged trees were never collected.

Faster:

- C: CRC-32C is table-driven (about 9x); small files through the pack log run about 4x faster.
- Rust: a resumed job's setup no longer blocks the runtime (about 5x faster on a 512 MiB resume);
  bundles encode without copying their records; frames are read without zero-filling first.

Documentation and release:

- Rust: every public item is documented, the crate's front page has an overview and a
  quickstart, and `missing_docs` is enforced. The schema takes an optional `doc` for each entry,
  which `ava1-gen` writes into the generated Rust and C. Generated Rust now opens with a module
  doc: `ava1-gen --check` reports an extension's files as stale until they are regenerated once.
- The crates declare their minimum Rust version (1.89), and CI builds with it.
- Releases publish to crates.io through trusted publishing (see CONTRIBUTING.md).
- `manifest::PathError` has a new variant, `TooMany`.

## 1.0.0

The first release as a standalone library. The protocol has carried every transfer in
[ps5upload](https://github.com/phantomptr/ps5upload) since its 6.0 release; this release moves it
into its own repository, unchanged on the wire.

- The core schema (`schema/ava1.toml`) holds the protocol only. Applications describe their own
  methods in an extension schema, and `ava1-gen --ext <name>` generates their Rust and C codecs
  on top of the core ones. Method numbers 1–3 and 16–31 are the protocol's; 4–15 and 32 and up
  are the application's.
- C: `job.run` operations are registered by the application (`ava1_op_register`,
  `ava1_op_register_ex` with `AVA1_OP_ONCE` for operations a repeat must not run twice). File
  paths the library used to assume are set by the application: `ava1_events_set_path`, and the
  `AVA1_TIMING_FLAG` / `AVA1_LOG_SMALL_OFF_FLAG` build defines.
- Rust: diagnostic lines go through `ava1::diag::set_sink` (standard error by default).
- Environment variables are `AVA1_TIMING`, `AVA1_LOG_SMALL`, `AVA1_LANES`, `AVA1_CHUNK` and
  `AVA1_LANES_FIRST`.
- Examples: `send_folder` (both ends in one process), `send_to_node` (a client that pairs), and a
  complete C node (`examples/c/node.c`), tested against each other in CI.
- Licensed MIT OR Apache-2.0.
