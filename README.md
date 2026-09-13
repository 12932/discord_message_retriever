# What

`dmr` retrieves (downloads) messages from Discord, given a guild, channel, or DM, as JSONL:
one message object per line, exactly as the API returned it. A message is just under 1 KB of
JSON; the logs are zstd-compressed by default, which shrinks a real log about 22x.

It is a single static binary - no runtime, no Python, no system libraries - and every
file it reads and writes is the same as the Python tool it replaced: existing `logs/`,
`.data/`, `attachments/`, `emotes/` and `stickers/` directories carry over untouched.

# Setup

Download the binary for your platform from the releases page, or build it:

```sh
make build            # ./dmr, CGO_ENABLED=0, pure Go
go install ./cmd/dmr  # into $GOPATH/bin
```

`ffmpeg` is an optional extra, needed only for video thumbnails when downloading
attachments. Everything else works without it.

```sh
brew install ffmpeg
```

The Discord token is read from the `DISCORD_TOKEN` environment variable - it is not stored
in the source.

```sh
export DISCORD_TOKEN='your-token-here'
```

# Commands

One binary, one subcommand per job. If you are coming from the Python tool:

| Before | Now |
|---|---|
| `discord-message-retriever <id> json <type>` | `dmr retrieve <id> <type>` |
| `discord-message-retriever <id> txt <type>` | `dmr retrieve <id> <type>`, then `dmr export text <log>` |
| `discord-log-topup <log>` | `dmr topup <log>` |
| `discord-log-diff <log>` | `dmr diff <log>` |
| `discord-message-deleter <log> <ids>` | `dmr delete <log> <ids>...` |
| `discord-attachment-rescue <jobfile>` | `dmr attachments rescue <jobfile>` |
| `discord-attachment-compress` | `dmr attachments compress` |
| `discord-attachment-reindex` | `dmr attachments reindex` |
| `discord-attachment-verify [--list]` | `dmr attachments verify [--list]` |
| `discord-emote-download <log>` | `dmr emotes download <log>` |

Every flag keeps its name. `dmr <command> --help` lists them.

# Usage

```sh
dmr retrieve <id> <guild|channel|dm> \
  [--after TIME] [--output-dir DIR] [--no-compress] [--download-attachments] \
  [--no-download-emotes] [--exclude-channel ID] [--exclude-name TEXT]
```

`--after` takes any of three forms:

| Form | Example |
|---|---|
| a Discord message id | `1380972639073472543` |
| an absolute date | `2023-01-01` |
| a relative phrase | `2 months ago`, `1 day ago`, `3 hours ago` |

The message id is the most precise of the three, and the one a log already gives you:
paste back the id of the last message you kept and the run resumes exactly after it. Ids
are used as-is rather than converted to a time and back, so the message you name is never
re-fetched. Phrases of a day or coarser are floored to midnight UTC, which keeps a
re-run's cursor stable; anything finer is taken literally, so `3 hours ago` means three
hours rather than the start of today.

`--download-attachments` is covered in its own section below, along with the flags that
tune it. Custom emotes and stickers are collected by default and need no flag; see
[Emotes and stickers](#emotes-and-stickers) for how to turn that off.

Examples:

```sh
# One channel
dmr retrieve 600000000000000010 channel

# A whole guild, last two months only
dmr retrieve 60000000000000009 guild --after '2 months ago'

# Resume exactly after a message you already have
dmr retrieve 1500000000000000011 channel --after 1380972639073472543 --download-attachments
```

Logs are written to `logs/` as `discord_log_<id>_<name>_<timestamp>.jsonl.zst`; pass
`--no-compress` for plain `.jsonl`. Every other command reads either form, and also the raw
zstd files 7-Zip produces (a `.7z` container is not raw zstd and is refused with a clear
message).

Threads are included. A guild run lists every active thread plus each channel's public
archived threads and fetches them like channels - which is also what makes forum and
media channel content reachable, since forum posts *are* threads. A channel run picks up
that channel's threads the same way. Private archived threads are the one gap: listing
them needs per-channel membership queries, so they are not covered. If a thread listing
fails mid-run the messages still arrive, but the run reports itself INCOMPLETE and exits
non-zero rather than posing as a full archive.

`--output-dir` puts logs somewhere else; `--output-dir ''` writes to the working directory.
The directory is created on the first line actually written, so a run that retrieves
nothing leaves no empty directory behind.

Every run ends by logging the absolute path and size of what it produced, so there is no
guessing which of several dated files was the one just written:

```
Log written (3.5 KiB): /home/you/archive/logs/discord_log_100_general_2026-07-28_07_58_26.jsonl.zst
```

That report is printed even when the run exits non-zero - a truncated or interrupted run
still wrote a file, and that is exactly when you need to know where it went.

## Text output

The old `txt` format is gone as an output mode and lives on as an extraction:

```sh
dmr export text logs/discord_log_....jsonl.zst            # to stdout
dmr export text logs/discord_log_....jsonl.zst --output chat.txt
```

JSONL carries strictly more information than text, and a text rendering can always be
extracted from a JSONL log after the fact - the reverse is impossible. The extraction merges
every channel chronologically. Channel names are not recorded in a log, so the channel id
stands in for the name.

## Compressed logs

Logs are written as zstd frames at level 3, which shrinks a real 40 MB log to under 2 MB at
several GB/s. A frame is closed every 1,000 messages or 4 MiB, so a hard kill loses at most
that much rather than the whole buffered stream. Appending (`dmr topup`) writes further
frames; readers take a multi-frame file in their stride, and one that ends in a torn frame
is read up to the tear.

Before appending, a top-up cuts any torn final frame away - a zstd decoder cannot
resynchronise past a torn frame mid-stream, so leaving it would make everything appended
after it unreadable - and adds a one-byte `\n` frame only if the last complete frame ends
mid-line. On a clean log that is a no-op, which is what keeps "nothing new leaves the log
byte for byte unchanged" true.

Casual `grep`/`less`/`tail` on a compressed log becomes `zstdcat file | grep`.

# Skipping channels

A guild usually has a channel or two not worth archiving - a bot-spam dumping ground, a mod
log with a hundred thousand entries. `--exclude-channel` and `--exclude-name` leave them out
before a single message is fetched, and both repeat:

```sh
# By id (right-click the channel -> Copy Channel ID, with Developer Mode on)
dmr retrieve <guild> guild --exclude-channel 123 --exclude-channel 456

# By name - any channel whose name contains the text, case-insensitive
dmr retrieve <guild> guild --exclude-name mod-log --exclude-name spam
```

Excluding a channel takes its threads with it, so a forum channel left out this way drops its
posts too. Id exclusion is exact and needs no channel names, so it works even where the
listing cannot be read; name exclusion is a case-insensitive substring matched against the
guild's channel listing, and it matches top-level channels only - a thread is skipped via its
parent, never by its own name. Whatever is skipped is reported, so an over-broad substring
shows up rather than quietly taking more than you meant.

The same two flags work on `dmr topup`, where they do double duty: a channel you have
decided not to keep is dropped whether it is already in the log **or** newly discovered - so it
does not come back on the next run. Both flags apply to whole-guild runs and top-ups; a
single-channel run you named explicitly is never filtered. Name exclusion needs the guild
listing to resolve names, so a run that cannot read it falls back to the ids alone.

# Attachments

`--download-attachments` also saves what was posted, compressed hard enough to be worth
keeping:

```sh
dmr retrieve 600000000000000010 channel --download-attachments
```

Images are transcoded to AVIF at quality 40 / effort 8, videos are reduced to their first
frame as AVIF, and anything else (audio, archives) is saved byte-for-byte.

Storage is content-addressed and deduplicated. A file lands at
`attachments/blobs/ab/abcd….avif`, named by the SHA256 of the bytes that were *downloaded* -
so the same image posted by five people is stored and encoded once, not five times. See
[Deduplication](#deduplication) for what that buys and what it costs.

The store is shared by every run, across guilds and channels alike, and a re-run finds what
earlier runs already fetched and skips it without spending a URL.

**This cannot be done after the fact.** Discord's CDN links are signed and expire about a
day after they are issued, so attachments have to be pulled during the run that fetched
the messages. There is no back-fill tool, and there cannot be a useful one - but
`dmr topup` takes the same flags, since it is also a live fetch.

Downloading is urgent; compressing is not. The moment the bytes are on local disk the
clock stops, and the design follows that asymmetry in two decoupled stages:

1. **Download, in the background while messages are fetched.** A small pool of workers
   spends the signed URLs as pages arrive, so the gap between receiving a link and using it
   is seconds rather than the length of the run. Raw image bytes land in a spool directory,
   `attachments_to_be_compressed/`, beside the final one. Videos are never downloaded:
   ffmpeg reads the URL directly and stops once it has the first frame, so a 300 MB upload
   costs a few MB of transfer; the frame is spooled as PNG. Anything that is neither image
   nor video needs no compression and goes straight to `attachments/`.

2. **Compress, whenever convenient.** After the walk (or later - see below) a pool of
   workers, one per core, sweeps the spool and encodes each file to AVIF in the final
   directory, deleting the spool copy once its fate is settled. Nothing in this stage
   touches the network, so it can be interrupted at any point and resumed with zero loss.

A spool entry is named by its content digest and nothing else, so two copies of one image
collapse onto a single entry before either is encoded.

| Flag | Default | |
|---|---|---|
| `--attachment-quality` | 40 | AVIF quality, 0-100 |
| `--attachment-effort` | 8 | 0-10, matching the squoosh.app slider |
| `--attachment-workers` | one per core | parallel compression workers |
| `--attachment-max-bytes` | 50 MB | skip larger downloads; videos are exempt |
| `--attachment-dir` | `attachments` | store them somewhere else |
| `--defer-compression` | off | download only; compress later at leisure |
| `--avif-encoder` | `builtin` | `builtin` (pure Go) or `avifenc` (subprocess) |

## The encoder

The built-in encoder is libavif and aom compiled to WebAssembly and run inside the binary,
which is what keeps `dmr` a single pure-Go artefact with no system library to install. It
produces the same AVIF at the same settings, but slower: on a 2160x2880 photo it takes
about 40 seconds per image at effort 8, against a few seconds for a native build. That is
fine for a channel's worth of images overnight and a poor fit for archiving a whole guild's.

`--avif-encoder avifenc` hands the encode to libavif's `avifenc` command instead (`brew install
libavif`), at native speed. Or lower the effort: `--attachment-effort 4` is roughly ten
times faster in the built-in encoder for a modest size cost. Either choice can be made
later, because compression is a separate stage: download now with `--defer-compression` and
sweep the spool with `dmr attachments compress --avif-encoder avifenc` when it suits.

## Deduplication

Identical attachments are stored and encoded once. The key is the SHA256 of the
**downloaded** bytes, not of the AVIF they become, which matters twice: an encoder upgrade
cannot churn a single key, and "have we already compressed this?" is answerable *before* a
core is spent on it.

What this does and does not save:

- **Saves the encode.** The expensive part, and the point of the exercise.
- **Saves the storage.** One blob, however many messages reference it.
- **Does not save the transfer.** Discord's CDN returns no `etag`, `content-md5` or
  `digest` on any request shape, so a duplicate cannot be recognised until it has arrived.
  Its URL is spent either way.

Because a blob's name says what it contains and not who posted it, an append-only index
beside the store records the mapping:

```
attachments/blobs/3f/3f8a91c4….avif      # the bytes, once
attachments.index.jsonl                  # attachment id -> digest, one line per reference
```

The index is the only sidecar in the project that is a source of truth rather than an
optimisation, and it is handled accordingly. Entries are appended **after** the bytes are
committed, never before: a crash in between therefore leaves a blob nobody claims - bytes
intact, attribution lost - rather than a record claiming success for a blob that is not
there, which resume would trust forever. The exposure is bounded by the in-flight download
limit rather than by the length of the run.

It is authoritative for attribution but only *advisory* for resume, so a lost line costs a
re-download and a re-hash rather than an attachment. That is what makes it safe to delete.

```sh
dmr attachments verify          # do the index and the store agree?
dmr attachments verify --list   # and name every disagreement
```

`verify` exits 1 when it finds an orphan blob or a dangling entry, so it can be run from
cron.

### Upgrading an existing attachment directory

Attachments stored before content addressing are named `<message_id>_<attachment_id>.<ext>`.
They stay exactly where they are - moving a large archive to rename it would be a long, risky
no-op - but they need index entries, or a later run will fetch and store them a second time
under their content hash:

```sh
dmr attachments reindex
```

Run once, idempotent, and it moves nothing. Those files are already *encoded* AVIF, so their
hashes could never match a freshly downloaded original: they are outside the dedup domain by
construction, and the tool deliberately does not hash them.

### One caveat, for videos

A video is never downloaded - only its first frame, extracted by ffmpeg - so the hashed
bytes are that frame's PNG. libpng output is not guaranteed identical across builds, so
video keys are only stable for as long as the ffmpeg build is. Images are unaffected. A
re-posted video costs a frame extraction regardless, since its key is unknowable without
one.

## Compression is interruptible and resumable

The spool holds original bytes that are already safe on local disk, so compression has no
deadline at all. Ctrl-C in the middle of it loses nothing; pick it up whenever with:

```sh
dmr attachments compress
```

Re-run it until it reports an empty spool - it always converges, because a spool entry is
deleted only after its bytes exist under a final name. `--defer-compression` makes the
deferral deliberate: archive server after server back to back, spending every link while
it is fresh, then run one big encode overnight. The trade is disk: spooled originals run
several times larger than their eventual AVIFs, so do not defer indefinitely.

A run cut short is resumed by simply running it again: anything already fetched -
finished, kept-as-original, or still spooled - is left alone, so only what is missing
gets pulled. Writes are atomic - staged as `.part` and renamed only when complete - so
even a hard kill or power cut cannot leave a half-written file that a resume would
mistake for a finished one. Download failures are recorded in `attachments.failed.jsonl`
beside the directory as they happen and make the run exit 1 - but retry soon, before the
links expire.

Because downloads run alongside the walk, a Ctrl-C finds most of them already done. The
unresolved tail - jobs still in flight or never started, signed URLs included - is saved
to `attachments.rescue.jsonl` instead of being dropped. Fetch them with:

```sh
dmr attachments rescue attachments.rescue.jsonl
```

Run it within about a day, while the links are still valid; it needs no Discord token,
skips anything already stored, and also accepts `attachments.failed.jsonl` as input to
retry recorded failures directly. With `DISCORD_TOKEN` set it will also ask Discord for a
freshly signed URL when a stored one has already expired. This matters most for `dmr topup`,
which appends by default: the log's cursor has already moved past the fetched messages, so
no later top-up would ever see those URLs again.

## Conversion fails safe

Compression is best-effort and never a condition of keeping the file. If a spooled image
will not convert - a corrupt upload, a format neither the built-in decoders nor ffmpeg can
read - the original bytes are stored unchanged instead, under a suffix sniffed from the
bytes themselves (`.bin` when nothing can identify them, which is the honest answer), and
the run reports `kept-original` with the reason:

```
Kept 3f8a91c4… uncompressed; would not convert (image: unknown format)
```

The link those bytes came from is long dead by compression time, so discarding them would
lose the attachment permanently. A kept original counts as done: it does not fail the run,
and a later run will not retry a conversion that is never going to work. This covers video
frames too.

The one case that does *not* fail safe is a video whose first frame cannot be read at
all. ffmpeg reads it over the network, so when that fails there are no bytes in hand -
keeping the original would mean downloading the whole video, which is the thing this is
designed to avoid. Those are reported as `failed`.

ffmpeg is optional and only needed for video thumbnails; without it on `PATH` videos are
skipped with a warning rather than failing the run. EXIF is not carried into the output,
so GPS coordinates on phone uploads are dropped.

## TODO: what to do with oddball attachments

Anything that is neither image nor video - audio, zip archives, binary blobs, unrecognised
extensions - is currently stored verbatim, uncompressed. **This is not a settled decision.**
Options if it becomes a problem, none of them chosen: transcode audio to Opus; keep the
metadata and drop the bytes; an allowlist of types worth keeping verbatim; or leave it and
rely on `--attachment-max-bytes` to bound the damage. The classification lives in
`Classify()` in `internal/attachments/attachments.go`.

# Emotes and stickers

A message that is nothing but `<:forsenScoots:1053336389900582952>` is unreadable without
the image, so the custom emotes and stickers the messages refer to are saved alongside
them. One flag covers both, and **it is on by default** - for a first retrieval and for
every top-up alike.

```sh
# Nothing to pass: the walk collects them
dmr retrieve 60000000000000009 guild
dmr topup logs/discord_log_....jsonl.zst

# Opt out
dmr retrieve 60000000000000009 guild --no-download-emotes

# Or fill the gap from a log you already have - no Discord token needed
dmr emotes download logs/discord_log_....jsonl.zst
```

Default-on where `--download-attachments` is not, and the asymmetry is the point.
Attachments are an open-ended bet on bandwidth and disk that only you can size; a guild's
whole emote set is a few thousand files of a few KB, fetched once and skipped by an id
lookup ever after. A run that meets no emotes builds no pool, opens no connection and
leaves no empty `emotes/` behind, so the default costs nothing when it is not wanted.

Files land flat in `emotes/` and `stickers/`, named `{name}_{id}.{ext}` - for example
`emotes/forsenSkol_1474647148015648838.webp` and `stickers/Wave_749054660769218631.json`.
That matches the naming used by the standalone Rust downloader, so the two can share a
directory. Characters that cannot appear in a path (`\ / ? : < > | * # "` and control
characters) become `_`, one for one; unicode and spaces are kept. On macOS and Linux
trailing spaces survive too, for parity with the reference; on Windows, which cannot open
such names, trailing spaces and dots also become `_`. Lookups key on the id, so the two
spellings never cause a second download.

Everything is found in the messages themselves - the inline `<:name:id>` markup and each
message's reactions - rather than from the guild emoji endpoint. That costs no
rate-limited requests and works on a log from a guild you have since left.

Two rules in the fetch prevent silently storing a worse version of an asset:

- **Animated emotes try GIF, then WebP, then PNG.** Discord answers 415 for some animated
  GIFs while still serving an animated WebP, so asking for the PNG earlier would succeed,
  raise nothing, and store a single frame.
- **Stickers switch on their declared `format_type`, never probing.** An APNG sticker also
  serves valid Lottie JSON, so a probe would store a vector animation for a raster
  sticker and never notice. Lottie stickers are saved as raw Bodymovin `.json`.

Re-running is cheap and safe. Whether an id is already stored is answered from a single
directory read per directory held in memory for the whole run, keyed on the id alone - so a
renamed emote is not downloaded twice, an emote saved as `.webp` last run never re-requests
the `.gif` that was never there, and a repeated emote costs one map lookup.

| Flag | Default | Meaning |
|---|---|---|
| `--download-emotes` / `--no-download-emotes` | **on** | save emotes and stickers as well |
| `--emote-dir` | `emotes` | where emotes go |
| `--sticker-dir` | `stickers` | where stickers go |
| `--emote-workers` | 32 | parallel downloads |

Failures are appended to `emotes.failed.jsonl` / `stickers.failed.jsonl`. An emote that has
been deleted from Discord is reported as `unavailable` rather than failed, and does not
fail the run - a re-run would give the identical answer.

# Incremental top-ups

`dmr topup` fetches only what has been posted since an existing log was taken.

```sh
dmr topup logs/discord_log_....jsonl.zst                        # grows the log in place
dmr topup logs/....jsonl.zst --download-attachments             # and their attachments
dmr topup logs/....jsonl.zst --no-append                        # snapshot; log untouched
```

**The log is grown in place**, which is what makes "the log is its own state file" true -
the cursor only advances if the new messages land where the next run will look for them.
Run it again tomorrow and it fetches exactly what tomorrow added. A plain `.jsonl` log
stays plain; a `.zst` log gains frames.

`--no-append` writes a separate dated `logs/discord_topup_*` instead and leaves your log
alone. Useful for a one-shot look at what is new, but it is a snapshot and not an archive:
it records the channels that had something new and says *nothing at all* about the ones
that did not. Point a later top-up at that snapshot and every quiet channel is missing
from it, so each is treated as a channel never seen before and read from its creation.

It takes the same `--download-attachments` flags as `retrieve`, into the same
`attachments/` store, and collects emotes by default.

The log is its own state file. Each channel's newest recorded message id becomes the
cursor for that channel, so there is no sidecar checkpoint that can drift out of sync
with what is actually on disk, and re-running is a no-op when nothing is new.

Idle channels are not searched. The planning probe already fetches each channel's object,
and its `last_message_id` says whether anything has been posted past the log's cursor; when
nothing has, the search-count request - the most aggressively rate-limited call in the run -
is skipped and the channel's estimate is simply zero. The verdict gates nothing: the channel
is still fetched, and the fetch is the ground truth. `--recheck-all` forces the search
everywhere.

A run that finds nothing new leaves the log byte-for-byte unchanged.

Discovery is automatic: every run also looks for channels and threads the log has never
seen and reads them from their creation. That covers channels and threads created since
the log was taken, and - because "new" means "not in the log" - channels you could not read
back then and have since regained access to.

Exits 1 if any channel was left incomplete or discovery could not be completed, so
re-running until it exits 0 is safe and converges.

## Channels you have lost access to

A channel that refuses us is written down and not asked about again until its next check
falls due, on a schedule that widens the longer it keeps refusing:

| consecutive refusals | next check after |
|---|---|
| 1 | 1 hour |
| 2 | 3 hours |
| 3 | 24 hours |
| 4 | 1 week |
| 5+ | 1 month (cap) |

State lives in `.data/channel_access.json`, one flat file keyed by channel id. `--data-dir`
moves it. The file is an optimisation and never a source of truth: deleting it costs one slow
run and nothing else, and every read path treats damage as "start fresh".

Two rules keep this from being a data-loss bug wearing a performance fix's clothing:

- **Only outright refusals count.** A `429` is Discord throttling us, not evidence access
  is gone, so rate limits and transport errors are explicitly excluded.
- **Success forgets the channel outright** rather than decrementing it, so regaining
  access costs one slow run rather than five.

Skips are reported, never silent. `--recheck-all` ignores the schedule entirely, which is
what to run the moment permissions come back.

```
  1,204 new message(s) across 12 channel(s)
  31 channel(s) not asked about (no access recently); next check in 6d
    override the schedule with --recheck-all
```

A deferred channel does not fail the run: losing access is a fact about the guild, not an
error in the run.

## Threads that have gone quiet

A thread nobody has posted in for a long time is checked on a slower cadence:

| newest logged message | checked at most |
|---|---|
| over a year old | every 30 days |
| over 14 days old | every 7 days |
| anything newer | every run |

Threads only; ordinary channels are checked on every run. The tier costs nothing to work
out - a thread's cursor is a snowflake, so the log dates its own last word. New messages
jump the queue: discovery's listings carry `last_message_id`, so a thread with anything
past the log's cursor is checked immediately whatever its tier. A skip never advances a
cursor, so deferral delays retrieval and cannot lose a message.

State lives in `.data/thread_dormancy.json`, beside the access backoff. Only `last_checked`
is stored, never a computed due time - a thread that keeps ageing has to slide from the
weekly tier to the monthly one *without being checked first*. `--recheck-threads` ignores the
schedule; `--recheck-all` ignores it along with everything else.

## Staying under the rate limits

Each route paces itself, adaptively. A 429 widens the gap between requests to that route -
at least doubling it, and never below the `retry-after` Discord returned; a clean streak
eases it back, but never below that same window. It is plain AIMD and it is told nothing
about Discord's actual limits: it converges on whatever rate stops drawing 429s. It keys on
the route, so the tightly limited search paces itself without slowing the message walk, and
it resets each run.

```
Rate limited on …/guilds/{id}/messages/search; pacing it at 3.0s between requests to stop drawing 429s
```

# Finding deleted messages

`dmr diff` compares a log against the guild as it is now and reports every logged message
that has since disappeared.

```sh
dmr diff logs/discord_log_....jsonl.zst
dmr diff logs/log.jsonl --output missing-report.txt
```

It re-reads the same id range each channel covers in the log, so it only ever compares
like for like. Channels it cannot fully re-read - a 403, a deleted channel, an API
failure part way through - are reported as UNVERIFIED and their messages are **not**
counted as missing, because "we lost access" and "the messages were deleted" are very
different things. Edits are listed separately from deletions.

Exits 1 when something is genuinely missing, so it can be run from cron.

# Deleting a user's messages

`dmr delete` removes every message a user posted, for honouring an erasure request.

```sh
# Preview only: who and what would go, nothing deleted
dmr delete logs/discord_log_....jsonl.zst <user-id>

# Actually delete
dmr delete logs/log.jsonl <user-id> --confirm
```

It **previews by default** and only deletes with `--confirm`, so you can see exactly what
will go - a per-author and per-channel breakdown, the date span, and how many carry
attachments - before anything does. Pass more than one id to wipe several users at once.

Deletion is irreversible, and Discord purges the attachment object along with the message,
so **the log is the only record left afterwards.** Coverage is only as good as that log:
[top up](#incremental-top-ups) first, or anything newer than your last scrape survives.

Every outcome is written to a manifest (`deleted_<user ids>.jsonl`, or `--manifest`) as it
happens, and a re-run skips what is already settled there without touching the API - so
`--confirm` picks up exactly where it stopped. `--delay` (default 2.5s) is a floor, widened
automatically whenever Discord rate-limits a delete and eased back after a clean streak.
`--restart` ignores the manifest and re-checks every message from the beginning.

Exits non-zero unless every targeted message is gone.

# Looking like a real client

Every request carries your user token, so every request is attributable to your account -
which makes it worth having those requests look like the Discord client they claim to be.
The transport is [tls-client](https://github.com/bogdanfinn/tls-client) with its Chrome
profile: a Chrome ClientHello, Chrome's HTTP/2 SETTINGS and pseudo-header order, and the
full Chrome header set in Chrome's order, so the TLS and h2 fingerprints match the
User-Agent rather than contradicting it. The identity half - the `x-super-properties` blob,
the `x-discord-*` headers, the per-request `referer` - is assembled in
`internal/identity`, and the header set is byte-identical to what the Python tool's
curl_cffi session sent.

Two small files in `.data/` stop a run presenting as a brand-new device every time.
`identity.json` holds the installation id and the web client's build number (refreshed at
most once a day from an unauthenticated page load), and `cookies.json` carries the session
cookies forward between runs. Both are optimisations rather than sources of truth - delete
either and the next run rebuilds it - and `cf_clearance` is deliberately never written,
since it is bound to an IP and fingerprint a later run may not share.

`dmr topup --data-dir` relocates all of `.data` together. The other commands always use
`.data` in the working directory.

# Development

```sh
make lint    # gofmt, go vet, golangci-lint
make test    # go test -race ./...
make build   # ./dmr
make cross   # dist/dmr_<os>_<arch> for all six targets
```

The test suite runs entirely against an in-memory fake Discord and a local HTTP server, so
it needs no token and never touches a real guild. On-disk compatibility with the Python tool
is proven by fixtures under `testdata/` that the Python implementation wrote before it was
removed - logs, state files, index and rescue files, and the header set - which the Go tests
read and, where the tool writes, round-trip.

`DMR_BENCHMARK=1 go test ./internal/attachments -run TestBenchmarkEncode -v` times the
built-in AVIF encoder on `IMG_2668.jpg` at the shipped settings when that image is present.
