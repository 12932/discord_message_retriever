# What

This script retrieves (downloads) messages from Discord, given a guild, channel, or DM.

It downloads in either text format, or json. json is MUCH more verbose, text is very simple.

json uses just under 1KB per message, whereas with text, it will usually be around 130-250 bytes.

JSON logs are written zstd(3)-compressed as `.jsonl.zst` by default, which shrinks them
about 20x: a 1GB log ends up around 40-50MB. See [Compressed logs](#compressed-logs).

# Setup

This is a [uv](https://docs.astral.sh/uv/) project.

```sh
uv sync
```

`ffmpeg` is an optional extra, needed only for video thumbnails when downloading
attachments. Everything else works without it.

```sh
brew install ffmpeg            # macOS
winget install Gyan.FFmpeg     # Windows
```

The Discord token lives in a `.env` file in the project root, beside `pyproject.toml`:

```sh
DISCORD_TOKEN=your-token-here
```

That file is gitignored, so the token is never committed, and every tool reads it - the
retriever, DM backups, top-ups, the differ, rescues and the deleter - so no command needs a prefix. It also holds
the AWS key for [`--spot`](#encoding-on-an-ec2-spot-instance). A `DISCORD_TOKEN` set in
the environment still takes precedence, for a one-off run with a different account:

```sh
export DISCORD_TOKEN='another-token'   # overrides .env for this shell only
```

# Usage

```sh
uv run discord-message-retriever <id> <json|txt> <guild|channel|dm> \
  [--after TIME] [--output-dir DIR] [--no-zstd] [--download-attachments] \
  [--no-download-emotes] [--no-download-avatars] [--exclude-channel ID] [--exclude-name TEXT]
```

`--after` takes any of three forms:

| Form | Example |
|---|---|
| a Discord message id | `1380972639073472543` |
| an absolute date | `2023-01-01`, `2023-01-01T18:30`, `2023-01`, `2023` |
| a relative phrase | `2 months ago`, `1 day ago`, `3 hours ago` |

The message id is the most precise of the three, and the one a log already gives you:
paste back the id of the last message you kept and the run resumes exactly after it. Ids
are used as-is rather than converted to a time and back, so the message you name is never
re-fetched. Phrases of a day or coarser are floored to midnight UTC, which keeps a
re-run's cursor stable; anything finer is taken literally, so `3 hours ago` means three
hours rather than the start of today. A relative phrase is exactly a whole number and a
unit; anything looser (`1,000 days ago`, `10.5 hours ago`) is refused rather than guessed
at. Dates are ISO 8601, read as UTC unless they carry an offset.

`--download-attachments` is covered in its own section below, along with the flags that
tune it. Custom emotes and stickers are collected by default and need no flag; see
[Emotes and stickers](#emotes-and-stickers) for how to turn that off.

Examples:

```sh
# One channel, plain text
uv run discord-message-retriever 600000000000000010 txt channel

# A whole guild as JSONL, last two months only
uv run discord-message-retriever 60000000000000009 json guild --after '2 months ago'

# Resume exactly after a message you already have
uv run discord-message-retriever 1500000000000000011 json channel \
  --after 1380972639073472543 --download-attachments
```

Logs are written to `logs/` as `discord_log_<id>_<name>_<timestamp>.<jsonl.zst|txt>`
(`.jsonl` with `--no-zstd`). When a
whole guild is retrieved in text format, the per-channel lines are merged and sorted into
a single `discordLog_<id>_<name>_<timestamp>.txt` alongside it.

Threads are included. A guild run lists every active thread plus each channel's public
archived threads and fetches them like channels — which is also what makes forum and
media channel content reachable, since forum posts *are* threads. A channel run picks up
that channel's threads the same way. Private archived threads are the one gap: listing
them needs per-channel membership queries, so they are not covered. If a thread listing
fails mid-run the messages still arrive, but the run reports itself INCOMPLETE and exits
non-zero rather than posing as a full archive.

`--output-dir` puts them somewhere else; `--output-dir ''` writes to the working directory
as older versions did. The directory is created on the first line actually written, so a
run that retrieves nothing leaves no empty directory behind.

Every run ends by logging the absolute path and size of what it produced, so there is no
guessing which of several dated files was the one just written:

```
Log written (3.5 KiB): /home/you/archive/logs/discord_log_100_general_2026-07-28_07_58_26.jsonl.zst
```

That report is printed even when the run exits non-zero — a truncated or interrupted run
still wrote a file, and that is exactly when you need to know where it went. The two
exceptions say so themselves: a log that could not be written at all, and a rejected
token (HTTP 401), which stops any tool at once with exit 1.

# Skipping channels

A guild usually has a channel or two not worth archiving — a bot-spam dumping ground, a mod
log with a hundred thousand entries. `--exclude-channel` and `--exclude-name` leave them out
before a single message is fetched, and both repeat:

```sh
# By id (right-click the channel -> Copy Channel ID, with Developer Mode on)
uv run discord-message-retriever <guild> json guild --exclude-channel 123 --exclude-channel 456

# By name — any channel whose name contains the text, case-insensitive
uv run discord-message-retriever <guild> json guild --exclude-name mod-log --exclude-name spam
```

Excluding a channel takes its threads with it, so a forum channel left out this way drops its
posts too. Id exclusion is exact and needs no channel names, so it works even where the
listing cannot be read; name exclusion is a case-insensitive substring matched against the
guild's channel listing, and it matches top-level channels only — a thread is skipped via its
parent, never by its own name. Whatever is skipped is reported, so an over-broad substring
shows up rather than quietly taking more than you meant.

The same two flags work on `discord-log-topup`, where they do double duty: a channel you have
decided not to keep is dropped whether it is already in the log **or** newly discovered — so it
does not come back on the next run. That second half matters, because a top-up otherwise
rediscovers every guild channel the log does not yet cover and reads it from creation, the mod
log included. Both flags apply to whole-guild runs and top-ups; a single-channel run you named
explicitly is never filtered. Name exclusion needs the guild listing to resolve names, so a run
that cannot read it falls back to the ids alone.

# Attachments

`--download-attachments` also saves what was posted, compressed hard enough to be worth
keeping:

```sh
uv run discord-message-retriever 600000000000000010 json channel --download-attachments
```

Images are transcoded to AVIF at quality 40 / effort 8, videos are reduced to their first
frame as AVIF, and anything else (audio, archives) is saved byte-for-byte. On a sample of
real attachments that works out at roughly **26x smaller** for the visual ones. What a
forwarded message carries is saved too, recorded against the message that forwarded it.

The picture is kept as it was meant to be seen: a photo's EXIF orientation is applied to
the pixels before the EXIF is dropped, transparency survives as alpha whether it arrived
as an alpha channel, a palette entry or a PNG colour key, and 16-bit greyscale is scaled
down to 8 bits rather than clipped.

Storage is content-addressed and deduplicated. A file lands at
`attachments/blobs/ab/abcd….avif`, named by the SHA256 of the bytes that were *downloaded* —
so the same image posted by five people is stored and encoded once, not five times. See
[Deduplication](#deduplication) for what that buys and what it costs.

The store is shared by every run, across guilds and channels alike, and a re-run finds what
earlier runs already fetched and skips it without spending a URL.

**This cannot be done after the fact.** Discord's CDN links are signed and expire about a
day after they are issued, so attachments have to be pulled during the run that fetched
the messages. There is no back-fill tool: an expired link can only be renewed by
refetching its message, one API call per message, which suits a rescue file's handful
(see below) but not a whole log. `discord-log-topup` takes the same flags, since it is
also a live fetch.

Downloading is urgent; compressing is not. The moment the bytes are on local disk the
clock stops, and the design follows that asymmetry in two decoupled stages:

1. **Download, in the background while messages are fetched.** A small thread pool spends
   the signed URLs as pages arrive, so the gap between receiving a link and using it is
   seconds rather than the length of the run — on an archive-scale walk that takes days,
   links collected at the start would be dead long before a fetch-at-the-end reached
   them. Raw image bytes land in a spool directory, `attachments_to_be_compressed/`,
   beside the final one. Videos are never downloaded: ffmpeg reads the URL directly and
   stops once it has the first frame, so a 300 MB upload costs a few MB of transfer; the
   frame is spooled as PNG. Anything that is neither image nor video needs no compression
   and goes straight to `attachments/`.

2. **Compress, whenever convenient.** After the walk (or later — see below) a process
   pool sweeps the spool with one worker per core and encodes each file to AVIF in the
   final directory, deleting the spool copy once its fate is settled. Nothing in this
   stage touches the network, so it can be interrupted at any point and resumed with
   zero loss.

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

## Deduplication

Identical attachments are stored and encoded once. The key is the SHA256 of the
**downloaded** bytes, not of the AVIF they become, which matters twice: an encoder upgrade
cannot churn a single key, and "have we already compressed this?" is answerable *before* a
core is spent on it.

What this does and does not save:

- **Saves the encode.** The expensive part, and the point of the exercise. At effort 8 a
  full-resolution photo is seconds of CPU.
- **Saves the storage.** One blob, however many messages reference it.
- **Does not save the transfer.** Discord's CDN returns no `etag`, `content-md5` or
  `digest` on any request shape, so a duplicate cannot be recognised until it has arrived.
  Its URL is spent either way.

On a sample of 1,825 real attachments, 74 were byte-identical duplicates — 1.55% of the
bytes. So this is not primarily a disk-space feature; cross-server archives should do
better than one guild, and the saved encoding is the larger prize.

Because a blob's name says what it contains and not who posted it, an append-only index
beside the store records the mapping:

```
attachments/blobs/3f/3f8a91c4….avif      # the bytes, once
attachments.index.jsonl                  # attachment id -> digest, one line per reference
```

The index is the only sidecar in the project that is a source of truth rather than an
optimisation, and it is handled accordingly. Entries are appended **after** the bytes are
committed, never before: a crash in between therefore leaves a blob nobody claims — bytes
intact, attribution lost — rather than a record claiming success for a blob that is not
there, which resume would trust forever. The exposure is whatever finished downloading
since the last page of messages, because results are recorded once per page - not the
length of the run.

It is authoritative for attribution but only *advisory* for resume, so a lost line costs a
re-download and a re-hash rather than an attachment. That is what makes it safe to delete.

```sh
uv run discord-attachment-verify          # do the index and the store agree?
uv run discord-attachment-verify --list   # and name every disagreement
```

`verify` exits 1 when it finds an orphan blob or a dangling entry, so it can be run from
cron.

### One caveat, for videos

A video is never downloaded — only its first frame, extracted by ffmpeg — so the hashed
bytes are that frame's PNG. libpng output is not guaranteed identical across builds, so
video keys are only stable for as long as the ffmpeg build is. Images are unaffected. A
re-posted video costs a frame extraction regardless, since its key is unknowable without
one.

## Compression is interruptible and resumable

The spool holds original bytes that are already safe on local disk, so compression has no
deadline at all. Ctrl-C in the middle of it loses nothing; pick it up whenever with:

```sh
uv run discord-attachment-compress
```

Re-run it until it reports an empty spool — it always converges, because a spool entry is
deleted only after its bytes exist under a final name. `--defer-compression` makes the
deferral deliberate: archive server after server back to back, spending every link while
it is fresh, then run one big encode overnight. The trade is disk: spooled originals run
several times larger than their eventual AVIFs, so do not defer indefinitely.

The progress bar counts each file the moment its worker finishes it, so one slow encode — a
very large image takes many times longer than a typical photo — holds up only its own
tick, not the ones behind it.

A run cut short is resumed by simply running it again: anything already fetched —
finished, kept-as-original, or still spooled — is left alone, so only what is missing
gets pulled. Writes are atomic — staged as `.part` and renamed only when complete — so
a killed run cannot leave a half-written file that a resume would mistake for a finished
one. That is a promise about the process, not the machine: nothing is fsynced, so a
power cut or a system crash in the seconds after a write can still lose it.

Those staging files are cleaned up too. Writes into the store stage in one flat
`attachments/.staging/` directory rather than beside the blob each will become, so finding
every one left behind is a single small listing rather than a walk of the whole store.
A Ctrl-C removes what its own killed workers were writing before it exits. A hard kill
or power cut cannot, so every run starts by sweeping `.staging/` and the
spool of any `.part` over an hour old — far past any live writer, so a concurrent run's
work in progress is never touched. The emote and sticker directories get the same sweep.

A CDN `429` or `5xx` says nothing against the link, so it is retried up to ten times,
waiting out `retry-after` when one is sent, all within the download's one-minute deadline.
Download failures are recorded in `attachments.failed.jsonl`
beside the directory as they happen and make the run exit 1. Retry them soon, before the
links expire, with `discord-attachment-rescue attachments.failed.jsonl`; re-running a
top-up will not, because its cursor has already moved past those messages.

Because downloads run alongside the walk, an interrupted run finds most of them already
done. The unresolved tail — jobs still in flight or never started, signed URLs included —
is saved to `attachments.rescue.jsonl` instead of being dropped. That holds however the
walk ended short: Ctrl-C, `kill`, a systemd stop, a closed terminal or dropped ssh
session (SIGTERM and SIGHUP take the Ctrl-C path), or a failure such as a revoked token.
Only `kill -9`, an OOM kill or a power cut gets past it. Fetch them with:

```sh
uv run discord-attachment-rescue attachments.rescue.jsonl
```

It skips anything already stored, and also accepts `attachments.failed.jsonl` to retry
recorded failures directly. Run it within about a day and the saved links still work, so
it needs no Discord token. After that it is still worth running: with `DISCORD_TOKEN`
available (the `.env` is enough) it refetches each expired job's message for a freshly
signed link. Only an attachment whose message has since been deleted, or whose channel
you can no longer read, is gone for good. This matters most for `discord-log-topup`, which
appends by default: the log's cursor has already moved past the fetched messages, so no
later top-up would ever see those URLs again.

## Conversion fails safe

Compression is best-effort and never a condition of keeping the file. If a spooled image
will not convert — a corrupt upload, a format neither Pillow nor ffmpeg can read — the
original bytes are stored unchanged instead, under a suffix sniffed from the bytes
themselves (`.bin` when nothing can identify them, which is the honest answer), and the run
reports `kept-original` with the reason:

```
Kept 3f8a91c4… uncompressed; would not convert (UnidentifiedImageError: ...)
```

The link those bytes came from is long dead by compression time, so discarding them would
lose the attachment permanently. That is a much worse outcome than one file not being
compressed. A kept original counts as done: it does not fail the run, and a later run
will not retry a conversion that is never going to work. This covers video frames too —
the extracted PNG is already spooled, so a frame the encoder dislikes is kept as PNG.
It also covers 32-bit greyscale and floating-point images: their values have no fixed
range to scale to 8 bits from, so the only safe output is the input.

An image that kills the encoder outright is handled the same way. A worker taken by the
OOM killer, or by a decoder that segfaults, breaks the whole pool, and nothing says which
of the images in flight did it. So each of them is retried alone. One that was only
crowded out of memory now has the machine to itself and goes through; one that kills its
worker a second time has named itself, and is kept as its original with the reason
`the encoder crashed on it, twice`. The sweep then carries on with a fresh pool, so the
spool still ends up empty.

The one case that does *not* fail safe is a video whose first frame cannot be read at
all. ffmpeg reads it over the network, so when that fails there are no bytes in hand —
keeping the original would mean downloading the whole video, which is the thing this is
designed to avoid. Those are reported as `failed`.

ffmpeg is optional and only needed for video thumbnails; without it on `PATH` videos are
skipped with a warning rather than failing the run. EXIF is not carried into the output,
so GPS coordinates on phone uploads are dropped; only the orientation it asked for is
kept, in the pixels.

## Encoding on an EC2 Spot instance

Effort-8 AVIF costs about nine core-seconds an image, so a big spool takes a while even on a
fast desktop. `--spot` rents one many-core Spot machine for a few minutes instead:

```sh
# Straight from a top-up - it already knows its own log:
uv run --extra spot discord-log-topup "logs/discord_log_....jsonl" --download-attachments --spot

# Or later, for whatever is still spooled:
uv run --extra spot discord-attachment-compress --spot --spot-log "logs/discord_log_....jsonl"
```

Measured on 757 images (591 MB): a c8a.16xlarge had them all back in **2 min 56 s for about
4.5¢**, against about 14 minutes on a Ryzen 7 9800X3D. Per core the two are equal; the
instance just has 64 of them. `--spot c8a.large` and friends pick another size, and
`--spot-max-price` caps the hourly bid (default $1.50; you pay the market price).

Nothing is uploaded from the spool. Every spooled image came from a signed CDN URL that
stays valid for about a day, so the instance is given those URLs - found in the log you
pass with `--spot-log`, matched to spool digests through the index - together with the
SHA256 each must hash to. It runs this project's own `run_compress_phase` from the same
`uv.lock`, so its output is **byte-identical** to a local encode, and streams each finished
blob back into `attachments/blobs/` as it lands. The ordinary local sweep then runs as it
always does: blobs that arrived just clear their spool entry, and everything else is
encoded locally. That "everything else" is deliberate:

- **videos** - their spool entry is a frame from *your* ffmpeg, which another build could
  hash differently, so they never leave;
- **expired URLs**, or any whose bytes no longer match - always safe to leave, because the
  bytes are already in the spool;
- **anything the run did not finish** - a failed launch, a lost Spot instance, Ctrl-C. The
  spot phase is best effort; the local sweep is the guarantee.

On a many-core machine the slowest encodes set the wall time, so the instance encodes in
largest-first order (by pixel count, from image headers).

**Trust is per run.** The client generates a throwaway TLS key and certificate and a random
secret and hands them to the instance in its user data. It then trusts that certificate and
nothing else, so it can only be talking to the machine it launched, and the instance answers
nothing that lacks the secret. The instance has no IAM role and never sees your Discord
token; signed URLs need neither. It powers itself off (which terminates it) after an hour
whatever happens to the client.

**AWS access** comes from a key that can do nothing except assume a role. That role can only
launch instances tagged `purpose=spot-compress`, of a few types (`c8a`, `c9g`, `c8g`, `t9g`),
from Debian's official images, into one security group, and terminate only instances with
that tag. It has no `PassRole`, no IAM, and no S3. One-time setup, with admin credentials:

```sh
uv run --extra spot python scripts/spot_setup.py          # writes .env in the project root
```

The key is written to the project's own `.env` (`--spot-env` points elsewhere), next to
`pyproject.toml`. It is gitignored, and it is never part of what is shipped to the instance:
that payload is `pyproject.toml`, `uv.lock`, `README.md` and `src/`, with any `.env` filtered
out even if one strays into `src/`. Mind that a project inside a synced folder (Dropbox and
the like) syncs the key with it. A leaked key is contained but not harmless: it can still
launch allowed Spot instances up to your account's Spot vCPU quota, so an AWS Budgets alert
is the right backstop.

## TODO: what to do with oddball attachments

Anything that is neither image nor video — audio, zip archives, binary blobs, unrecognised
extensions — is currently stored verbatim, uncompressed. **This is not a settled decision.**

The whole point of this feature is that attachments cost a fraction of what they did, and
verbatim files are the one thing that does not shrink at all. In a sample 19,835 message
log they were a small minority (9 attachments, 23.6 MB, mostly mp3) so it has not mattered
yet, but a chat that trades files rather than pictures would look very different.

Options if it becomes a problem, none of them chosen:

- transcode audio to Opus, which would be the same trade as AVIF for images
- keep the metadata and drop the bytes, so the log records what existed without storing it
- an allowlist of types worth keeping verbatim, everything else skipped
- leave it exactly as it is, and rely on `--attachment-max-bytes` to bound the damage

The classification lives in `classify()` in `src/discord_message_retriever/attachments.py`
and returns `"image"`, `"video"` or `"other"`; only the `"other"` branch is in question.

## TODO: retire the txt output format

JSONL carries strictly more information, and a text rendering can always be extracted
from a JSONL log after the fact — the reverse is impossible. The txt path is also the
weakest part of the code: a multi-channel txt run buffers every formatted line in memory
and only writes the merged file at the very end, skipping the write entirely on Ctrl-C,
so an interrupted guild-wide txt run discards everything it retrieved. JSONL streams to
disk as it arrives and has none of these problems. The plan is to remove txt output and
replace it with a small extraction tool that renders text from an existing JSONL log.

# Compressed logs

JSON logs are written as zstd-compressed JSONL (`.jsonl.zst`, level 3) by default. On a
real log that is 21.8x smaller at over 3 GB/s, so there is no 7-Zip pass to remember
afterwards. `--no-zstd` (on the retriever, and on `discord-log-topup --no-append`) writes
plain `.jsonl` instead. Text output is never compressed.

Every tool that reads a log - top-ups, the differ, the merge, the deleter, emote collection and
`--spot` - takes plain or zstd alike. They go by the file's contents rather than its
name, so older hand-made 7-Zip `.zst` archives, `.zstd` names and a misnamed file all
read the same. A `.7z`, gzip or zip archive still has to be extracted first, and the tool
says so: a file 7-Zip wrote in its own format stays a 7-Zip archive even when it is named
`.zst`.

A zstd log is a run of independent frames. The writer ends one every 1,000 lines or 4
MiB, so a killed run loses at most the frame it was writing, and a top-up appends by
adding frames after the existing ones. The log keeps whatever format it already has,
whatever its name.

Before appending, a top-up repairs a log an interrupted run left behind. Whatever an
incomplete final frame still decodes to is re-compressed as a complete frame, and the
fixed file replaces the original in one step, so no readable message is lost; the line
the tear went through is the only one skipped, as with a plain log. This matters most
for one-frame 7-Zip archives, where throwing away the incomplete frame would mean
throwing away the whole log.

Many small top-ups leave many small frames, each compressed on its own. The cost is
slight, but `zstd -d log.jsonl.zst -c | zstd -3 -o compact.jsonl.zst` merges them back
into one tight stream whenever you like.

# Emotes and stickers

A message that is nothing but `<:forsenScoots:1053336389900582952>` is unreadable without
the image, so the custom emotes and stickers the messages refer to are saved alongside
them. One flag covers both, and **it is on by default** — for a first retrieval and for
every top-up alike.

```sh
# Nothing to pass: the walk collects them
uv run discord-message-retriever 60000000000000009 json guild
uv run discord-log-topup logs/discord_log_....jsonl

# Opt out
uv run discord-message-retriever 60000000000000009 json guild --no-download-emotes

# Or fill the gap from a log you already have — no Discord token needed
uv run discord-emote-download logs/discord_log_....jsonl
```

Default-on where `--download-attachments` is not, and the asymmetry is the point.
Attachments are an open-ended bet on bandwidth and disk that only you can size; a guild's
whole emote set is a few thousand files of a few KB, fetched once and skipped by an id
lookup ever after. A run that meets no emotes builds no pool, opens no connection and
leaves no empty `emotes/` behind, so the default costs nothing when it is not wanted.

Files land flat in `emotes/` and `stickers/`, named `{name}_{id}.{ext}` — for example
`emotes/forsenSkol_1474647148015648838.webp` and `stickers/Wave_749054660769218631.json`.
That matches the naming used by the standalone Rust downloader, so the two can share a
directory. Characters that cannot appear in a path (`\ / ? : < > | * # "` and control
characters) become `_`, one for one; unicode and spaces are kept, so a sticker called
`Furry Snow Leopard Hmmm` keeps its spaces. Trailing spaces survive too, which is fine on
macOS and Linux and produces names Windows will not open.

**This section is short for a reason.** Unlike attachments, these CDN links carry no
signature and never expire, and the CDN needs no authentication. Nothing is urgent and
nothing can be lost, so there is no rescue file, no 24-hour deadline and no two-stage
spool. And because an emote id is already a unique, permanent identity, there is no
content addressing, no hashing, no index and no blob store — the id in the filename is
the key. An interrupted run loses only what was in flight; re-run it, or point
`discord-emote-download` at the log, and it picks up exactly where it left off.

Everything is found in the messages themselves — the inline `<:name:id>` markup in the
content and embeds, the emoji on polls and buttons, and each message's reactions — rather
than from the guild emoji endpoint. That costs no rate-limited requests and works on a
log from a guild you have since left. Reactions matter: in a 200k-message sample they
carried 28% of the distinct emote ids that never appeared inline. A forwarded message is
read through to the message it carries, emotes and stickers alike.

Two rules in the fetch are worth knowing, because both prevent silently storing a worse
version of an asset:

- **Animated emotes try GIF, then WebP, then PNG.** Discord answers 415 for some animated
  GIFs while still serving an animated WebP, so asking for the PNG earlier would succeed,
  raise nothing, and store a single frame.
- **Stickers switch on their declared `format_type`, never probing.** An APNG sticker also
  serves valid Lottie JSON, so a probe would store a vector animation for a raster
  sticker and never notice. Lottie stickers (roughly a third of all sticker traffic) are
  saved as raw Bodymovin `.json`; they need a Lottie player, not an image viewer.

Re-running is cheap and safe, which is what makes it safe to leave on. Whether an id is
already stored is answered from a single `os.scandir()` per directory held in memory for
the whole run, keyed on the id alone — so a renamed emote is not downloaded twice, an
emote saved as `.webp` last run never re-requests the `.gif` that was never there, and a
repeated emote costs one dictionary lookup rather than a filesystem check. At archive
scale roughly 99% of sightings never reach even the disk map, and a daily top-up over a
guild you already have the emotes for makes no CDN requests at all.

| Flag | Default | Meaning |
|---|---|---|
| `--download-emotes` / `--no-download-emotes` | **on** | save emotes and stickers as well |
| `--emote-dir` | `emotes` | where emotes go |
| `--sticker-dir` | `stickers` | where stickers go |
| `--emote-workers` | 32 | parallel downloads |

Failures are appended to `emotes.failed.jsonl` / `stickers.failed.jsonl`. An emote that has
been deleted from Discord is reported as `unavailable` rather than failed, and does not
fail the run — a re-run would give the identical answer.

# Incremental top-ups

`discord-log-topup` fetches only what has been posted since an existing log was taken.

```sh
uv run discord-log-topup logs/discord_log_....jsonl            # grows the log in place
uv run discord-log-topup logs/....jsonl --download-attachments # and their attachments
uv run discord-log-topup logs/....jsonl --no-append            # snapshot; log untouched
```

A log is held for the length of a top-up, so a second one pointed at the same log - a
cron run overlapping a manual one - exits 1 at once instead of appending every new
message a second time. (Not on Windows, which has no advisory locks.)

**The log is grown in place**, which is what makes "the log is its own state file" true —
the cursor only advances if the new messages land where the next run will look for them.
Run it again tomorrow and it fetches exactly what tomorrow added.

`--no-append` writes a separate dated `logs/discord_topup_*.jsonl.zst` (or `.jsonl` with
`--no-zstd`) instead and leaves your
log alone. Useful for a one-shot look at what is new, but it is a snapshot and not an
archive: it records the channels that had something new and says *nothing at all* about
the ones that did not. Point a later top-up at that snapshot and every quiet channel is
missing from it, so each is treated as a channel never seen before and read from its
creation. Snapshots have to be merged back by hand, or not chained at all.

It takes the same `--download-attachments` flags as the retriever, into the same
`attachments/` store. A top-up is a live fetch, so the CDN links it receives are
freshly signed — the expiry that rules out back-filling an old log does not apply.

Emotes and stickers come along by default here too, and a top-up is the case that most
wants them: it sees only what has been posted since last time, so nearly every emote in
it is already on disk and costs one dictionary lookup, while the genuinely new ones are
exactly what an archive grown by daily top-ups would otherwise be quietly missing.
`--no-download-emotes` turns it off.

The log is its own state file. Each channel's newest recorded message id becomes the
cursor for that channel, so there is no sidecar checkpoint that can drift out of sync
with what is actually on disk, and re-running is a no-op when nothing is new.

Idle channels are not searched. Discovery's listings already return each channel's
object, and its `last_message_id` says whether anything has been posted past the log's
cursor; when nothing has, the search-count request - the most aggressively rate-limited
call in the run - is skipped and the channel's estimate is simply zero. The verdict
gates nothing: the channel is still fetched, and the fetch is the ground truth, so a
stale `last_message_id` costs one empty request rather than any messages. On a mostly
quiet guild this removes the bulk of the search traffic that used to push whole runs
into 429 territory. `--recheck-all` forces the search everywhere.

A run that finds nothing new leaves the log byte-for-byte unchanged.

Discovery is automatic: every run also looks for channels and threads the log has never
seen and reads them from their creation. That covers channels and threads created since
the log was taken, and — because "new" means "not in the log" — channels you could not
read back then and have since regained access to. Note that the first top-up after
upgrading will fetch every pre-existing thread the log never covered, which can make
that one run large.

Discovery covers what the log was taken for, which it reads from the id in the log's
`discord_log_<id>_...` name. A guild log discovers the whole guild. A log taken with
`<channel> json channel` stays inside that channel and its threads, so topping it up
does not pull the rest of the guild into it. A renamed log no longer says which it is
and is treated as a guild log.

A rejected token (HTTP 401) stops the run at once with exit 1, for every tool. It is
never counted as a channel refusing access, so an expired token cannot teach the access
backoff below anything.

Exits 1 if any channel was left incomplete or discovery could not be completed, so
re-running until it exits 0 is safe and converges. JSONL only: the text format does not
retain message ids to resume from.

## Edits and deletions

A message logged once is never fetched again by the walk, so a top-up also re-reads the
last **3 days** of every channel it checks (`--recheck-days`, `0` turns it off) and
compares that with the log:

- an **edited** message has its new version appended - the old line stays, and the later
  line is the current one, which is how the merge reads it too;
- a message the log **never had** is appended;
- one Discord **no longer returns** is recorded as `message-deleted` in the history file,
  once.

"Edited" means the text, embeds, attachments or poll changed; re-signed attachment URLs
and moved reaction counts are not edits. Most edits happen within minutes of posting.
One made after the window passes is only caught by a full re-scrape. The cost is about
one request per 100 messages posted in the window.

## Channels you have lost access to

A guild that hides or archives a batch of channels used to make every subsequent top-up
slow. Those channels stay in the log forever, so they stayed in the target list forever,
and every run paid for them again.

The cost was in `plan_targets()`, which asked two questions per channel —
`try_describe_channel` and `get_message_count` — before a single message was fetched. On
an 83-channel log that was 166 requests up front, and `get_message_count` hits
`/guilds/{id}/messages/search`, one of the most aggressively rate-limited endpoints
Discord has.

The retry policy is what turned that into *ages*. A hidden channel answering `403` is
cheap on its own: `ACCESS_DENIED_STATUS` raises immediately with no retry. The damage is
that the extra request volume pushes the **whole run** into `429` territory, and a 429 is
retried `MAX_ATTEMPTS = 5` times with `retry_delay()` honouring Discord's `retry-after` up
to `MAX_SERVER_DELAY = 15 * 60`. That is up to 75 minutes of `time.sleep` for a single
request, on a serial walk, for a channel that will never return anything.

So a channel that refuses us is now written down and not asked about again until its next
check falls due, on a schedule that widens the longer it keeps refusing:

| consecutive refusals | next check after |
|---|---|
| 1 | 1 hour |
| 2 | 3 hours |
| 3 | 24 hours |
| 4 | 1 week |
| 5+ | 1 month (cap) |

This applies in all three places a hidden channel used to cost requests: planning, the
guild lookup that discovery starts from (channels still answering are tried first), and
the per-channel archived-thread listing. Planning itself now asks only about targets the
guild and thread listings did not return; a listed channel that refuses us is caught by
the fetch, which records the refusal the same way.

State lives in `.data/channel_access.json`, one flat file keyed by channel id — snowflakes
are globally unique, so there is nothing to namespace by, the same argument the flat
`attachments/` directory rests on. `--data-dir` moves it. The file is an optimisation and
never a source of truth: deleting it, or corrupting it, costs one slow run and nothing
else, and every read path treats damage as "start fresh".

Two rules keep this from being a data-loss bug wearing a performance fix's clothing:

- **Only outright refusals count.** A `429` is Discord throttling us, not evidence access
  is gone. Backing off on one would silently stop reading a channel you can still read, so
  rate limits and transport errors are explicitly excluded — that is what
  `try_describe_channel` exists to distinguish, since the ordinary `describe_channel` path
  flattens every failure into `None`.
- **Success forgets the channel outright** rather than decrementing it, so regaining
  access costs one slow run rather than five.

Skips are reported, never silent: the summary says how many channels were not asked about
and when the next check falls due. `--recheck-all` ignores the schedule entirely (and the
idle-channel check above), which is what to run the moment permissions come back rather
than waiting a month for the schedule to come round.

```
  1,204 new message(s) across 12 channel(s)
  31 channel(s) not asked about (no access recently); next check in 6d
    override the schedule with --recheck-all
```

A deferred channel does not fail the run. Exiting 1 for a channel you have permanently
lost would mean the top-up never exits 0 again, which breaks both cron use and the
"re-run until it exits 0" contract above — losing access is a fact about the guild, not an
error in the run.

Note this is one of only two pieces of sidecar state that stand in for what the log cannot
record, against the grain of "the log is its own state file". It earns the exception: a
channel absent from the log is indistinguishable from one that was never seen, so *when we
last failed to read it* genuinely cannot be derived from the log. The other is the thread
schedule below, which earns it the same way. (`.data` also holds the request identity and
cookies — see [Looking like a real client](#looking-like-a-real-client) — but those decide
how a request looks, not what it fetches, so they sit outside this argument.)

## Threads that have gone quiet

A large guild accumulates threads without limit — a forum post from two years ago *is* a
thread, and once it is in the log it is in the target list forever. Each one costs a
request on every run, to be told there is nothing new. Five thousand dead threads is
five thousand requests per top-up, and the damage is the same as the one above: the
volume pushes the whole serial run into 429 territory.

So a thread nobody has posted in for a long time is checked on a slower cadence:

| newest logged message | checked at most |
|---|---|
| over a year old | every 30 days |
| over 14 days old | every 7 days |
| anything newer | every run |

Four things make this safe to trust:

- **Threads only.** Ordinary channels are fetched on every run exactly as before. Nothing
  about channel behaviour changes.
- **The tier costs nothing to work out.** A thread's cursor in the log is a snowflake, and
  every Discord id carries its own creation time — so *how long that thread has been
  quiet* is already sitting in the log, no request and no bookkeeping required.
- **New messages jump the queue.** Discovery already lists every thread in the guild on
  every run, and those listings carry `last_message_id`, so a thread with anything past
  the log's cursor is checked immediately whatever its tier. A thread that receives a
  message is also unarchived by Discord and turns up in the guild-wide active listing,
  which is one request for the whole guild.
- **A skip never advances a cursor.** Deferral delays retrieval; it cannot lose a message.
  The worst case is that a thread nobody has posted in for a year is read up to 30 days
  late, and the next check still fetches everything since the log.

State lives in `.data/thread_dormancy.json`, beside the access backoff and moved by the
same `--data-dir`. Deleting or corrupting it costs one slow run and nothing else. It is a
*second* file rather than a field on `channel_access.json` because the two mean opposite
things: an archived thread is not refusing us, it answers perfectly with nothing, and a
successful read must **write** an entry here where it **deletes** one there. Only
`last_checked` is stored, never a computed due time — a thread that keeps ageing has to
slide from the weekly tier to the monthly one *without being checked first*, and a stored
due time could only widen at the moment of a check, which is the moment this exists to
avoid spending.

Skips are reported, never silent:

```
  4,812 thread(s) not checked (nothing new for a long time); next check in 3d
    override the schedule with --recheck-threads
```

`--recheck-threads` ignores the schedule; `--recheck-all` ignores it along with everything
else. A deferred thread does not fail the run or change its exit code, for the same reason
a deferred channel does not.

One honest limitation: private archived threads use a different, membership-based endpoint
and are not listed at all, so they cannot be identified as threads and are checked on every
run exactly as before. A guild whose junk threads are mostly private will see less benefit.

Note that discovery's own cost is unchanged — listing archived threads still takes about
one request per hundred threads per parent channel, every run. This removes the
request *per thread*, which is the part that scales with the junk.

## Staying under the rate limits

The mechanisms above cut the *number* of requests; this one paces the ones that remain.
Discord limits the search endpoint — the call that sizes each channel's progress bar — far
more tightly than the rest of the API, and firing them back to back makes a large guild 429
on nearly every one. The per-request retry waited each 429 out but did nothing to stop the
next, so the whole run crawled from one 429 to the next.

The search is asked as rarely as the bar allows. A first retrieval fetches a channel's
first page before anything else, and a channel or thread that fits in that page costs
that one request and nothing more: the page is its own exact count, its name came from
the guild or thread listing, and a short page is the end of the channel. Only a channel
that runs past one page is searched, once, to size its bar. A top-up searches only the
channels whose listing shows something newer than the log.

So each route now paces itself, adaptively. A 429 widens the gap between requests to that
route — at least doubling it, and never below the `retry-after` Discord returned; a clean
streak eases it back, but never below that same window, so it does not drift back into 429s.
It is plain AIMD (the way TCP finds a link's capacity) and it is told nothing about Discord's
actual limits: it converges on whatever rate stops drawing 429s, which is what keeps it
working if those limits change. On the search endpoint, which always sends a `retry-after`,
that means a single teaching 429 and then effectively none — the rest of a several-thousand
thread guild runs clean.

Only a route's own limit teaches it. A 429 for the global limit (`x-ratelimit-global`, or
an `x-ratelimit-scope` of `global`) is waited out once and leaves the pace alone, and
what a route has learned lapses after 15 minutes without a
429 — so one stray `retry-after` cannot slow every remaining page of a multi-hour walk. A
limit that is real, like search's, just teaches it again, at about one 429 every 15 minutes.

Nothing to configure. It keys on the route, so the tightly limited search paces itself
without slowing the message walk — which shares neither its bucket nor its pace — and it
resets each run. The first time it slows a route, it says so:

```
Rate limited on …/guilds/{id}/messages/search; pacing it at 3.0s between requests to stop drawing 429s
```

# Backing up every DM

`discord-dm-backup` backs up every DM and group DM your account has open, each into its
own log - the same log `discord-message-retriever <id> json dm` would write for it, so
top-ups, merges and the attachment tools all work on them as usual. Run it again later and
it tops up the logs it already made, so one command keeps every DM current.

```sh
# See what is there first: every open DM, when it was last active, and whether its log is up to date
uv run discord-dm-backup --list

# Back them all up, or bring them all up to date: the same command either way
uv run discord-dm-backup --download-attachments --defer-compression

# Leave some out: a DM's channel id, or the other person's user id
uv run discord-dm-backup --exclude 111111111111111111 --exclude 222222222222222222
```

- **Only open DMs.** The list is the one in Discord's sidebar. A DM you closed is not in
  it; reopen it from the person's profile and it comes back with its history.
- **Existing logs are topped up in place**, and most cost nothing. The one listing
  request carries each DM's newest message id, so a DM is only asked about when:
  - Discord's newest message is newer than the log's: it is fetched from the log's cursor;
  - or the log holds messages from the last `--recheck-days` (default 3): that window is
    re-read for edits and deletions, exactly as `discord-log-topup` does it.

  Anything else is up to date and costs no request. An edit or a deletion does not move a
  DM's newest message id, which is why the window is checked on its own - but a DM quiet
  for longer than the window has nothing in it to recheck. Finding each log's newest
  message means reading the logs, which is local work shown as a "Reading logs" bar.
  `--include-existing` makes a fresh full log instead.
- **Profiles for every DM.** The listing carries each recipient's profile and a group's
  name and icon, so the history file is updated for the quiet DMs too, without a request.
- **Closed DMs** drop out of the listing, so their logs are not checked; the run says how
  many there are. `--include-closed` asks for each one by id (one request each) and tops
  it up like the rest.
- A log that cannot be read, or holds no messages for its DM, is left untouched and the
  run exits 1 after doing the others.
- **Most recently active first**, so an interrupted run has the conversations that matter
  most. Re-running picks up where it stopped: a DM it was in the middle of holds its oldest
  messages so far (a DM is read oldest first), and this run tops it up from there.
- DMs that never held a message are skipped without a request; one you can no longer read
  is logged and passed over without stopping the rest.
- `--after` limits every new DM the same way it limits a single run. A top-up always
  continues from its log.

# History: servers, channels, roles and profiles

A message log records what was said. It does not record what the server was called that
week, what a channel was named, which roles existed or what someone's avatar was, and
Discord keeps none of that history itself. Every run already receives most of it - the
guild object, the channel and thread listings, an author object on every message - so
every retrieval, top-up and DM backup now writes it down:

- **`history/<id>.jsonl.zst`**, one per log scope (the id in a log's
  `discord_log_<id>_` name), kept apart from the log so the log stays exactly what
  Discord sent. Each line is one thing as it was when seen, written **only when it
  changed**, so a quiet week adds nothing:
  - the **server** (name, icon, banner, description), its **roles**, **emojis** and
    **stickers**;
  - every **channel** (name, topic, category, position, permissions) and **thread**;
  - a **DM or group DM** (name, icon, who is in it);
  - **profiles** - username, display name, avatar, decoration, server tag - from every
    author, mention and replied-to author a run sees. Discord sends a profile as it is
    when fetched, so a snapshot is dated by the fetch; someone who never posts is never
    seen;
  - messages a top-up found **deleted** (see below).

  A channel, role, emoji or sticker that drops out of a complete listing gets an
  `"absent": true` line: deleted, or hidden from you. Threads never do, since no thread
  listing is complete.
- **`assets/`**: the images those records point at - avatars, banners, decorations,
  server icons and banners, role icons, group DM icons - at the CDN's own paths, at full
  size and animated where they are. `--no-download-avatars` skips them. Their URLs do
  not expire after a day like attachments', but **Discord deletes an old avatar within
  weeks of it being replaced**, so only what is current when a run sees it can be saved.
  One that is already gone is recorded in `assets/missing.jsonl` and never asked again.
- The server's **whole emoji and sticker list** goes to the emote store too, not only the
  ones messages use.

`--history-dir` and `--asset-dir` move either.

## Profile history your logs already hold

Every author object in an existing log is a snapshot of that profile when the log was
fetched. `discord-history-backfill` records them:

```sh
uv run discord-history-backfill logs/discord_log_<id>_*.jsonl*
```

Each snapshot is dated no earlier than the log was first taken (its name says when) and
no earlier than its message, which is exact for a log's first run and close for lines a
top-up appended. Re-running adds nothing. It then saves every image the history refers
to that Discord still has. Run it on the original logs, before merging.

# Merging logs

`discord-log-merge` combines several logs of the same guild into one new log, keeping
each message once.

```sh
uv run discord-log-merge logs/discord_log_<guild>_merged_<date>.jsonl.zst logs/discord_log_<guild>_*.jsonl*
```

The first argument is the log to create; the rest are the logs to merge, in any order.
Logs taken months or years apart are not copies of each other. Channels get deleted,
history gets purged and access gets lost, so an old log often holds messages no later
scrape can reach. Merging them is the only way to keep one complete record.

When several logs hold the same message, **the copy from the most recent scrape wins**,
because it carries later edits, reactions and author fields. "Most recent" is judged by
the newest message each log holds, not by the order the files are listed in. A message
logged twice within one log keeps its later line.

Two exceptions keep the merge from losing anything:

- **Edits.** When copies of one message differ in what an edit can change (text, embeds,
  attachments, poll), every earlier distinct version is written beside the output, to
  `<output>.versions.jsonl.zst`, oldest first. A re-fetch that only re-signed attachment
  URLs or moved reaction counts is not a version, so a re-scrape of a busy server does not
  fill it.
- **Suspended and deleted accounts.** Discord serves their old messages under a "Deleted
  User" placeholder. A copy that still names the real author always beats a placeholder
  copy, however new; the report counts how many were kept that way.

Run `discord-history-backfill` on the original logs **before** merging them: the merged
log keeps only the newest copy of each message, and the older profile snapshots with it.

Lines are copied **byte for byte**, never re-encoded. Logs written against older API
versions differ only in which optional fields are present (newer ones add fields such as
`message_snapshots` or `author.primary_guild`), so nothing needs converting and nothing
is dropped.

The output is grouped by channel and ordered by message id within each. Like every log
here it can be plain or zstd, chosen by its name. Name it `discord_log_<guild>_...` so a
top-up can read the guild from it. Point later top-ups at the merged log, and channels
that only old logs knew about are picked up from where those logs stopped.

It never overwrites anything: an existing output is refused, inputs are only read, and
the merge is written to a `.partial` name that is moved into place only once complete.
Inputs from different guilds are refused too. A guild's history does not fit in memory,
so the merge sorts on disk, in `--tmp-dir` (default: the system temp folder, which keeps
gigabytes of scratch off a synced folder). Allow about a tenth of the inputs'
uncompressed size there. `--run-mb` (default 512) sets how much is sorted in memory at a
time.

A 7-Zip archive is refused with a message saying so. Archives made with the 7-Zip-zstd
fork (method `04F71101`) cannot be opened by stock 7-Zip at all; extract them with that
fork, or with `py7zr`:

```sh
uv run --with py7zr --with pyzstd python -c "import py7zr, sys; py7zr.SevenZipFile(sys.argv[1]).extractall(sys.argv[2])" archive.jsonl.zst out/
```

# Finding deleted messages

`discord-log-diff` compares a JSONL log against the guild as it is now and reports every
logged message that has since disappeared.

```sh
uv run discord-log-diff path/to/discord_log_....jsonl
uv run discord-log-diff path/to/log.jsonl --output missing-report.txt
```

It re-reads the same id range each channel covers in the log, so it only ever compares
like for like. Channels it cannot fully re-read — a 403, a deleted channel, an API
failure part way through — are reported as UNVERIFIED and their messages are **not**
counted as missing, because "we lost access" and "the messages were deleted" are very
different things. Edits are listed separately from deletions.

Exits 1 when something is genuinely missing, so it can be run from cron. The log can be
plain or zstd JSONL; a 7-Zip, gzip or zip archive is rejected with a clear message.

# Deleting a user's messages

`discord-message-deleter` removes every message a user posted, for honouring an erasure
request. Discord has no bulk "delete everything by this user" across a guild, so a full
history has to be removed one message at a time — and the log is what says which messages
those are.

```sh
# Preview only: who and what would go, nothing deleted
uv run discord-message-deleter path/to/discord_log_....jsonl <user-id>

# Actually delete
uv run discord-message-deleter path/to/log.jsonl <user-id> --confirm
```

It **previews by default** and only deletes with `--confirm`, so you can see exactly what
will go — a per-author and per-channel breakdown, the date span, and how many carry
attachments — before anything does. Pass more than one id to wipe several users at once.

Deletion is irreversible, and Discord purges the attachment object along with the message,
so **the log is the only record left afterwards.** Coverage is only as good as that log:
[top up](#incremental-top-ups) first, or anything newer than your last scrape survives.

Two things make an interrupted run safe to simply re-run. Every outcome is written to a
manifest (`deleted_<user ids>.jsonl`, or `--manifest`) as it happens, and a re-run skips
what is already settled there without touching the API — so `--confirm` picks up exactly
where it stopped. And it paces itself: `--delay` (default 2.5s) is a floor, widened
automatically whenever Discord rate-limits a delete and eased back after a clean streak,
because a burst of deletes from a user token is exactly what gets an account flagged. It is
the [same pacing](#staying-under-the-rate-limits) the reads use, held to `--delay` at its
fastest, and a retry waits its turn like any other delete.
`--restart` ignores the manifest and re-checks every message from the beginning.

Exits non-zero unless every targeted message is gone — a failure, a channel you lack
permission in, or a rejected token all keep the run from a false success, since a silent
one would leave someone's messages quietly in place.

# Looking like a real client

Every request carries your user token, so every request is attributable to your account —
which makes it worth having those requests look like the Discord client they claim to be.
`curl_cffi` handles the transport half: a BoringSSL ClientHello and a real Chrome HTTP/2
profile, so the TLS and h2 fingerprints match the User-Agent rather than contradicting it.
The identity and header half — the `x-super-properties` blob, the `x-discord-*` headers,
the per-request `referer` — is assembled in `client.py`.

Two small files in `.data/` stop a run presenting as a brand-new device every time.
`identity.json` holds the installation id and the web client's build number (refreshed at
most once a day from an unauthenticated page load), and `cookies.json` carries the session
cookies forward between runs. Both are optimisations rather than sources of truth — delete
either and the next run rebuilds it — and `cf_clearance` is deliberately never written,
since it is bound to an IP and fingerprint a later run may not share.

`discord-log-topup`'s `--data-dir` relocates all of `.data` together: the identity and
cookies alongside the access backoff and thread schedule. The other tools always use
`.data` in the working directory.

# Development

```sh
uv run ruff check .
uv run ruff format .
uv run pytest
uv run pytest -m benchmark -s   # AVIF encode timings, opt-in
```

The test suite runs entirely against a mocked Discord (`httpx.MockTransport`), so it
needs no token and never touches a real guild.

The benchmark is excluded from the default run because it is slow and machine-dependent.
It encodes `IMG_2668.jpg` (2160x2880, iPhone 15 Pro) at the shipped settings and reports
the time and compression ratio; on an M1 Max that is about 3.5s for 7.2x. It skips if the
image is not present; `BENCHMARK_IMAGE=path/to/photo.jpg` points it at a different one.
