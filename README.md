# What

This script retrieves (downloads) messages from Discord, given a guild, channel, or DM.

It downloads in either text format, or json. json is MUCH more verbose, text is very simple.

json uses just under 1KB per message, whereas with text, it will usually be around 130-250 bytes.

ZSTD(3) compresses the json really well, a 1GB json file will end up being about 40MB.

# Setup

This is a [uv](https://docs.astral.sh/uv/) project.

```sh
uv sync
```

The Discord token is read from the `DISCORD_TOKEN` environment variable — it is not
stored in the source.

```sh
export DISCORD_TOKEN='your-token-here'
```

# Usage

```sh
uv run discord-message-retriever <id> <json|txt> <guild|channel|dm> [--after TIME]
```

`--after` accepts either an absolute date (`2023-01-01`) or a relative human phrase
(`2 months ago`).

Examples:

```sh
# One channel, plain text
uv run discord-message-retriever 600000000000000010 txt channel

# A whole guild as JSONL, last two months only
uv run discord-message-retriever 60000000000000009 json guild --after '2 months ago'
```

Output files are written to the current working directory as
`discord_log_<id>_<name>_<timestamp>.<jsonl|txt>`. When a whole guild is retrieved in
text format, the per-channel lines are merged and sorted into a single
`discordLog_<id>_<name>_<timestamp>.txt`.

# Incremental top-ups

`discord-log-topup` fetches only what has been posted since an existing log was taken.

```sh
uv run discord-log-topup logs/discord_log_....jsonl
uv run discord-log-topup logs/....jsonl --append               # grow the log in place
uv run discord-log-topup logs/....jsonl --discover-new-channels
```

The log is its own state file. Each channel's newest recorded message id becomes the
cursor for that channel, so there is no sidecar checkpoint that can drift out of sync
with what is actually on disk, and re-running is a no-op when nothing is new.

By default it writes a new dated `discord_topup_*.jsonl` and leaves your log untouched;
`--append` grows the original instead. `--discover-new-channels` also picks up channels
created since the log was taken, reading them from the beginning — otherwise only
channels already present in the log are topped up.

Exits 1 if any channel was left incomplete, so re-running until it exits 0 is safe and
converges. JSONL only: the text format does not retain message ids to resume from.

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

Exits 1 when something is genuinely missing, so it can be run from cron. Input must be
uncompressed JSONL; a compressed file is rejected with a clear message.

# Development

```sh
uv run ruff check .
uv run ruff format .
uv run pytest
```

The test suite runs entirely against a mocked Discord (`httpx.MockTransport`), so it
needs no token and never touches a real guild.
