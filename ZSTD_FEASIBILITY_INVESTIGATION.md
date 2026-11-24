# zstd for the JSONL logs — feasibility investigation

*Investigated 2026-07-31; implemented 2026-11-24 using the stdlib `compression.zstd` (Python 3.14), not `backports.zstd`. One finding changed in the implementation: a torn final frame is salvaged, not truncated. Its readable text is re-compressed as a complete frame, because a one-frame 7-Zip archive would otherwise lose everything. See the README's "Compressed logs" section for how it works now.*

**Verdict: very feasible**, and the risky mechanics were verified against the real files in
`logs/` rather than just reasoned about. The effort is a focused afternoon of work — roughly
150–250 lines including tests — because every reader in the project already funnels through
one choke point (`logfile.iter_log`, used by the differ, deleter, and top-up alike), and it
already fingerprints zstd files by magic bytes just to reject them (`logfile.py`,
`COMPRESSED_MAGIC`). Turning that rejection into transparent reading is a small, contained
change.

## What was measured and proved on real data

- **Ratio:** zstd level 3 compresses a 40 MB guild log **21.8×** (41.7 MB → 1.9 MB)
  at 3.2 GB/s. Level 3 is the sweet spot and zstd's own default. Level 9 only reaches 25.6×
  while running 5× slower; not worth it for capture, though a one-shot `zstd -19` recompress
  pass over cold archives would squeeze out a bit more if it ever matters.
- **Existing archives read directly:** the real 7-Zip-produced
  `example.jsonl.zst` was streamed through Python's zstd file API — 75,893 clean
  JSONL lines, zero unparseable. The tools could accept the old `.zst` archives as-is, no
  decompression step, which retires the "(uncompressed)" caveat in the CLI help.
- **Append works** (the `topup --append` case): appending to a zstd file just writes a new
  frame, and multi-frame reads are transparent. 500 messages appended to a copy of that real
  archive read back as all 76,393 lines.
- **Crash behavior is recoverable:** chopping bytes off mid-frame to simulate a killed run,
  everything before the torn frame decodes fine, then an `EOFError` surfaces at the end — so
  `iter_log` can catch it, warn, and keep what decoded, mirroring its existing junk-line
  tolerance.
- **The `ensure_trailing_newline` repair survives:** the one-byte lookback is impossible on a
  compressed file, but appending a tiny frame containing just `\n` before a top-up achieves
  the same thing — a torn final line becomes one skipped junk line, exactly today's recovery.
  Verified working.

## Library choice

`backports.zstd` — the official backport of Python 3.14's stdlib `compression.zstd`
(PEP 784). Declare it as `backports-zstd; python_version < "3.14"` and the dependency
evaporates once the project moves to 3.14 (currently on uv-managed 3.13). One small binary
wheel, no compile step.

## Concerns worth weighing

1. **Crash-tolerance is the real design cost.** Plain text loses at most one line on a kill;
   buffered compression loses the whole unflushed frame. The fix is having `write_worker`
   flush a frame every N messages (say 1,000, or a few MiB) — bounded loss, negligible ratio
   penalty at that cadence. This is where most of the implementation care goes, not the happy
   path. For `--append` top-ups the loss is even self-healing, since the log is its own
   cursor — the next run refetches whatever the torn frame lost.
2. **Two of the "zstd" files in `logs/` are not zstd.**
   `example-guild...jsonl.zstd` has 7z container magic (`37 7a bc af`) despite the
   extension — 7-Zip wrapped it in a `.7z` archive rather than writing raw zstd frames. Same
   for the `.7z` files. No Python zstd library reads those; they need a one-time convert
   (`7z e … | zstd -3`) or they keep hitting the existing "decompress it first" error. The
   `.jsonl.zst` files are genuine raw zstd and work directly.
3. **Casual `grep`/`less`/`tail` on the logs goes away** — it becomes
   `zstdcat file | grep`. Minor, since most of the archive is already compressed anyway.
4. **Scope decisions:** compress only the JSONL message logs (behind a `--compress` flag or
   by output extension), and leave the small sidecars plain — the attachment index, the
   deleter's manifest (a deletion journal where line-level durability matters most), and the
   merged `.txt` format.

Nothing here changes the write-path architecture — the writer thread, lazy open, and
append-only semantics all carry over; the writer just opens a `ZstdFile` instead of a text
file when the name ends in `.zst`.
