"""Generate the golden fixtures under testdata/ from the Python implementation.

The Go port has to read everything the Python tool wrote, so the fixtures are produced by
the Python code itself rather than typed by hand. Run with `uv run python
testdata/generate_fixtures.py` from the repository root; every file it writes is
deterministic so a re-run is a no-op for git.

This script is deleted with the Python sources at the end of the port; the fixtures stay.
"""

import json
import os
from compression import zstd

from discord_message_retriever import retriever

ROOT = os.path.dirname(os.path.abspath(__file__))
LOGS = os.path.join(ROOT, "logs")


def snowflake(ms_after_epoch, low=0):
    return str((ms_after_epoch << 22) | low)


def message(ms, channel_id, author_id, username, content, *, attachments=(), reactions=(), stickers=(), discriminator="0"):
    msg = {
        "type": 0,
        "content": content,
        "mentions": [],
        "mention_roles": [],
        "attachments": list(attachments),
        "embeds": [],
        "timestamp": retriever.timestamp_from_snowflake(snowflake(ms)).isoformat().replace("+00:00", "+00:00"),
        "edited_timestamp": None,
        "flags": 0,
        "components": [],
        "id": snowflake(ms, 1),
        "channel_id": channel_id,
        "author": {
            "id": author_id,
            "username": username,
            "avatar": None,
            "discriminator": discriminator,
            "public_flags": 0,
            "global_name": username.title(),
        },
        "pinned": False,
        "mention_everyone": False,
        "tts": False,
    }
    if reactions:
        msg["reactions"] = list(reactions)
    if stickers:
        msg["sticker_items"] = list(stickers)
    return msg


# Two channels, interleaved in time, so that a chronological export must merge them.
DAY = 24 * 60 * 60 * 1000
BASE = 9 * 365 * DAY  # roughly 2024
GENERAL = "100000000000000001"
RANDOM = "100000000000000002"

MESSAGES = [
    message(BASE + 1_000, GENERAL, "200000000000000001", "alice", "hello world"),
    message(BASE + 2_000, RANDOM, "200000000000000002", "bob smith", "first in #random"),
    message(
        BASE + 3_000,
        GENERAL,
        "200000000000000002",
        "bob smith",
        "look at this <:forsenScoots:1053336389900582952> and <a:pepeD:400000000000000001>",
        reactions=[
            {"emoji": {"id": "1053336389900582952", "name": "forsenScoots", "animated": False}, "count": 2},
            {"emoji": {"id": None, "name": "\U0001f44d"}, "count": 1},
        ],
    ),
    message(
        BASE + 4_000,
        RANDOM,
        "200000000000000001",
        "alice",
        "photo",
        attachments=[
            {
                "id": "300000000000000001",
                "filename": "IMG_0001.jpg",
                "size": 123456,
                "url": "https://cdn.discordapp.com/attachments/100000000000000002/300000000000000001/IMG_0001.jpg?ex=1&is=2&hm=3",
                "proxy_url": "https://media.discordapp.net/attachments/100000000000000002/300000000000000001/IMG_0001.jpg",
                "content_type": "image/jpeg",
                "width": 640,
                "height": 480,
            }
        ],
    ),
    message(BASE + 5_000, GENERAL, "200000000000000003", "Ünïcødé 名前", "非ASCII content — with an em dash and \"quotes\""),
    message(
        BASE + 6_000,
        GENERAL,
        "200000000000000001",
        "alice",
        "",
        stickers=[{"id": "749054660769218631", "name": "Wave", "format_type": 3}],
    ),
    message(BASE + 7_000, RANDOM, "200000000000000002", "bob smith", "last one", discriminator="1234"),
]


def write_logs():
    os.makedirs(LOGS, exist_ok=True)

    # Exactly what write_worker produces: json.dumps with default separators and ensure_ascii.
    lines = [json.dumps(m) for m in MESSAGES]
    plain = "".join(f"{line}\n" for line in lines)
    with open(os.path.join(LOGS, "sample.jsonl"), "w", encoding="utf-8") as fh:
        fh.write(plain)

    # A log with the kinds of damage iter_log tolerates: junk, a blank line, a non-dict, a
    # dict without channel_id, a dict whose id is not an int, and a torn final line.
    junk = [
        lines[0],
        "this is not json",
        "",
        json.dumps([1, 2, 3]),
        json.dumps({"id": "5", "content": "no channel"}),
        json.dumps({"id": "abc", "channel_id": GENERAL}),
        lines[1],
        lines[2][:40],
    ]
    with open(os.path.join(LOGS, "junk.jsonl"), "w", encoding="utf-8") as fh:
        fh.write("\n".join(junk))  # no trailing newline: the last line is torn

    # Single-frame zstd, as one uninterrupted run would write.
    with open(os.path.join(LOGS, "sample.jsonl.zst"), "wb") as fh:
        fh.write(zstd.compress(plain.encode("utf-8"), level=3))

    # Two frames, as a run plus a top-up would write, then the second frame torn mid-way.
    first = "".join(f"{line}\n" for line in lines[:4]).encode("utf-8")
    second = "".join(f"{line}\n" for line in lines[4:]).encode("utf-8")
    frames = zstd.compress(first, level=3) + zstd.compress(second, level=3)
    with open(os.path.join(LOGS, "two_frames.jsonl.zst"), "wb") as fh:
        fh.write(frames)
    torn = zstd.compress(first, level=3) + zstd.compress(second, level=3)[:-20]
    with open(os.path.join(LOGS, "truncated.jsonl.zst"), "wb") as fh:
        fh.write(torn)

    # Golden text rendering: what the txt format produced, one line per message, sorted the
    # way the merged file was sorted. Channel names are unknown offline, so the id stands in.
    text_lines = [retriever.parse_jsonmsg_to_text(m, m["channel_id"]) for m in MESSAGES]
    text_lines.sort(key=retriever.merge_sort_key)
    with open(os.path.join(LOGS, "sample.txt"), "w", encoding="utf-8") as fh:
        fh.write("".join(f"{line}\n" for line in text_lines))


def write_data_dir():
    """The .data/ state files, written by the classes that own them, at fixed timestamps."""
    from discord_message_retriever.backoff import AccessBackoff
    from discord_message_retriever.dormancy import ThreadSchedule

    data_dir = os.path.join(ROOT, "data")
    os.makedirs(data_dir, exist_ok=True)

    access = AccessBackoff(os.path.join(data_dir, "channel_access.json"))
    access.record_refusal("100000000000000003", now=1_700_000_000.0)
    access.record_refusal("100000000000000003", now=1_700_003_600.0)
    access.record_refusal("100000000000000004", now=1_700_000_000.5)
    access.save()

    schedule = ThreadSchedule(os.path.join(data_dir, "thread_dormancy.json"))
    schedule.record_check("400000000000000001", now=1_700_000_000.0)
    schedule.record_check("400000000000000002", now=1_700_000_100.25)
    schedule.save()


def write_identity():
    """What client.py puts on the wire, for the Go identity package to match byte for byte.

    The header order is captured from a real curl_cffi chrome146 session against a local
    server (see the project history), so the Go client can replicate the Python tool's exact
    wire shape rather than inventing its own.
    """
    from discord_message_retriever import client

    out = os.path.join(ROOT, "identity")
    os.makedirs(out, exist_ok=True)
    with open(os.path.join(out, "super_properties_589089.b64"), "w", encoding="utf-8") as fh:
        fh.write(client.build_super_properties(589089))
    # build_headers with a fixed timezone, as an ordered list of pairs (None = dropped).
    os.environ["TZ"] = "Australia/Sydney"
    headers = client.build_headers(
        "DELETE", "https://discord.com/api/v9/channels/100/messages/900", "TOKEN", "SUPER", "INSTALL", {"100": "77"}
    )
    with open(os.path.join(out, "build_headers_delete.json"), "w", encoding="utf-8") as fh:
        json.dump([[k, v] for k, v in headers.items()], fh, indent=2)


def write_attachments():
    """The attachment sidecars in the shapes the Python tool writes them."""
    from discord_message_retriever import attachments

    out = os.path.join(ROOT, "attachments")
    os.makedirs(out, exist_ok=True)
    store = os.path.join(out, "store")
    # The index and rescue writers append, so start clean to keep the generator idempotent.
    for sidecar in (attachments.index_path(store), attachments.rescue_path(store), f"{store}.failed.jsonl"):
        if os.path.exists(sidecar):
            os.remove(sidecar)
    # The index: two stored records and one legacy record, as append() writes them.
    index = attachments.AttachmentIndex(attachments.index_path(store))
    index.append(attachments._index_record(
        {"message_id": "1190444142690304004", "attachment_id": "300000000000000001"},
        "3f8a91c4" + "0" * 56, ".jpg", 123456))
    index.append(attachments._index_record(
        {"message_id": "1190444142690304004", "attachment_id": "300000000000000002"},
        "ab" + "1" * 62, ".mp3", 0))
    index.append({"message_id": "1000", "attachment_id": "300000000000000003", "legacy": True, "stored_as": "1000_300000000000000003.avif"})
    index.close()
    # A rescue file and a failures file, one job each, as the pool writes them.
    job = {
        "message_id": "1190444142690304004",
        "attachment_id": "300000000000000001",
        "channel_id": "100000000000000002",
        "url": "https://cdn.discordapp.com/attachments/100000000000000002/300000000000000001/IMG_0001.jpg?ex=1&is=2&hm=3",
        "filename": "IMG_0001.jpg",
        "size": 123456,
        "kind": "image",
    }
    attachments.write_rescue_file([job], store)
    with open(f"{store}.failed.jsonl", "w", encoding="utf-8") as fh:
        fh.write(f"{json.dumps({**job, 'error': 'HTTPStatusError: 404'})}\n")
        # An old-format line without channel_id, as files from before that field was recorded.
        old = {k: v for k, v in job.items() if k != "channel_id"}
        old["attachment_id"] = "300000000000000009"
        fh.write(f"{json.dumps({**old, 'error': 'boom'})}\n")


if __name__ == "__main__":
    write_logs()
    write_data_dir()
    write_identity()
    write_attachments()
    print(f"fixtures written under {ROOT}")
