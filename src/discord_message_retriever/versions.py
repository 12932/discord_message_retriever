"""What makes two copies of one message different versions of it.

An edit changes the text, the embeds, the attachments, a poll or a component, and moves
`edited_timestamp`. A re-fetch with nothing edited still changes plenty: every attachment
URL is re-signed (`?ex=&hm=`), reaction counts move, and the author object is whatever
the profile is today. None of that is a new version of the message - profiles have their
own history (see history.py) - so the signature leaves it out. Otherwise every re-scrape
of a busy server would look like millions of edits.
"""

import hashlib
import json
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

# The parts of a message an edit can change.
EDITABLE = ("content", "edited_timestamp", "embeds", "attachments", "poll", "components", "sticker_items", "flags")


def _unsigned(value):
    """`value` with CDN signatures and proxy URLs taken out, so a re-sign is not an edit."""
    if isinstance(value, dict):
        return {key: _unsigned(item) for key, item in value.items() if key not in ("proxy_url", "placeholder", "placeholder_version")}
    if isinstance(value, list):
        return [_unsigned(item) for item in value]
    if isinstance(value, str) and value.startswith("https://") and "?" in value and ("ex=" in value or "hm=" in value):
        return urlunsplit(urlsplit(value)._replace(query=""))
    return value


def signature(message):
    """A short digest of everything an edit can change in `message`."""
    editable = {key: _unsigned(message[key]) for key in EDITABLE if key in message}
    return hashlib.sha256(json.dumps(editable, sort_keys=True, separators=(",", ":")).encode()).hexdigest()[:32]


def versions_path(log_path):
    """Where earlier versions of a merged log's messages go: `X.versions.jsonl.zst` beside `X.jsonl.zst`."""
    log_path = Path(log_path)
    name = log_path.name
    for suffix in (".jsonl.zst", ".jsonl.zstd", ".jsonl"):
        if name.endswith(suffix):
            return log_path.with_name(name[: -len(suffix)] + ".versions" + suffix)
    return log_path.with_name(name + ".versions")
