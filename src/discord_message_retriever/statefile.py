"""The one way the small JSON state files under `.data` are read and written.

Every one of them is an optimisation, never a source of truth, so the rules are the same
for all: a missing, unreadable or damaged file reads as "start fresh", and a save that
fails is a warning rather than an error.
"""

import contextlib
import json
import os

from loguru import logger

STATE_VERSION = 1


def load(path):
    """The state object saved at `path`, or {} if there is no usable one. Never raises."""
    try:
        with open(path, encoding="utf-8") as handle:
            data = json.load(handle)
    except FileNotFoundError:
        return {}
    except (OSError, ValueError, RecursionError) as exc:  # ValueError: bad JSON, or bytes that are not UTF-8
        logger.warning(f"Ignoring unreadable {path} ({exc}); starting fresh")
        return {}
    if not isinstance(data, dict) or data.get("version") != STATE_VERSION:
        logger.warning(f"Ignoring {path}: not a version {STATE_VERSION} state file")
        return {}
    return data


def save(path, payload):
    """Write `payload` (plus the version) to `path`, staged and renamed. Returns True on success.

    Staged so that a crash mid-write cannot lose the whole record to a half-written file.
    """
    partial = f"{path}.{os.getpid()}.part"
    try:
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        with open(partial, "w", encoding="utf-8") as handle:
            json.dump({"version": STATE_VERSION, **payload}, handle, indent=2)
        os.replace(partial, path)
        return True
    except OSError as exc:
        logger.warning(f"Could not save {path}: {exc}")
        with contextlib.suppress(OSError):
            os.unlink(partial)
        return False
