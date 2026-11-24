"""Secrets from the project's own `.env`, beside pyproject.toml.

One file holds what the tools need to authenticate - DISCORD_TOKEN, and the AWS key the
`--spot` phase uses - so no command has to be prefixed with `set DISCORD_TOKEN=...`. It is
gitignored, and spot.py filters it out of everything shipped to an instance.

A real environment variable always wins over the file, so a one-off override still works
exactly as it did before the file existed. An empty value counts as unset, which is what
lets the file carry a `DISCORD_TOKEN=` placeholder without it being mistaken for a token.

Read on every lookup rather than once at import: it is a few lines, lookups are rare, and
it means an edit to the file is picked up without anything to restart.
"""

import os
from pathlib import Path

# The checkout this package runs from: src/discord_message_retriever/envfile.py -> root.
PROJECT_ROOT = Path(__file__).resolve().parents[2]
ENV_FILE = PROJECT_ROOT / ".env"


def parse(path):
    """KEY=value pairs from `path`, or {} if it does not exist.

    Tolerates the usual dotenv spellings - comments, blank lines, an `export ` prefix,
    and a value wrapped in matching single or double quotes - without trying to be a full
    shell parser: no interpolation, no multi-line values.
    """
    try:
        text = Path(path).read_text(encoding="utf-8-sig")
    except FileNotFoundError:
        return {}
    values = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        if key.startswith("export "):
            key = key[len("export ") :].strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
            value = value[1:-1]
        values[key] = value
    return values


def get(name):
    """`name` from the environment if set and non-empty, else from the project .env, else None."""
    value = os.environ.get(name)
    if value:
        return value
    return parse(ENV_FILE).get(name) or None
