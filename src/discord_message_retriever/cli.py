"""What every console script shares: how it is stopped, and how a dead token is reported."""

import functools
import signal
import sys

from loguru import logger


def use_utf8_output():
    """Make stdout and stderr UTF-8, whatever they are attached to.

    Redirected to a file or a pipe on Windows - a scheduled task, `> run.log`, a wrapper
    capturing output - Python falls back to the ANSI code page, usually cp1252. That
    cannot encode the block characters alive-progress draws, so the first progress bar
    killed the run with a UnicodeEncodeError, before a single message was fetched. A
    console was never affected (Python writes to it in UTF-8 anyway), which is why it
    only ever showed up unattended. Channel names, usernames and file paths printed by
    the reports hit the same wall.

    errors="backslashreplace" means even a stream that will not take UTF-8 degrades to
    an escaped character instead of an exception: output is never worth a run.
    """
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)  # absent if replaced by a non-TextIOWrapper
        if reconfigure is not None and (stream.encoding or "").lower().replace("-", "") != "utf8":
            reconfigure(encoding="utf-8", errors="backslashreplace")


def entry_point(main):
    """Wrap a console script's main().

    SIGTERM and SIGHUP - a plain `kill`, a systemd stop, a closed terminal or a dropped ssh
    session - are routed to the Ctrl-C path. At their defaults they end the process without
    unwinding it, so buffered log lines were never flushed and the attachment URLs still in
    flight never reached the rescue file.

    Output is switched to UTF-8 first (see use_utf8_output), so a redirected run cannot
    die on its first progress bar.

    A rejected token ends the run with one line instead of a traceback.
    """

    @functools.wraps(main)
    def run():
        use_utf8_output()
        for name in ("SIGTERM", "SIGHUP"):  # Windows has no SIGHUP
            if hasattr(signal, name):
                signal.signal(getattr(signal, name), signal.default_int_handler)

        # Imported here: retriever imports the modules whose entry points this wraps.
        from discord_message_retriever.retriever import DiscordAuthError

        try:
            return main()
        except DiscordAuthError as exc:
            logger.error(f"{exc}. DISCORD_TOKEN has expired or been revoked; nothing more can be fetched with it")
            sys.exit(1)

    return run
