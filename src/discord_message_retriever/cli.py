"""What every console script shares: how it is stopped, and how a dead token is reported."""

import functools
import signal
import sys

from loguru import logger


def entry_point(main):
    """Wrap a console script's main().

    SIGTERM and SIGHUP - a plain `kill`, a systemd stop, a closed terminal or a dropped ssh
    session - are routed to the Ctrl-C path. At their defaults they end the process without
    unwinding it, so buffered log lines were never flushed and the attachment URLs still in
    flight never reached the rescue file.

    A rejected token ends the run with one line instead of a traceback.
    """

    @functools.wraps(main)
    def run():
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
