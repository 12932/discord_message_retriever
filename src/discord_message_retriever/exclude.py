"""Skip channels you do not want in the archive, by id or by name.

Both the retriever and the top-up build their target list from a guild's channel listing;
this filters that list before a single message is fetched. Two ways to name a channel to
skip:

  - **by id**, exact and unambiguous - the id from right-click -> Copy Channel ID (with
    Developer Mode on). Needs no channel names and works even when the listing cannot be
    read, so it is the robust core.
  - **by name**, a case-insensitive substring, matched against the channel names the guild
    listing already carries, so it costs no extra request.

A name pattern only ever matches top-level channels, never threads. Thread names are not
in hand at planning time, and matching them would be a surprising way to lose a forum
post; a thread is skipped when its *parent* channel is skipped, or by giving its own id.
That is what makes name matching a one-time step: a matched name becomes an id here, and
from then on every downstream check - channels and threads alike - keys on ids.

Reported, never silent: a substring is easy to make too broad, so a run says which
channels it dropped and why rather than quietly returning less than you asked for.
"""

from loguru import logger


class ChannelFilter:
    """The set of exclusion rules for one run: literal ids plus name substrings."""

    def __init__(self, ids=(), names=()):
        self.ids = {str(i).strip() for i in ids if str(i).strip()}
        # Lower-cased once so matching is a plain substring test, never a per-check .lower().
        self.names = [n.strip().lower() for n in names if n and n.strip()]

    def __bool__(self):
        return bool(self.ids or self.names)

    def _name_hit(self, name):
        if not self.names:
            return False
        low = (name or "").lower()
        return any(pattern in low for pattern in self.names)

    def resolve(self, channels):
        """Given channel objects (dicts carrying id and name), the ids to skip.

        Returns (excluded_ids, matched) where `excluded_ids` is every id to drop - the
        literal ones plus every channel whose name matched - and `matched` is the
        (id, name) pairs, for reporting. The literal ids are always included even when the
        listing does not mention them, so an id for a channel we cannot see is still
        skipped. Resolving names to ids here is what lets threads be excluded by their
        parent id later without ever needing a thread name.
        """
        excluded = set(self.ids)
        matched = []
        for channel in channels:
            cid = str(channel.get("id") or "")
            if not cid:
                continue
            name = channel.get("name") or ""
            if cid in self.ids or self._name_hit(name):
                excluded.add(cid)
                matched.append((cid, name))
        return excluded, matched


def filter_threads(threads, excluded_ids):
    """Split ThreadSummary records into the ones to keep and the ids dropped.

    A thread goes when its own id is excluded or its parent channel's is - the latter is
    how excluding a forum or text channel takes its posts and threads with it.
    """
    kept, dropped = [], []
    for thread in threads:
        if thread.id in excluded_ids or (thread.parent_id and thread.parent_id in excluded_ids):
            dropped.append(thread.id)
        else:
            kept.append(thread)
    return kept, dropped


def report(matched, excluded_ids):
    """Log which channels are being skipped, or nothing when the filter is empty.

    `matched` names the channels found in the listing; `excluded_ids` may be larger when a
    literal id was given for a channel the listing did not include (a since-hidden channel,
    or a thread named by id), so any surplus is reported as a bare count.
    """
    if not excluded_ids:
        return
    named = {cid for cid, _ in matched}
    unmatched = len(excluded_ids) - len(named)
    if matched:
        listed = ", ".join(f"#{name or '?'} ({cid})" for cid, name in matched[:8])
        more = "" if len(matched) <= 8 else f", +{len(matched) - 8} more"
        tail = f"; {unmatched} more id(s) not in the listing" if unmatched > 0 else ""
        logger.info(f"Excluding {len(excluded_ids)} channel(s) and their threads: {listed}{more}{tail}")
    else:
        logger.info(f"Excluding {len(excluded_ids)} channel id(s) and their threads")


def add_arguments(parser):
    """Attach the exclusion flags, shared so the retriever and top-up take the same set."""
    parser.add_argument(
        "--exclude-channel",
        action="append",
        default=None,
        metavar="ID",
        help=(
            "Channel id to skip; repeat for several. Its threads are skipped too. Applies "
            "to a whole-guild run and to top-ups (so a top-up never rediscovers it), not to "
            "a single-channel run you named explicitly."
        ),
    )
    parser.add_argument(
        "--exclude-name",
        action="append",
        default=None,
        metavar="TEXT",
        help=(
            "Skip channels whose name contains TEXT (case-insensitive); repeat for several. "
            "Matches top-level channels only - threads are skipped via their parent, never "
            "by their own name - and needs the guild's channel listing to resolve the names."
        ),
    )


def from_args(args):
    """Build a ChannelFilter from parsed arguments."""
    return ChannelFilter(getattr(args, "exclude_channel", None) or [], getattr(args, "exclude_name", None) or [])
