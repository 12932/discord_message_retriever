"""Channel exclusion: skip channels by id or by name, and take their threads with them.

The core is a pure filter with no network, so most of it is tested here directly; the
retriever and top-up integrations are exercised in their own suites.
"""

from discord_message_retriever import exclude
from discord_message_retriever.retriever import ThreadSummary


def channel(cid, name):
    return {"id": str(cid), "name": name}


def test_an_empty_filter_matches_nothing():
    f = exclude.ChannelFilter()
    assert not f
    excluded, matched = f.resolve([channel(1, "general"), channel(2, "mod-log")])
    assert excluded == set()
    assert matched == []


def test_a_literal_id_is_excluded():
    f = exclude.ChannelFilter(ids=["2"])
    excluded, matched = f.resolve([channel(1, "general"), channel(2, "mod-log")])
    assert excluded == {"2"}
    assert matched == [("2", "mod-log")]


def test_a_name_substring_is_matched_case_insensitively():
    f = exclude.ChannelFilter(names=["MOD"])
    excluded, matched = f.resolve([channel(1, "general"), channel(2, "mod-log"), channel(3, "Moderators")])
    assert excluded == {"2", "3"}
    assert {cid for cid, _ in matched} == {"2", "3"}


def test_ids_and_names_combine():
    f = exclude.ChannelFilter(ids=["1"], names=["log"])
    excluded, _ = f.resolve([channel(1, "general"), channel(2, "mod-log"), channel(3, "chat")])
    assert excluded == {"1", "2"}


def test_a_literal_id_absent_from_the_listing_is_still_excluded():
    """An id for a channel the listing does not mention - hidden, or a thread - still counts."""
    f = exclude.ChannelFilter(ids=["999"])
    excluded, matched = f.resolve([channel(1, "general")])
    assert excluded == {"999"}
    assert matched == [], "nothing in the listing matched, so nothing to name"


def test_whitespace_and_blanks_in_rules_are_ignored():
    f = exclude.ChannelFilter(ids=[" 2 ", "", "  "], names=["  ", "Log "])
    assert f.ids == {"2"}
    assert f.names == ["log"]


def test_filter_threads_drops_a_thread_whose_parent_is_excluded():
    threads = [
        ThreadSummary("900", None, True, parent_id="2"),  # under excluded parent
        ThreadSummary("901", None, True, parent_id="1"),  # under a kept parent
    ]
    kept, dropped = exclude.filter_threads(threads, {"2"})
    assert [t.id for t in kept] == ["901"]
    assert dropped == ["900"]


def test_filter_threads_drops_a_thread_named_by_its_own_id():
    threads = [ThreadSummary("900", None, True, parent_id="1")]
    kept, dropped = exclude.filter_threads(threads, {"900"})
    assert kept == []
    assert dropped == ["900"]


def test_filter_threads_keeps_a_thread_with_no_parent_recorded():
    """A None parent must not accidentally match an excluded set that happens to hold None-ish."""
    threads = [ThreadSummary("900", None, True, parent_id=None)]
    kept, dropped = exclude.filter_threads(threads, {"2"})
    assert [t.id for t in kept] == ["900"]
    assert dropped == []


def test_from_args_reads_the_repeatable_flags():
    class Args:
        exclude_channel = ["1", "2"]
        exclude_name = ["mod"]

    f = exclude.from_args(Args())
    assert f.ids == {"1", "2"}
    assert f.names == ["mod"]


def test_from_args_tolerates_absent_attributes():
    """A parser that never registered the flags still yields an empty, harmless filter."""
    f = exclude.from_args(object())
    assert not f
