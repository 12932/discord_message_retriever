"""The request identity: what the authenticated calls claim to be.

The transport itself is curl_cffi's problem and is not tested here - a third-party library
reproducing a Chrome ClientHello is verified against a fingerprint echo service, not against
a mock. What these tests guard is everything layered on top of it, which is where the
project's own decisions live: the header set, the referer derivation, the shape of the
super-properties blob, and the persistence that stops every run looking like a new device.

That concentration is deliberate. The API path can no longer be exercised through
`httpx.MockTransport`, so the logic worth checking was moved into pure functions that need
no transport at all.
"""

import base64
import json
import re

import pytest

from discord_message_retriever import client

TOKEN = "test-token"
SUPER = "test-super-properties"
INSTALL = "123.abc"
# What a minted installation id has to look like: a snowflake, a dot, and 27 characters of
# unpadded base64url. Shape is the whole contract - the value is random by design.
INSTALLATION_ID_SHAPE = re.compile(r"[0-9]{17,20}\.[A-Za-z0-9_-]{27}")


# --- referer ------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        # A guild in the path names the guild, and nothing narrower is known.
        ("https://discord.com/api/v9/guilds/77/channels", "https://discord.com/channels/77"),
        ("https://discord.com/api/v9/guilds/77", "https://discord.com/channels/77"),
        ("https://discord.com/api/v9/guilds/77/threads/active", "https://discord.com/channels/77"),
        # Search scopes itself to a channel through the query string, so both ids are known.
        (
            "https://discord.com/api/v9/guilds/77/messages/search?channel_id=100&include_nsfw=true",
            "https://discord.com/channels/77/100",
        ),
        # A bare channel request has to look the guild up.
        ("https://discord.com/api/v9/channels/100/messages?limit=100", "https://discord.com/channels/77/100"),
        ("https://discord.com/api/v9/channels/100/threads/archived/public?limit=100", "https://discord.com/channels/77/100"),
        ("https://discord.com/api/v9/channels/100/messages/900", "https://discord.com/channels/77/100"),
    ],
)
def test_the_referer_names_where_a_client_would_have_been(url, expected):
    assert client.referer_for(url, {"100": "77"}) == expected


def test_an_unknown_channel_falls_back_to_the_dm_form():
    """Which is not a guess for a DM - it is the correct answer."""
    url = "https://discord.com/api/v9/channels/500/messages?limit=100"
    assert client.referer_for(url, {"100": "77"}) == "https://discord.com/channels/@me/500"
    assert client.referer_for(url, None) == "https://discord.com/channels/@me/500"


def test_a_url_with_no_ids_at_all_still_produces_a_referer():
    assert client.referer_for("https://discord.com/api/v9/users/@me") == "https://discord.com/channels/@me"


# --- headers ------------------------------------------------------------------------------


def test_a_get_carries_no_origin_but_a_delete_does():
    """The Fetch spec omits Origin only for GET and HEAD, so the deleter needs one."""
    url = "https://discord.com/api/v9/channels/100/messages/900"
    assert "origin" not in client.build_headers("GET", url, TOKEN, SUPER, INSTALL)
    assert client.build_headers("DELETE", url, TOKEN, SUPER, INSTALL)["origin"] == "https://discord.com"


def test_the_navigation_only_headers_are_dropped():
    """curl_cffi's profile describes a page load; an XHR to the API is not one."""
    headers = client.build_headers("GET", "https://discord.com/api/v9/guilds/77", TOKEN, SUPER, INSTALL)
    assert headers["upgrade-insecure-requests"] is None
    assert headers["sec-fetch-user"] is None
    assert headers["sec-fetch-mode"] == "cors"
    assert headers["sec-fetch-dest"] == "empty"
    assert headers["sec-fetch-site"] == "same-origin"
    assert headers["accept"] == "*/*"


def test_every_discord_specific_header_is_present():
    headers = client.build_headers("GET", "https://discord.com/api/v9/guilds/77", TOKEN, SUPER, INSTALL)
    assert headers["authorization"] == TOKEN
    assert headers["x-super-properties"] == SUPER
    assert headers["x-installation-id"] == INSTALL
    assert headers["x-discord-locale"] == client.DISCORD_LOCALE
    assert headers["x-debug-options"] == "bugReporterEnabled"
    assert "/" in headers["x-discord-timezone"], "an IANA zone, not an abbreviation like AEST"
    # The header that used to be there and never should have been.
    assert "authority" not in headers


# --- x-super-properties -------------------------------------------------------------------


def decoded(blob):
    return json.loads(base64.b64decode(blob))


def test_the_super_properties_agree_with_the_user_agent():
    """A blob claiming one Chrome version while the UA claims another is worse than none."""
    payload = decoded(client.build_super_properties(589089))
    assert payload["browser_user_agent"] == client.USER_AGENT
    assert payload["browser_version"] in client.USER_AGENT
    assert payload["client_build_number"] == 589089


def test_the_per_session_uuids_are_omitted_rather_than_faked():
    """Hardcoding them would pin three immutable ids to every request this tool ever makes."""
    payload = decoded(client.build_super_properties(1))
    for field in ("client_launch_id", "launch_signature", "client_heartbeat_session_id"):
        assert field not in payload


def test_the_required_fields_are_all_there():
    payload = decoded(client.build_super_properties(1))
    for field in ("os", "browser", "client_build_number", "release_channel", "system_locale"):
        assert payload[field] is not None or field == "client_event_source"


def test_the_blob_is_compact_json_like_the_real_client():
    """A captured payload re-encodes to itself exactly with these separators.

    Checked by round-tripping rather than by hunting for spaces: the User-Agent value
    legitimately contains ", like Gecko", so only the separators themselves can be asserted.
    """
    raw = base64.b64decode(client.build_super_properties(1))
    assert raw == json.dumps(json.loads(raw), separators=(",", ":"), ensure_ascii=False).encode("utf-8")


# --- build number -------------------------------------------------------------------------


class FakeResponse:
    def __init__(self, status_code=200, text=""):
        self.status_code = status_code
        self.text = text


class FakeSession:
    """Just enough of a session for fetch_build_number, which only ever GETs."""

    def __init__(self, responses):
        self.responses = responses

    def get(self, url, **kwargs):
        for fragment, response in self.responses.items():
            if fragment in url:
                if isinstance(response, Exception):
                    raise response
                return response
        return FakeResponse(404)


# The shape the real login page serves, trimmed to the part that matters.
GLOBAL_ENV = (
    '<script nonce="abc">window.GLOBAL_ENV = {"NODE_ENV":"production","BUILT_AT":"1786000772768",'
    '"HTML_TIMESTAMP":Date.now(),"BUILD_NUMBER":"589089","PROJECT_ENV":"production","RELEASE_CHANNEL":"stable"}</script>'
)


def test_the_build_number_is_read_off_the_login_page():
    """It rides in window.GLOBAL_ENV, so no script bundle ever has to be fetched."""
    assert client.fetch_build_number(FakeSession({"/login": FakeResponse(text=GLOBAL_ENV)})) == 589089


@pytest.mark.parametrize(
    "responses",
    [
        # The login page itself refuses.
        {"/login": FakeResponse(500)},
        # The page loads but carries no GLOBAL_ENV at all.
        {"/login": FakeResponse(text="<html>nothing here</html>")},
        # GLOBAL_ENV is there but has been reshaped past recognition.
        {"/login": FakeResponse(text='window.GLOBAL_ENV = {"buildNo":589089}')},
        # The transport gives out entirely.
        {"/login": OSError("connection reset")},
    ],
)
def test_a_failed_build_number_lookup_is_never_fatal(responses):
    """A fidelity nicety must not be able to end a multi-hour run."""
    assert client.fetch_build_number(FakeSession(responses)) is None


def test_the_fallback_is_used_when_nothing_can_be_fetched(tmp_path):
    identity = client.Identity.load(str(tmp_path))
    resolved = identity.resolve_build_number(FakeSession({"/login": FakeResponse(500)}))
    assert resolved == client.FALLBACK_BUILD_NUMBER
    # Not recorded as checked, so the next run tries again rather than waiting a day.
    assert identity.checked_at == 0.0


def test_a_fresh_build_number_is_not_refetched_for_a_day(tmp_path):
    identity = client.Identity.load(str(tmp_path))
    session = FakeSession({"/login": FakeResponse(text=GLOBAL_ENV.replace("589089", "111111"))})
    assert identity.resolve_build_number(session, now=1000) == 111111
    # A second call inside the window must not reach the network at all.
    assert identity.resolve_build_number(FakeSession({}), now=1000 + 60) == 111111


def test_a_failed_refresh_keeps_the_last_known_build_number(tmp_path):
    """Yesterday's real number beats the compiled-in fallback, which is older still."""
    identity = client.Identity.load(str(tmp_path))
    good = FakeSession({"/login": FakeResponse(text=GLOBAL_ENV.replace("589089", "111111"))})
    identity.resolve_build_number(good, now=1000)
    assert identity.resolve_build_number(FakeSession({}), now=1000 + client.BUILD_NUMBER_MAX_AGE) == 111111


# --- persistence --------------------------------------------------------------------------


def test_an_identity_survives_between_runs(tmp_path):
    """The whole point: a scheduled top-up is one installation, not a new device each time."""
    first = client.Identity.load(str(tmp_path))
    first.build_number = 123456
    first.checked_at = 999.0
    first._dirty = True
    first.save()

    second = client.Identity.load(str(tmp_path))
    assert second.installation_id == first.installation_id
    assert second.build_number == 123456
    assert second.checked_at == 999.0


def test_a_missing_identity_mints_an_installation(tmp_path):
    identity = client.Identity.load(str(tmp_path))
    assert INSTALLATION_ID_SHAPE.fullmatch(identity.installation_id)
    assert identity.build_number is None


def test_a_minted_installation_is_saved_without_anything_else_changing(tmp_path):
    """A minted id is only an identity if it outlives the run that made it."""
    first = client.Identity.load(str(tmp_path))
    first.save()
    assert client.Identity.load(str(tmp_path)).installation_id == first.installation_id


def test_every_mint_differs(tmp_path):
    """The point of minting: no two installations share an id, here or anywhere else."""
    assert client.new_installation_id() != client.new_installation_id()


@pytest.mark.parametrize(
    "contents",
    [b"{not json at all", b"\xff", b'{"version": 1, "installation_id": 5, "build_number": 123456, "checked_at": "2026-11-01"}'],
)
def test_a_damaged_identity_costs_a_fresh_one_not_a_failed_start(tmp_path, contents):
    """Same rule as backoff.py: this file is an optimisation, never a source of truth."""
    (tmp_path / client.IDENTITY_FILENAME).write_bytes(contents)
    identity = client.Identity.load(str(tmp_path))
    assert INSTALLATION_ID_SHAPE.fullmatch(identity.installation_id)
    assert identity.checked_at == 0.0
    identity.resolve_build_number(FakeSession({}))  # a wrong-typed checked_at used to end the run here


class FakeCookieSession:
    def __init__(self, cookies):
        self.cookies = cookies


def test_cookies_round_trip(tmp_path):
    client.save_cookies(FakeCookieSession({"__dcfduid": "a", "locale": "en-US"}), str(tmp_path))
    assert client.load_cookies(str(tmp_path)) == {"__dcfduid": "a", "locale": "en-US"}


def test_cf_clearance_is_never_written_to_disk():
    """It is bound to the IP, UA and TLS fingerprint that earned it; a stale one is worse."""
    assert "cf_clearance" in client.UNPERSISTED_COOKIES


def test_cf_clearance_is_dropped_on_the_way_out_and_back(tmp_path):
    client.save_cookies(FakeCookieSession({"__dcfduid": "a", "cf_clearance": "secret"}), str(tmp_path))
    written = json.loads((tmp_path / client.COOKIE_FILENAME).read_text())
    assert "cf_clearance" not in written["cookies"]

    # And a file that somehow already holds one does not hand it back.
    (tmp_path / client.COOKIE_FILENAME).write_text(json.dumps({"version": 1, "cookies": {"cf_clearance": "x", "locale": "en-US"}}))
    assert client.load_cookies(str(tmp_path)) == {"locale": "en-US"}


@pytest.mark.parametrize("contents", [b"garbage", b"\xff", b'{"version": 1, "cookies": ["a list"]}'])
def test_a_damaged_cookie_jar_reads_as_empty(tmp_path, contents):
    (tmp_path / client.COOKIE_FILENAME).write_bytes(contents)
    assert client.load_cookies(str(tmp_path)) == {}


def test_a_session_whose_cookies_cannot_be_read_does_not_fail_the_run(tmp_path):
    class Hostile:
        @property
        def cookies(self):
            raise RuntimeError("no cookies for you")

    client.save_cookies(Hostile(), str(tmp_path))
    assert not (tmp_path / client.COOKIE_FILENAME).exists()
