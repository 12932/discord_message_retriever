"""Make the authenticated requests look like the client they claim to be.

Every request to `discord.com/api/v9` carries a user token, so every request is
attributable to one account. That makes the *shape* of those requests worth getting right,
and the shape used to be wrong in ways that were cheap to spot:

  - `authority: discord.com` was sent as a literal HTTP/1.1 header. `:authority` is an
    HTTP/2 pseudo-header that only exists inside an h2 HEADERS frame; as an ordinary header
    it merely duplicates `Host`, and no browser has ever emitted it. It is the signature of
    a script assembled from DevTools "Copy as cURL".
  - The connection was HTTP/1.1, because `h2` was not installed, while the User-Agent
    claimed to be Electron. Real Chrome and real Electron negotiate h2 against Cloudflare
    every time, and an edge that scores protocol against User-Agent sees the contradiction.
  - The TLS handshake was OpenSSL's, not BoringSSL's, so the JA3/JA4 fingerprint contradicted
    the User-Agent as well.
  - None of the headers a real client sends were present: no `x-super-properties`, no
    `x-discord-locale`, no `x-discord-timezone`, no `sec-fetch-*`, no `referer`.
  - Cookies were discarded when the process exited, so every run presented as a brand-new
    device on an account that has existed for years.

The transport half of that is fixed by curl_cffi, which speaks through a patched libcurl
built on BoringSSL and reproduces a real Chrome ClientHello and h2 SETTINGS frame. This
module is the other half: the identity and the headers that curl_cffi cannot know about.

Everything here is either a pure function or a small state file, which is deliberate. The
API path can no longer be exercised through `httpx.MockTransport`, so the logic that used to
be implicitly covered by transport-level tests is instead concentrated here, where it can be
tested directly and offline.

Two things are deliberately *not* done:

  - `client_launch_id`, `launch_signature` and `client_heartbeat_session_id` are omitted
    rather than faked. A real client mints them per launch and rotates the heartbeat one
    every half hour; hardcoding them would pin three immutable UUIDs to every request this
    tool ever makes, which is a stabler identifier than sending nothing at all. Discord
    marks only `os`, `browser`, `client_build_number`, `release_channel` and `system_locale`
    as required, so omission is well-formed.
  - `cf_clearance` is never persisted. It is bound to the IP, User-Agent and TLS fingerprint
    that earned it, so replaying a stale one is worse than arriving without it.
"""

import base64
import json
import os
import re
import time

from loguru import logger

from discord_message_retriever.backoff import DEFAULT_DATA_DIR

# --- what we claim to be ------------------------------------------------------------------

# The impersonation profile and the User-Agent are one decision, not two: the profile fixes
# the TLS and h2 fingerprints, the User-Agent announces a version, and a mismatch between
# them is exactly the kind of cross-layer contradiction this module exists to remove. Bump
# both together, and only to a target curl_cffi actually ships - `curl-cffi update` refreshes
# the fingerprint database without needing a new release.
IMPERSONATE = "chrome146"
USER_AGENT = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/146.0.0.0 Safari/537.36"

# Chrome freezes the macOS version it reports at 10.15.7, which is why this does not track
# the real OS and must not be "corrected" to it.
OS_NAME = "Mac OS X"
OS_VERSION = "10.15.7"

ORIGIN = "https://discord.com"
APP_BASE = f"{ORIGIN}/channels"

# `system_locale` and `x-discord-locale` genuinely disagree on a real client - the first is
# the browser's, the second is the account's - so mirroring both is more faithful than
# picking one and using it twice.
SYSTEM_LOCALE = "en-AU"
DISCORD_LOCALE = "en-US"
ACCEPT_LANGUAGE = "en-AU,en;q=0.9,en-US;q=0.8,en-GB-oxendict;q=0.7,sv;q=0.6"

# Discord's epoch, for shaping the snowflake half of a new installation id. retriever keeps
# its own copy for reading timestamps off message ids; duplicating one constant is cheaper
# than importing the module that imports this one.
DISCORD_EPOCH = 1420070400000

# Used when the live build number cannot be fetched. It goes stale within days, which is the
# whole reason fetch_build_number exists, but a stale number beats no header at all.
FALLBACK_BUILD_NUMBER = 589089

# The web client's build number moves several times a week. Once a day is often enough to
# stay current and rare enough that the two extra requests do not matter.
BUILD_NUMBER_MAX_AGE = 24 * 60 * 60

IDENTITY_FILENAME = "identity.json"
COOKIE_FILENAME = "cookies.json"
STATE_VERSION = 1

# Never written to disk, however we come by it. See the module docstring.
UNPERSISTED_COOKIES = frozenset({"cf_clearance"})


def new_installation_id():
    """A fresh installation id, shaped like the one a real client mints.

    A real installation keeps this for months, so it is minted once and then persisted
    rather than remade per run: a brand-new installation id appearing on an established
    account is itself a signal.

    Deliberately generated rather than compiled in. A captured constant would hand every
    copy of this tool one real device's identifier - a privacy leak for whoever it was taken
    from, and a worse signal than the one it was meant to avoid, since that single id would
    then arrive from many accounts and addresses at once. Shape is what has to match, not
    provenance: a snowflake, a dot, and 27 characters of base64url, which is what 20 random
    bytes encode to once the padding comes off.
    """
    snowflake = (int(time.time() * 1000) - DISCORD_EPOCH) << 22
    suffix = base64.urlsafe_b64encode(os.urandom(20)).decode().rstrip("=")
    return f"{snowflake}.{suffix}"


def _write_json_atomic(path, payload):
    """Stage beside `path` and rename over it. Returns True on success.

    The same reasoning as `backoff.AccessBackoff.save`: a half-written state file would be
    discarded on the next load anyway, but losing the whole record to a crash mid-write is a
    worse trade than one extra rename. Failure to save is never fatal - everything this
    module persists is an optimisation that a fresh run can rebuild.
    """
    try:
        parent = os.path.dirname(path)
        if parent:
            os.makedirs(parent, exist_ok=True)
        partial = f"{path}.{os.getpid()}.part"
        with open(partial, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2)
        os.replace(partial, path)
        return True
    except OSError as exc:
        logger.warning(f"Could not save {path}: {exc}")
        return False


def _read_json(path):
    """Read `path`, treating anything unreadable as absent. Never raises."""
    try:
        with open(path, encoding="utf-8") as handle:
            data = json.load(handle)
    except FileNotFoundError:
        return None
    except (OSError, json.JSONDecodeError) as exc:
        logger.warning(f"Ignoring unreadable {path} ({exc}); starting from a fresh identity")
        return None
    return data if isinstance(data, dict) else None


# --- timezone -----------------------------------------------------------------------------


def timezone_name(default="Australia/Sydney"):
    """The system's IANA zone name, as `x-discord-timezone` wants it: "Region/City".

    `datetime.tzname()` answers "AEST", which is an abbreviation rather than a zone, so the
    zone is read from where the platform actually records it. Falling back to a plausible
    fixed zone is better than omitting the header or sending an abbreviation Discord's client
    would never produce.
    """
    configured = os.environ.get("TZ")
    if configured:
        return configured
    try:
        link = os.readlink("/etc/localtime")
    except OSError:
        return default
    # e.g. /var/db/timezone/zoneinfo/Australia/Sydney -> Australia/Sydney
    _, separator, zone = link.partition("/zoneinfo/")
    return zone if separator and zone else default


# --- x-super-properties -------------------------------------------------------------------


def build_super_properties(build_number, user_agent=USER_AGENT):
    """The `x-super-properties` blob: compact JSON, base64'd, in the client's own key order.

    Field order and separators match a real capture byte for byte - the real client emits
    compact JSON with no spaces, and re-encoding a captured payload this way round-trips
    exactly. `browser_version` is parsed back out of the User-Agent rather than tracked
    separately, so the two can never drift apart no matter which profile is pinned above.
    """
    match = re.search(r"Chrome/(\S+)", user_agent)
    payload = {
        "os": OS_NAME,
        "browser": "Chrome",
        "device": "",
        "system_locale": SYSTEM_LOCALE,
        "has_client_mods": False,
        "browser_user_agent": user_agent,
        "browser_version": match.group(1) if match else "",
        "os_version": OS_VERSION,
        # First-touch attribution. A real client carries whatever brought it to Discord
        # originally and never changes it, so this stays fixed rather than being randomised.
        "referrer": "https://www.google.com/",
        "referring_domain": "www.google.com",
        "search_engine": "google",
        "referrer_current": "https://discord.com/",
        "referring_domain_current": "discord.com",
        "release_channel": "stable",
        "client_build_number": int(build_number),
        "client_event_source": None,
    }
    encoded = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return base64.b64encode(encoded).decode("ascii")


# --- referer ------------------------------------------------------------------------------


_GUILD_IN_PATH = re.compile(r"/guilds/(\d+)")
_CHANNEL_IN_PATH = re.compile(r"/channels/(\d+)")
_CHANNEL_IN_QUERY = re.compile(r"[?&]channel_id=(\d+)")


def referer_for(url, channel_guilds=None):
    """Where a real client would have been standing when it made this request.

    Derived from the API URL alone, which is what keeps this out of every call site's
    signature: the ids that decide the answer are already in the URL. `channel_guilds` maps a
    channel id to its guild, filled in as the run learns them, so a bare `/channels/{id}`
    request can still name its guild. Unknown channels fall back to the `@me` form, which is
    also the genuinely correct answer for a DM.
    """
    guild = _GUILD_IN_PATH.search(url)
    if guild:
        scoped = _CHANNEL_IN_QUERY.search(url)
        return f"{APP_BASE}/{guild.group(1)}/{scoped.group(1)}" if scoped else f"{APP_BASE}/{guild.group(1)}"

    channel = _CHANNEL_IN_PATH.search(url)
    if channel:
        channel_id = channel.group(1)
        parent = (channel_guilds or {}).get(channel_id) or "@me"
        return f"{APP_BASE}/{parent}/{channel_id}"

    return f"{APP_BASE}/@me"


# --- headers ------------------------------------------------------------------------------


def build_headers(method, url, token, super_properties, installation_id, channel_guilds=None):
    """The per-request header set, layered over curl_cffi's Chrome profile.

    curl_cffi supplies the browser-standard headers in Chrome's own wire order, but its
    profile describes a *top-level navigation* - it sends `accept: text/html...`,
    `sec-fetch-mode: navigate`, `sec-fetch-dest: document`, `upgrade-insecure-requests: 1`
    and `sec-fetch-user: ?1`. None of that belongs on an XHR to the API. Naming a header that
    the profile already sends replaces its value in place, keeping Chrome's ordering, and
    setting one to None drops it, so the navigation-only headers are removed outright.

    Headers the profile has no opinion on are appended after that block, in the order given
    here. That is not quite Chrome's true order - DevTools sorts headers alphabetically when
    it writes "Copy as cURL", so a capture cannot tell us where Chrome really puts `referer`
    among the rest - but the set and the values are exact, which is what carries the weight.
    """
    headers = {
        # Overridden in place: navigation values replaced with the fetch equivalents.
        "accept": "*/*",
        "accept-language": ACCEPT_LANGUAGE,
        "user-agent": USER_AGENT,
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-origin",
        "priority": "u=1, i",
        # Dropped: a navigation sends these, a fetch never does.
        "upgrade-insecure-requests": None,
        "sec-fetch-user": None,
        # Appended, in this order.
        "authorization": token,
        "dnt": "1",
        "x-debug-options": "bugReporterEnabled",
        "x-discord-locale": DISCORD_LOCALE,
        "x-discord-timezone": timezone_name(),
        "x-installation-id": installation_id,
        "x-super-properties": super_properties,
    }
    # Per the Fetch spec a same-origin GET carries no Origin, but every other method does -
    # so the deleter's DELETEs need one and the read path must not have one.
    if method.upper() != "GET":
        headers["origin"] = ORIGIN
    headers["referer"] = referer_for(url, channel_guilds)
    return headers


# --- build number -------------------------------------------------------------------------


_BUILD_NUMBER_PATTERN = re.compile(r'"BUILD_NUMBER"\s*:\s*"?(\d{6,9})"?')


def fetch_build_number(session):
    """The web client's current build number, or None if it could not be determined.

    Discord does not publish this, but it does not hide it either: the login page carries a
    `window.GLOBAL_ENV` blob that the client reads on boot, and `BUILD_NUMBER` is in it. So
    this is one unauthenticated page load with no JavaScript to parse - the bundles are a
    dead end anyway, since there are over two hundred of them and the number is not in any.

    Still written to never raise. The blob has changed shape before and will again, and a
    fidelity nicety must not be able to end a multi-hour run.

    Returns None rather than the fallback so the caller can tell "could not fetch" from
    "fetched, and it happens to equal the fallback", which decides whether to re-check later.
    """
    try:
        page = session.get(f"{ORIGIN}/login")
        if page.status_code >= 400:
            logger.warning(f"Could not read the build number: HTTP {page.status_code} from {ORIGIN}/login")
            return None

        match = _BUILD_NUMBER_PATTERN.search(page.text)
        if match:
            return int(match.group(1))

        logger.warning("Could not find BUILD_NUMBER on the login page; GLOBAL_ENV has probably changed shape")
        return None
    except Exception as exc:  # noqa: BLE001 - a fidelity nicety must never be able to end a run
        logger.warning(f"Could not read the build number ({type(exc).__name__}: {exc}); using the last known one")
        return None


# --- persisted identity -------------------------------------------------------------------


class Identity:
    """The parts of "which installation is this" that must survive between runs.

    A real client is one long-lived installation: the same installation id for months, the
    same cookies, a build number that tracks the deployed one. Rebuilding all of that on
    every process start is what made each run look like a new device, so it is written down.

    Like `backoff.AccessBackoff`, this is an optimisation rather than a source of truth -
    every read path treats corruption and absence as "start fresh", and losing the file costs
    one run's worth of continuity and nothing else.
    """

    def __init__(self, path, installation_id=None, build_number=None, checked_at=0.0):
        self.path = path
        self.installation_id = installation_id or new_installation_id()
        self.build_number = build_number
        self.checked_at = checked_at
        # A minted id only becomes an installation once it survives the run that made it, so
        # a fresh one starts dirty. A loaded one is already on disk, so it starts clean.
        self._dirty = not installation_id

    @classmethod
    def load(cls, data_dir=DEFAULT_DATA_DIR):
        path = os.path.join(data_dir, IDENTITY_FILENAME)
        data = _read_json(path)
        if not data or data.get("version") != STATE_VERSION:
            return cls(path)
        build_number = data.get("build_number")
        return cls(
            path,
            installation_id=data.get("installation_id"),
            build_number=build_number if isinstance(build_number, int) else None,
            checked_at=data.get("checked_at") or 0.0,
        )

    def save(self):
        if not self._dirty:
            return
        payload = {
            "version": STATE_VERSION,
            "installation_id": self.installation_id,
            "build_number": self.build_number,
            "checked_at": self.checked_at,
        }
        if _write_json_atomic(self.path, payload):
            self._dirty = False

    def resolve_build_number(self, session, now=None):
        """The build number to advertise, refreshing it at most once a day.

        Falls back to the last known value, and then to the compiled-in one, so this always
        answers with something usable.
        """
        now = now if now is not None else time.time()
        if self.build_number and (now - self.checked_at) < BUILD_NUMBER_MAX_AGE:
            return self.build_number

        fetched = fetch_build_number(session)
        if fetched is not None:
            if fetched != self.build_number:
                logger.info(f"Discord web client build number is now {fetched}")
            self.build_number = fetched
            self.checked_at = now
            self._dirty = True
        elif not self.build_number:
            # Nothing cached and nothing fetched: use the compiled-in value, but do not
            # record it as checked, so the next run tries again rather than waiting a day.
            return FALLBACK_BUILD_NUMBER

        return self.build_number


# --- persisted cookies --------------------------------------------------------------------


def load_cookies(data_dir=DEFAULT_DATA_DIR):
    """Cookies from a previous run, as a plain dict. Missing or corrupt reads as empty."""
    data = _read_json(os.path.join(data_dir, COOKIE_FILENAME))
    if not data or data.get("version") != STATE_VERSION:
        return {}
    jar = data.get("cookies")
    if not isinstance(jar, dict):
        return {}
    return {name: value for name, value in jar.items() if isinstance(value, str) and name not in UNPERSISTED_COOKIES}


def save_cookies(session, data_dir=DEFAULT_DATA_DIR):
    """Write back whatever the session collected, minus the ones we refuse to keep."""
    try:
        jar = {name: value for name, value in dict(session.cookies).items() if name not in UNPERSISTED_COOKIES}
    except Exception as exc:  # noqa: BLE001 - end-of-run bookkeeping must not fail the run
        logger.warning(f"Could not read cookies off the session ({type(exc).__name__}: {exc})")
        return
    if not jar:
        return
    _write_json_atomic(os.path.join(data_dir, COOKIE_FILENAME), {"version": STATE_VERSION, "cookies": jar})
