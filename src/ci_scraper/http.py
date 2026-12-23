"""Polite HTTP client: retries with backoff, per-host rate limiting, robots.txt."""

from __future__ import annotations

import logging
import threading
import time
from urllib.parse import urljoin, urlsplit

import requests
from protego import Protego
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from ci_scraper.errors import ResponseTooLarge, RobotsDisallowed, SiteRefused

log = logging.getLogger(__name__)


class HttpClient:
    # Shared across instances so two sources hitting the same host stay throttled; the time
    # of the latest request each host was given (possibly still in the future: a reserved slot).
    _host_last_request: dict[str, float] = {}
    _throttle_lock = threading.Lock()
    # Hosts that ask for more time between requests than our own rate limit (e.g. an API's
    # terms of use). Per host, so the other sites a source reads keep the usual limit.
    _host_min_interval: dict[str, float] = {}
    # Per site: its rules; True = no robots.txt, all allowed; False = it refuses us (401/403);
    # a str = why robots.txt could not be read (5xx, network error), so nothing is fetched.
    _robots_cache: dict[str, Protego | bool | str] = {}
    MAX_REDIRECTS = 10

    def __init__(
        self,
        user_agent: str,
        timeout: float = 30.0,
        rate_limit_seconds: float = 2.0,
        respect_robots: bool = True,
        retries: int = 3,
    ):
        self.user_agent = user_agent
        self.timeout = timeout
        self.rate_limit_seconds = rate_limit_seconds
        self.respect_robots = respect_robots
        self.retries = retries
        self.headers = {"User-Agent": user_agent, "Accept-Language": "en;q=0.9,*;q=0.5"}
        # requests does not promise a Session is thread-safe, and news articles are read by
        # several threads at once (news.fetch_articles): each thread gets its own sessions.
        self._local = threading.local()
        self._sessions: list[requests.Session] = []
        self._sessions_lock = threading.Lock()

    def _new_session(self, *, retry: bool) -> requests.Session:
        session = requests.Session()
        session.headers.update(self.headers)
        if retry:
            adapter = HTTPAdapter(max_retries=Retry(
                total=self.retries,
                backoff_factor=1.5,
                status_forcelist=(429, 500, 502, 503, 504),
                allowed_methods=frozenset({"GET", "HEAD"}),
                respect_retry_after_header=True,
            ))
            session.mount("http://", adapter)
            session.mount("https://", adapter)
        with self._sessions_lock:
            self._sessions.append(session)
        return session

    @property
    def session(self) -> requests.Session:
        """This thread's session, with retries."""
        if getattr(self._local, "session", None) is None:
            self._local.session = self._new_session(retry=True)
        return self._local.session

    @property
    def _once(self) -> requests.Session:
        """This thread's session without retries: for optional pages."""
        if getattr(self._local, "once", None) is None:
            self._local.once = self._new_session(retry=False)
        return self._local.once

    # -- robots.txt ---------------------------------------------------------
    def allowed(self, url: str) -> bool:
        parts = urlsplit(url)
        base = f"{parts.scheme}://{parts.netloc}"
        # Protego, not urllib.robotparser: the latter ignores "*" wildcards before Python 3.15.
        rules = self._robots_cache.get(base)
        if rules is None:
            rules = self._read_robots(base, parts.netloc)
            self._robots_cache[base] = rules
        if isinstance(rules, str):
            return False
        return rules if isinstance(rules, bool) else rules.can_fetch(url, self.user_agent)

    def _read_robots(self, base: str, host: str) -> Protego | bool | str:
        """RFC 9309: a missing robots.txt (4xx) allows everything; one the server fails to
        serve (5xx) or that cannot be reached disallows everything until it can be read,
        which here means for the rest of this run. 401/403 is taken as the site refusing us."""
        try:
            self._throttle(host)
            resp = self.session.get(f"{base}/robots.txt", timeout=self.timeout)
        except requests.RequestException as e:
            # Includes 5xx answers still failing after the retries (urllib3 RetryError).
            reason = type(e).__name__
        else:
            if resp.status_code in (401, 403):
                return False
            if resp.status_code < 400:
                return Protego.parse(resp.text)
            if resp.status_code < 500:
                return True
            reason = f"HTTP {resp.status_code}"
        log.warning("Could not read %s/robots.txt (%s); not fetching from %s this run", base, reason, host)
        return reason

    # -- throttling -----------------------------------------------------------
    def _throttle(self, host: str) -> None:
        # Threads fetching articles at once each take the next free slot for the host, so a
        # host still gets at most one request per rate_limit_seconds.
        with self._throttle_lock:
            now = time.monotonic()
            last = self._host_last_request.get(host)
            gap = max(self.rate_limit_seconds, self._host_min_interval.get(host, 0.0))
            start = now if last is None else max(now, last + gap)
            self._host_last_request[host] = start
        if start > now:
            time.sleep(start - now)

    @classmethod
    def set_min_interval(cls, host: str, seconds: float) -> None:
        """At least ``seconds`` between requests to ``host``, whatever a source's own rate limit."""
        with cls._throttle_lock:
            cls._host_min_interval[host] = max(seconds, cls._host_min_interval.get(host, 0.0))

    def throttle(self, host: str) -> None:
        """Rate-limit only; for libraries that make their own requests to ``host``."""
        self._throttle(host)

    def before_request(self, url: str) -> None:
        """robots check + throttle; call this before any non-requests fetch (e.g. a browser)."""
        if self.respect_robots and not self.allowed(url):
            parts = urlsplit(url)
            rules = self._robots_cache.get(f"{parts.scheme}://{parts.netloc}")
            if rules is False:
                raise SiteRefused(f"{parts.netloc} refuses automated access (robots.txt answered 401/403)", url)
            if isinstance(rules, str):
                raise RobotsDisallowed(f"{parts.netloc}/robots.txt could not be read ({rules}); "
                                       "nothing is fetched from the site until it can be")
            raise RobotsDisallowed(f"robots.txt disallows {url}")
        self._throttle(urlsplit(url).netloc)

    def close(self) -> None:
        with self._sessions_lock:
            sessions, self._sessions = self._sessions, []
        for session in sessions:
            session.close()
        self._local = threading.local()

    def get(self, url: str, *, retry: bool = True, **kwargs) -> requests.Response:
        """Redirects are followed one at a time, so robots.txt and the rate limit of every address
        on the way apply, not only those of the first one."""
        session = self.session if retry else self._once
        kwargs.setdefault("timeout", self.timeout)
        for _ in range(self.MAX_REDIRECTS + 1):
            self.before_request(url)
            resp = session.get(url, allow_redirects=False, **kwargs)
            target = session.get_redirect_target(resp)
            if target is None:
                resp.raise_for_status()
                return resp
            resp.close()
            url = urljoin(resp.url, target)
            kwargs.pop("params", None)       # the new address is complete
        raise requests.TooManyRedirects(f"more than {self.MAX_REDIRECTS} redirects, the last to {url}")

    def get_bytes(self, url: str, max_bytes: int, **kwargs) -> bytes:
        """The body of ``url``, read in chunks; raises ResponseTooLarge past ``max_bytes``, so a
        huge or endless response is never held in memory. Counts the bytes after HTTP
        decompression (Content-Encoding), so a small compressed body cannot expand unchecked."""
        with self.get(url, stream=True, **kwargs) as resp:
            chunks, size = [], 0
            for chunk in resp.iter_content(1 << 16):
                size += len(chunk)
                if size > max_bytes:
                    raise ResponseTooLarge(f"{url} is larger than {max_bytes / 1e6:g} MB")
                chunks.append(chunk)
        return b"".join(chunks)
