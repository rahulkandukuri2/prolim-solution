"""Google Play: recent reviews and app-level stats (via the google-play-scraper package)."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Iterator

from ci_scraper.connectors.base import Connector
from ci_scraper.errors import MissingDependency
from ci_scraper.models import Record
from ci_scraper.news import word_pattern
from ci_scraper.registry import register

HOST = "play.google.com"


def _gps():
    try:
        import google_play_scraper
    except ImportError:
        raise MissingDependency("google-play-scraper", "all") from None
    return google_play_scraper


def _utc(dt: datetime) -> datetime:
    # google-play-scraper builds datetimes with datetime.fromtimestamp(), i.e. naive
    # *local* time of the machine running the scraper. astimezone() on a naive value
    # assumes local time, so this yields the true instant in UTC.
    return dt.astimezone(timezone.utc)


def _iso(dt: datetime | None) -> str | None:
    """ISO-8601 in UTC with an explicit offset, e.g. 2026-11-20T06:40:00+00:00."""
    return _utc(dt).isoformat() if dt else None


def _parse_watermark(value: str | None) -> datetime | None:
    """State written before 2026-11-20 holds naive local timestamps; newer state is UTC."""
    if not value:
        return None
    return _utc(datetime.fromisoformat(value))


class _PlayBase(Connector):
    """google-play-scraper makes the requests itself. The listing address is checked against
    robots.txt before the library calls it. Reviews are always collected: Play's robots.txt
    disallows "/_", where the library reads them, so they are only rate-limited, not checked."""

    required_params = ("app_id",)

    def _locale(self) -> tuple[str, str]:
        return (
            str(self.params.get("language", self.client.client.language)).lower(),
            str(self.params.get("country", self.client.client.country)).lower(),
        )

    def _url(self) -> str:
        return f"https://{HOST}/store/apps/details?id={self.params['app_id']}"

    def _listing_url(self) -> str:
        """The address google-play-scraper reads a listing from."""
        lang, country = self._locale()
        return f"{self._url()}&hl={lang}&gl={country}"


def review_filter(params: dict[str, Any]):
    """params.keywords: for an app that sells more than the tracked market (e.g. one app for mobile,
    broadband and TV), keep only reviews naming one of these words. None = keep every review."""
    patterns = [word_pattern(str(k)) for k in params.get("keywords") or []]
    if not patterns:
        return None
    return lambda *texts: any(p.search(t) for t in texts if t for p in patterns)


def _cutoff(days: Any) -> datetime | None:
    """Start of the look-back window (UTC), or None when no window is configured."""
    return datetime.now(timezone.utc) - timedelta(days=int(days)) if days else None


@register("google_play_reviews")
class GooglePlayReviews(_PlayBase):
    default_record_type = "review"
    description = ("Play Store reviews, newest first. params: app_id, days (look-back window; "
                   "pages back until reached), max_reviews (safety cap per run), count (page "
                   "size, or the fixed number fetched when days is not set), country, language, "
                   "keywords (keep only reviews naming one)")

    def _pages(self, gps) -> Iterator[list[dict]]:
        """Yield pages of reviews, newest first, until the library runs out."""
        lang, country = self._locale()
        page_size = int(self.params.get("count", 200))
        token = None
        while True:
            self.http.throttle(HOST)    # not robots-checked: see _PlayBase
            if token is None:
                rows, token = gps.reviews(self.params["app_id"], lang=lang, country=country,
                                          sort=gps.Sort.NEWEST, count=page_size)
            else:
                rows, token = gps.reviews(self.params["app_id"], continuation_token=token)
            if not rows:
                return
            self.fetched = (self.fetched or 0) + len(rows)
            yield rows
            if token is None or getattr(token, "token", None) is None:
                return

    def fetch(self) -> Iterator[Record]:
        gps = _gps()
        cutoff = _cutoff(self.params.get("days"))
        last = _parse_watermark(self.state.get("last_review_at"))
        covered = _parse_watermark(self.state.get("covered_since"))
        # Backfill: the window reaches further back than any earlier run covered, so ignore
        # the watermark once and walk back to the cutoff. Re-sent reviews are harmless:
        # CORE keeps one version per (record_key, content hash).
        backfill = cutoff is not None and (covered is None or covered > cutoff)
        stop_at = cutoff if backfill else max(filter(None, (last, cutoff)), default=None)
        max_reviews = int(self.params.get("max_reviews", 20000))

        if cutoff is None:  # legacy mode: one batch of the newest `count` reviews
            pages: Iterator[list[dict]] = iter([next(self._pages(gps), [])])
        else:
            pages = self._pages(gps)

        wanted = review_filter(self.params)
        # `taken` counts every review in the window, kept or filtered out: max_reviews bounds the
        # work a run does, and the watermark must move past filtered reviews too.
        newest, taken, done = last, 0, False
        self.fetched = 0
        for rows in pages:
            for r in rows:
                at_dt = _utc(r["at"]) if r.get("at") else None
                if stop_at and at_dt and at_dt <= stop_at:
                    done = cutoff is not None  # newest-first: everything after is older
                    continue
                if taken >= max_reviews:
                    done = True
                    break
                if at_dt and (newest is None or at_dt > newest):
                    newest = at_dt
                taken += 1
                if wanted is None or wanted(r.get("content")):
                    yield self._review(r, at_dt)
            if done:
                break

        self.new_state = {"last_review_at": newest.isoformat() if newest else None}
        if cutoff is not None:
            # A run cut short by max_reviews left a gap behind the new watermark, so nothing
            # counts as covered and the next run walks the whole window again.
            if taken >= max_reviews:
                self.new_state["covered_since"] = None
                self.warnings.append(f"stopped at max_reviews={max_reviews}; raise it to cover the full window")
            else:
                self.new_state["covered_since"] = (cutoff if backfill else covered).isoformat()

    def _review(self, r: dict, at_dt: datetime | None) -> Record:
        # Reviewer names and avatars are deliberately not stored.
        return self.record(
            r["reviewId"],
            {
                "store": "google_play",
                "app_id": self.params["app_id"],
                "rating": r.get("score"),
                "title": None,
                "text": r.get("content"),
                "thumbs_up": r.get("thumbsUpCount"),
                "app_version": r.get("reviewCreatedVersion") or r.get("appVersion"),
                "reviewed_at": at_dt.isoformat() if at_dt else None,
                "reply_text": r.get("replyContent"),
                "replied_at": _iso(r.get("repliedAt")),
            },
            url=self._url(),
        )


@register("google_play_app")
class GooglePlayApp(_PlayBase):
    default_record_type = "app_stats"
    description = "Daily snapshot of a Play Store listing. params: app_id, country, language"

    def fetch(self) -> Iterator[Record]:
        gps = _gps()
        lang, country = self._locale()
        self.http.before_request(self._listing_url())
        a = gps.app(self.params["app_id"], lang=lang, country=country)
        day = datetime.now(timezone.utc).date().isoformat()
        yield self.record(
            f"{self.params['app_id']}:{day}",
            {
                "store": "google_play",
                "app_id": self.params["app_id"],
                "snapshot_date": day,
                "title": a.get("title"),
                "developer": a.get("developer"),
                "rating": a.get("score"),
                "ratings_count": a.get("ratings"),
                "reviews_count": a.get("reviews"),
                "histogram": a.get("histogram"),
                "installs": a.get("installs"),
                "real_installs": a.get("realInstalls"),
                "version": a.get("version"),
                "last_updated": a.get("lastUpdatedOn"),
                "price": a.get("price"),
                "free": a.get("free"),
                "genre": a.get("genre"),
            },
            url=self._url(),
        )
