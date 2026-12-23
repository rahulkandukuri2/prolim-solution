class ScraperError(Exception):
    """Base class for all scraper errors."""


class ConfigError(ScraperError):
    """The client configuration is invalid or incomplete."""


class MissingDependency(ScraperError):
    """An optional package needed by a connector or sink is not installed."""

    def __init__(self, package: str, extra: str):
        super().__init__(
            f"Package '{package}' is required. Install it with: pip install -e \".[{extra}]\""
        )


class ResponseTooLarge(ScraperError):
    """A response was larger than the caller is willing to read."""


class RobotsDisallowed(ScraperError):
    """robots.txt disallows fetching the URL."""


class SiteRefused(RobotsDisallowed):
    """The site will not even show us robots.txt (HTTP 401/403): it refuses automated access."""

    def __init__(self, message: str, url: str | None = None):
        super().__init__(message)
        self.url = url      # the address asked for, which a redirect may have led to
