"""Utility helpers for the Strava importer project.

Contains the logging configuration helper used by `main.py`, plus shared
parsers for Strava's rate-limit headers and the 429 wait fallback.
"""
import logging
import time
from collections.abc import Mapping
from pathlib import Path


def configure_logging(log_file: str = "strava_upload.log", level: int = logging.INFO, truncate: bool = True) -> None:
    """Configure root logger to write to both console and file.

    If `truncate` is True and the file exists, it will be truncated at startup.
    """
    log_path = Path(log_file)
    log_path.parent.mkdir(parents=True, exist_ok=True)

    if truncate and log_path.exists():
        log_path.write_text("", encoding="utf-8")

    root = logging.getLogger()
    root.setLevel(level)

    # Remove existing handlers to avoid duplicates
    for h in list(root.handlers):
        root.removeHandler(h)

    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")

    # File handler: detailed INFO level logs
    fh = logging.FileHandler(log_file, encoding="utf-8")
    fh.setFormatter(fmt)
    fh.setLevel(level)

    # Console handler: minimal output, only WARNING+ messages
    ch = logging.StreamHandler()
    ch.setFormatter(fmt)
    ch.setLevel(logging.WARNING)
    root.addHandler(ch)

    root.addHandler(fh)


def parse_retry_after(headers: Mapping[str, object] | None) -> float | None:
    """Extract a `Retry-After` delay in seconds from response headers.

    Returns None when the header is absent or not a number. Handles both
    capitalizations because some layers pass plain dicts (case-sensitive).
    """
    if not headers:
        return None
    raw = headers.get("Retry-After") or headers.get("retry-after")
    if raw is None:
        return None
    try:
        return float(raw)
    except (TypeError, ValueError):
        return None


def parse_quota(headers: Mapping[str, object] | None) -> tuple[int | None, int | None]:
    """Remaining short-window budget from Strava's rate-limit headers.

    ``X-RateLimit-Limit/Usage`` and ``X-ReadRateLimit-Limit/Usage`` carry
    comma-separated "15-minute, daily" pairs on every API response. Returns
    ``(overall_left, read_left)``; either is None when its headers are absent.
    """
    if not headers:
        return None, None
    lowered = {str(k).lower(): v for k, v in headers.items()}

    def short_left(limit_key: str, usage_key: str) -> int | None:
        try:
            return int(str(lowered[limit_key]).split(",")[0]) - int(str(lowered[usage_key]).split(",")[0])
        except (KeyError, ValueError):
            return None

    return (
        short_left("x-ratelimit-limit", "x-ratelimit-usage"),
        short_left("x-readratelimit-limit", "x-readratelimit-usage"),
    )


def seconds_to_rate_limit_reset() -> float:
    """Seconds until the next Strava 15-minute quota boundary (:00/:15/:30/:45).

    Per Strava's docs the window resets at natural quarter-hour marks and a
    429'd request still counts toward the daily limit, so waiting to the
    boundary beats blind retries. The pad absorbs clock skew.
    """
    return 900 - (time.time() % 900) + 2
