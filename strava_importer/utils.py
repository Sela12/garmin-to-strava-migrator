"""Utility helpers for the Strava importer project.

Contains the logging configuration helper used by `main.py` and the shared
``Retry-After`` header parsing used by every 429 handler.
"""
from __future__ import annotations

import logging
from collections.abc import Mapping
from pathlib import Path


def configure_logging(log_file: str = "strava_upload.log", level: int = logging.INFO, truncate: bool = True) -> None:
    """Configure root logger to write to both console and file.

    If `truncate` is True and the file exists, it will be truncated at startup.
    """
    log_path = Path(log_file)
    if log_path.parent and not log_path.parent.exists():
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
