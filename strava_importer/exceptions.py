"""Custom exceptions for the strava_importer package."""
from __future__ import annotations


class ConfigError(ValueError):
    """Raised when required environment configuration is missing."""
