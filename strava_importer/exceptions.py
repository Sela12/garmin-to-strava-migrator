"""Custom exceptions for the strava_importer package."""


class ConfigError(ValueError):
    """Raised when required environment configuration is missing."""
