"""Single source of truth for application configuration.

Holds the ``AppConfig`` dataclass, the environment loading (``.env`` via
python-dotenv) and the validation rules that ``main.py`` applies before
running the uploader.
"""
from __future__ import annotations

from dataclasses import dataclass
from os import getenv
from pathlib import Path

from dotenv import load_dotenv

DEFAULT_MAX_CONCURRENT = 5


class ConfigError(ValueError):
    """Raised when required environment configuration is missing."""


@dataclass
class AppConfig:
    """Application configuration for the Strava uploader.

    Attributes
    ----------
    client_id: str
        Strava application client id.
    client_secret: str
        Strava application client secret.
    auth_code: str
        One-time OAuth authorization code (exchanged for tokens).
    fit_folder: Path
        Folder containing `.fit` files to import.
    token_file: Path | None
        Optional path to persist OAuth tokens (access/refresh).
    max_concurrent: int
        Maximum number of concurrent uploads used by the uploader.
    """
    client_id: str
    client_secret: str
    auth_code: str
    fit_folder: Path
    token_file: Path | None = None
    max_concurrent: int = DEFAULT_MAX_CONCURRENT

    @classmethod
    def from_env(cls) -> AppConfig:
        """Build the configuration from environment variables (and `.env`).

        Raises
        ------
        ConfigError
            If required credentials or ``FIT_FOLDER`` are missing.
        ValueError
            If ``MAX_CONCURRENT`` is set to a non-integer value.
        """
        load_dotenv(encoding="utf-8")

        client_id = getenv("CLIENT_ID")
        client_secret = getenv("CLIENT_SECRET")
        auth_code = getenv("AUTH_CODE")
        fit_folder = getenv("FIT_FOLDER")

        if not client_id or not client_secret or not auth_code:
            raise ConfigError(
                "Missing Strava credentials. Please set CLIENT_ID, CLIENT_SECRET and AUTH_CODE in your environment or .env file."
            )
        if not fit_folder:
            raise ConfigError("Missing FIT_FOLDER in environment or .env. Please set FIT_FOLDER to your FIT files folder.")

        return cls(
            client_id=client_id,
            client_secret = client_secret,
            auth_code=auth_code,
            fit_folder=Path(fit_folder),
            max_concurrent=int(getenv("MAX_CONCURRENT", str(DEFAULT_MAX_CONCURRENT))),
        )
