"""Single source of truth for application configuration and its errors.

Holds the ``AppConfig`` dataclass, the ``ConfigError`` it raises and the
environment loading (``.env`` via python-dotenv).
"""
from __future__ import annotations

from dataclasses import MISSING, dataclass, fields
from os import getenv
from pathlib import Path

from dotenv import load_dotenv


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
    max_concurrent: int = 5

    @classmethod
    def from_env(cls) -> AppConfig:
        """Build the configuration from environment variables (and `.env`).

        Fields without a default are required and read from the environment
        variable named after the field itself, uppercased
        (client_id -> CLIENT_ID, etc.).

        Raises
        ------
        ConfigError
            If required credentials or ``FIT_FOLDER`` are missing.
        ValueError
            If ``MAX_CONCURRENT`` is set to a non-integer value.
        """
        load_dotenv(encoding="utf-8")

        required_fields = [
            field.name
            for field in fields(cls)
            if field.default is MISSING and field.default_factory is MISSING
        ]
        env_values = {name: getenv(name.upper()) for name in required_fields}

        if not (env_values["client_id"] and env_values["client_secret"] and env_values["auth_code"]):
            raise ConfigError(
                "Missing Strava credentials. Please set CLIENT_ID, CLIENT_SECRET and AUTH_CODE in your environment or .env file."
            )
        if not env_values["fit_folder"]:
            raise ConfigError("Missing FIT_FOLDER in environment or .env. Please set FIT_FOLDER to your FIT files folder.")

        return cls(
            client_id=env_values["client_id"],
            client_secret = env_values["client_secret"],
            auth_code=env_values["auth_code"],
            fit_folder=Path(env_values["fit_folder"]),
            max_concurrent=int(getenv("MAX_CONCURRENT", "5")),
        )
