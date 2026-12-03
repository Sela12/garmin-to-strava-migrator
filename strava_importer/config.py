"""Single source of truth for application configuration.

Holds the ``AppConfig`` dataclass, the environment loading (``.env`` via
python-dotenv) and the validation rules that ``main.py`` applies before
running the uploader.
"""
from __future__ import annotations

from dataclasses import MISSING, dataclass, fields
from os import getenv
from pathlib import Path

from dotenv import load_dotenv

from .exceptions import ConfigError


@dataclass
class AppConfig:
    """Configuration loaded from CLIENT_ID, CLIENT_SECRET, AUTH_CODE and
    FIT_FOLDER."""
    client_id: str
    client_secret: str
    auth_code: str
    fit_folder: Path
    token_file: Path | None = None
    # Upload tuning with defaults sized for Strava's default app tier.
    request_timeout: float = 60.0
    wave_size: int = 100  # POSTs claim the POST share of a 15-min window
    poll_first_wait: float = 20.0  # first status check this long after POST
    poll_backoff_factor: float = 1.5
    poll_interval_cap: float = 90.0
    max_poll_attempts: int = 40  # per upload before giving up

    @classmethod
    def from_env(cls) -> AppConfig:
        """Build the config from env vars (and `.env`). Fields without a
        default are required, read from the uppercased field name."""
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
        )
