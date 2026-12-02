"""OAuth token handling for the Strava API.

Defines the token model, the :class:`TokenStore` abstraction (file-based
implementation included) and :class:`StravaAuth`, which exchanges the
one-time authorization code for tokens and refreshes them.
"""
import json
import logging
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from pathlib import Path

import requests

logger = logging.getLogger(__name__)


@dataclass
class TokenInfo:
    """Container for access/refresh token information."""
    access_token: str
    refresh_token: str | None
    expires_at: int


class TokenStore(ABC):
    """Abstract base class for token persistence strategies."""

    @abstractmethod
    def load(self) -> TokenInfo | None:
        """Load and return stored token, or None if not found."""

    @abstractmethod
    def save(self, token: TokenInfo) -> None:
        """Persist token to storage."""


class FileTokenStore(TokenStore):
    """Token storage backed by a JSON file."""

    def __init__(self, file_path: Path | str) -> None:
        """Initialize with a file path for token storage."""
        self.file_path = Path(file_path)

    def load(self) -> TokenInfo | None:
        """Load token from JSON file if it exists."""
        try:
            if not self.file_path.exists():
                return None
            with open(self.file_path, "r", encoding="utf-8") as f:
                data = json.load(f)
            token = TokenInfo(
                access_token=data["access_token"],
                refresh_token=data.get("refresh_token"),
                expires_at=int(data.get("expires_at", 0)),
            )
            logger.debug("Loaded token from %s", self.file_path)
            return token
        except Exception:
            logger.exception("Failed to load token from %s", self.file_path)
            return None

    def save(self, token: TokenInfo) -> None:
        """Persist token to JSON file."""
        try:
            payload = {
                "access_token": token.access_token,
                "refresh_token": token.refresh_token,
                "expires_at": token.expires_at,
            }
            self.file_path.parent.mkdir(parents=True, exist_ok=True)
            with open(self.file_path, "w", encoding="utf-8") as f:
                json.dump(payload, f)
            logger.debug("Saved token to %s", self.file_path)
        except Exception:
            logger.exception("Failed to save token to %s", self.file_path)


class StravaAuth:
    """Handles exchanging the auth code and refreshing tokens."""
    TOKEN_URL = "https://www.strava.com/oauth/token"

    def __init__(
        self,
        client_id: str,
        client_secret: str,
        auth_code: str,
        token_store: TokenStore | None = None,
        token_file: Path | None = None,
    ) -> None:
        """Initialize the auth helper.

        Parameters
        ----------
        client_id: str
            Strava client id.
        client_secret: str
            Strava client secret.
        auth_code: str
            One-time authorization code.
        token_store: TokenStore | None
            TokenStore implementation for persistence (defaults to FileTokenStore).
        token_file: Path | None
            Path for FileTokenStore (backward compatibility). Ignored if token_store provided.
        """
        self.client_id = client_id
        self.client_secret = client_secret
        self.auth_code = auth_code

        # Backward compatibility: if no token_store provided, create FileTokenStore
        if token_store is None:
            token_path = token_file if token_file else Path.home() / ".strava_tokens.json"
            token_store = FileTokenStore(token_path)

        self.token_store = token_store
        self.token: TokenInfo | None = None
        self._load_from_store()

    def _load_from_store(self) -> None:
        try:
            self.token = self.token_store.load()
            if self.token:
                logger.debug("Loaded tokens from store")
        except Exception:
            logger.exception("Failed to load token from store; will exchange code")

    def _save_to_store(self) -> None:
        if not self.token:
            return
        try:
            self.token_store.save(self.token)
            logger.debug("Saved tokens to store")
        except Exception:
            logger.exception("Failed to save token to store")

    def _post_token_request(
        self,
        payload: dict[str, str],
        *,
        form_encoded: bool,
        fallback_refresh_token: str | None,
    ) -> TokenInfo:
        """POST to the token endpoint and build a TokenInfo from the response.

        ``exchange_code`` sends the payload as JSON while ``refresh`` sends it
        as form data; everything else (timeout, error handling, token field
        mapping) is shared here. ``fallback_refresh_token`` is used when the
        response omits the ``refresh_token`` key entirely.
        """
        if form_encoded:
            resp = requests.post(self.TOKEN_URL, data=payload, timeout=30)
        else:
            resp = requests.post(self.TOKEN_URL, json=payload, timeout=30)
        resp.raise_for_status()
        data = resp.json()
        refresh_token = data["refresh_token"] if "refresh_token" in data else fallback_refresh_token
        return TokenInfo(
            access_token=data["access_token"],
            refresh_token = refresh_token,
            expires_at=int(time.time()) + int(data.get("expires_in", 0)),
        )

    def exchange_code(self) -> TokenInfo:
        """Exchange the one-time authorization code for a new token."""
        token = self._post_token_request(
            {
                "client_id": self.client_id,
                "client_secret": self.client_secret,
                "code": self.auth_code,
                "grant_type": "authorization_code",
            },
            form_encoded=False,
            fallback_refresh_token=None,
        )
        self.token = token
        self._save_to_store()
        logger.info("Exchanged code for access token, expires_at=%s", token.expires_at)
        return token

    def refresh(self) -> TokenInfo:
        """Refresh the access token using the stored refresh token."""
        if not self.token or not self.token.refresh_token:
            raise RuntimeError("No refresh token available")
        token = self._post_token_request(
            {
                "client_id": self.client_id,
                "client_secret": self.client_secret,
                "grant_type": "refresh_token",
                "refresh_token": self.token.refresh_token,
            },
            form_encoded=True,
            fallback_refresh_token=self.token.refresh_token,
        )
        self.token = token
        self._save_to_store()
        logger.info("Refreshed access token, new expires_at=%s", token.expires_at)
        return token

    def ensure_token(self) -> str:
        """Return a valid access token, exchanging or refreshing as needed."""
        if not self.token:
            self.exchange_code()
        if self.token and self.token.expires_at - int(time.time()) < 60:
            try:
                self.refresh()
            except Exception:
                logger.exception("Token refresh failed; attempting exchange code")
                self.exchange_code()
        if not self.token:
            raise RuntimeError("Failed to obtain token")
        return self.token.access_token
