"""OAuth token handling for the Strava API.

Exchanges the one-time authorization code for tokens, refreshes them and
optionally persists them via a :class:`TokenStore` so the auth code does
not have to be re-exchanged on every run.
"""
import logging
import time
from pathlib import Path

import requests

from .token_store import FileTokenStore, TokenInfo, TokenStore

logger = logging.getLogger(__name__)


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
            # Try to obtain token by exchanging code
            self.exchange_code()
        # refresh if expiring soon
        if self.token and self.token.expires_at - int(time.time()) < 60:
            try:
                self.refresh()
            except Exception:
                logger.exception("Token refresh failed; attempting exchange code")
                self.exchange_code()
        if not self.token:
            raise RuntimeError("Failed to obtain token")
        return self.token.access_token
