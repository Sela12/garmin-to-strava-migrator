"""OAuth token handling for the Strava API.

Exchanges the one-time authorization code for tokens, refreshes them and
optionally persists them via a :class:`TokenStore` so the auth code does
not have to be re-exchanged on every run.
"""
import logging
import time
from pathlib import Path

from .client import StravaClient
from .token_store import FileTokenStore, TokenInfo, TokenStore

logger = logging.getLogger(__name__)


class StravaAuth:
    """Handles exchanging the auth code and refreshing tokens."""

    def __init__(
        self,
        client_id: str,
        client_secret: str,
        auth_code: str,
        token_store: TokenStore | None = None,
        token_file: Path | None = None,
    ) -> None:
        self.client_id = client_id
        self.client_secret = client_secret
        self.auth_code = auth_code

        # token_file is used by the OAuthCatcher login flow
        if token_store is None:
            token_path = token_file if token_file else Path.home() / ".strava_tokens.json"
            token_store = FileTokenStore(token_path)

        self.token_store = token_store
        self.token: TokenInfo | None = None
        self.client = StravaClient(timeout=30.0)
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

        ``exchange_code`` sends JSON, ``refresh`` sends form data;
        ``fallback_refresh_token`` covers responses omitting refresh_token.
        """
        response = self.client.post_token(payload, form_encoded=form_encoded)
        if response.status >= 400 or not response.data:
            raise RuntimeError(f"Token endpoint returned HTTP {response.status}: {response.data}")
        data = response.data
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
