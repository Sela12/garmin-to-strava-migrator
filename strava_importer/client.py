"""Single place for ALL Strava HTTP: API calls and the OAuth token endpoint.
URLs, auth header, timeout, JSON parsing, and the quota bookkeeping from
X-RateLimit-* response headers live here. Callers decide policy (retry,
backoff, token storage); this module only does the calls."""
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import requests

from .utils import parse_quota, parse_retry_after

if TYPE_CHECKING:
    from .auth import StravaAuth


@dataclass
class ApiResponse:
    """Strava's answer to one API call."""
    status: int
    data: dict[str, Any] | None  # parsed JSON body, None when not JSON
    retry_after: float | None  # wait hint from headers, only when sent


class StravaClient:
    API_URL = "https://www.strava.com/api/v3"
    TOKEN_URL = "https://www.strava.com/oauth/token"

    def __init__(self, auth: "StravaAuth | None" = None, timeout: float = 30.0) -> None:
        # auth is only needed for API calls; token-endpoint calls predate it.
        self.auth = auth
        self.timeout = timeout
        self.session = requests.Session()
        # Remaining 15-minute budgets as last reported by Strava's headers.
        self.overall_left: int | None = None
        self.read_left: int | None = None

    def create_upload(self, fit_path: Path, content: bytes) -> ApiResponse:
        """POST one FIT file to /uploads."""
        response = self.session.post(
            f"{self.API_URL}/uploads",
            headers=self._headers(),
            data={"data_type": "fit"},
            files={"file": (fit_path.name, content, "application/octet-stream")},
            timeout=self.timeout,
        )
        return self._wrap(response)

    def get_upload(self, upload_id: int) -> ApiResponse:
        """GET the status of one upload."""
        response = self.session.get(
            f"{self.API_URL}/uploads/{upload_id}",
            headers=self._headers(),
            timeout=self.timeout,
        )
        return self._wrap(response)

    def post_token(self, payload: dict[str, str], *, form_encoded: bool) -> ApiResponse:
        """POST to the OAuth token endpoint (code exchange / refresh)."""
        if form_encoded:
            response = self.session.post(self.TOKEN_URL, data=payload, timeout=self.timeout)
        else:
            response = self.session.post(self.TOKEN_URL, json=payload, timeout=self.timeout)
        return self._wrap(response)

    def _headers(self) -> dict[str, str]:
        assert self.auth is not None, "API calls need an auth provider"
        return {"Authorization": f"Bearer {self.auth.ensure_token()}"}

    def _wrap(self, response: requests.Response) -> ApiResponse:
        """Track the quota budgets from headers and normalize the response."""
        overall_left, read_left = parse_quota(response.headers)
        if overall_left is not None:
            self.overall_left = overall_left
        if read_left is not None:
            self.read_left = read_left
        try:
            data: dict[str, Any] | None = response.json()
        except ValueError:
            data = None
        return ApiResponse(response.status_code, data, parse_retry_after(dict(response.headers)))
