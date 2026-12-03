"""Single place for all Strava API calls: URLs, auth header, timeout, JSON
parsing, and the quota bookkeeping from X-RateLimit-* response headers.
Callers decide policy (retry, backoff); this module only does the calls."""
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import requests

from .auth import StravaAuth
from .utils import parse_quota, parse_retry_after


@dataclass
class ApiResponse:
    """Strava's answer to one API call."""
    status: int
    data: dict[str, Any] | None  # parsed JSON body, None when not JSON
    retry_after: float | None  # wait hint from headers, only when sent


class StravaClient:
    API_URL = "https://www.strava.com/api/v3"

    def __init__(self, auth: StravaAuth, timeout: float) -> None:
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

    def _headers(self) -> dict[str, str]:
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
