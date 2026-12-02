"""Uploads FIT files in waves: POST a batch back-to-back, then poll the
batch until it drains. Throughput is bounded by Strava's quota (default
200 overall / 100 read requests per 15 min); waves overlap Strava's
server-side processing with the next uploads without async machinery.
"""
import logging
import time
from pathlib import Path
from typing import Any

import requests
from tqdm import tqdm

from .auth import StravaAuth
from .config import AppConfig
from .token_store import FileTokenStore
from .utils import parse_retry_after

logger = logging.getLogger(__name__)

UploadStats = dict[str, int]


class StravaUploader:
    """Uploads FIT files to Strava in waves of POST-then-poll."""

    UPLOAD_URL = "https://www.strava.com/api/v3/uploads"
    UPLOAD_STATUS_URL = "https://www.strava.com/api/v3/uploads/{upload_id}"
    REQUEST_TIMEOUT = 60
    POLL_INTERVAL = 2.0
    DEFAULT_429_WAIT = 60.0
    WAVE_SIZE = 25  # ~25 POSTs + ~75 status GETs fit one 15-min quota window
    MAX_POLL_ATTEMPTS = 40  # per upload (~10 min of polling) before giving up

    def __init__(self, config: AppConfig, auth: StravaAuth | None = None) -> None:
        self.config = config
        self.auth = auth or StravaAuth(
            config.client_id,
            config.client_secret,
            config.auth_code,
            token_store=FileTokenStore(config.token_file or Path.cwd() / ".strava_tokens.json"),
        )
        self.upload_stats: UploadStats = {"total": 0, "success": 0, "duplicate": 0, "failed": 0, "retries": 0}

    def run(self) -> None:
        """Upload every FIT file in the folder in waves, draining each wave before the next."""
        folder = self.config.fit_folder
        fits = sorted(folder.glob("*.fit")) + sorted(folder.glob("*.FIT"))
        if not fits:
            print("No new FIT files to upload.")
            logger.info("No FIT files found in main directory")
            return

        self.upload_stats["total"] = len(fits)
        print(f"Found {len(fits)} FIT files to upload.")
        logger.info(f"Starting upload session: {len(fits)} files queued")

        bar = tqdm(total=len(fits), desc="Uploading + resolving FIT files")
        try:
            for start in range(0, len(fits), self.WAVE_SIZE):
                pending: dict[int, Path] = {}
                for fit_path in fits[start:start + self.WAVE_SIZE]:
                    upload_id = self._upload_single(fit_path)
                    if upload_id is not None:
                        pending[upload_id] = fit_path
                self._resolve_wave(pending, bar)
        except KeyboardInterrupt:
            print("\nUpload cancelled by user.")
        finally:
            bar.close()

        self._print_summary()

    def _upload_single(self, fit_path: Path) -> int | None:
        """POST one file; wait and retry the same file whenever Strava answers 429.
        Returns the upload id when accepted, None when the outcome is already recorded."""
        while True:
            if not fit_path.exists():
                logger.info(f"File disappeared before upload: {fit_path.name}")
                return None

            try:
                token = self.auth.ensure_token()
                with fit_path.open("rb") as f:
                    content = f.read()
                response = requests.post(
                    self.UPLOAD_URL,
                    headers={"Authorization": f"Bearer {token}"},
                    data={"data_type": "fit"},
                    files={"file": (fit_path.name, content, "application/octet-stream")},
                    timeout=self.REQUEST_TIMEOUT,
                )
            except requests.RequestException as e:
                logger.error(f"✗ Network error uploading {fit_path.name}: {e}")
                self._record_failure(fit_path)
                return None

            logger.info(f"← Response for {fit_path.name}: HTTP {response.status_code}")

            if response.status_code in (200, 201):
                upload_id = response.json().get("id")
                if upload_id is None:
                    logger.error(f"Upload of {fit_path.name} accepted but returned no upload id")
                    self._record_failure(fit_path)
                return upload_id
            if response.status_code == 409:
                logger.info(f"⊗ Duplicate at upload: {fit_path.name}")
                self.upload_stats["duplicate"] += 1
                self._delete_file(fit_path, "duplicate", "duplicate ")
                return None
            if response.status_code != 429:
                logger.error(f"Upload failed with status {response.status_code} for {fit_path.name}")
                self._record_failure(fit_path)
                return None

            retry_after = parse_retry_after(dict(response.headers))
            logger.info(f"⚠ Rate limit 429 for {fit_path.name} | Retry-After: {retry_after if retry_after is not None else 'not specified'}")
            self.upload_stats["retries"] += 1
            time.sleep(retry_after if retry_after is not None else self.DEFAULT_429_WAIT)

    def _resolve_wave(self, pending: dict[int, Path], bar: tqdm) -> None:
        """Poll every upload in the wave once per pass until all have resolved."""
        attempts: dict[int, int] = {}
        while pending:
            for upload_id, fit_path in list(pending.items()):
                try:
                    response = requests.get(
                        self.UPLOAD_STATUS_URL.format(upload_id=upload_id),
                        headers={"Authorization": f"Bearer {self.auth.ensure_token()}"},
                        timeout=self.REQUEST_TIMEOUT,
                    )
                except requests.RequestException as e:
                    logger.warning(f"Poll for upload {upload_id} failed: {e}")
                    continue

                if response.status_code == 429:
                    retry_after = parse_retry_after(dict(response.headers))
                    wait = retry_after if retry_after is not None else self.DEFAULT_429_WAIT
                    logger.warning(f"Poll: 429, sleeping {wait} seconds before resuming the pass")
                    time.sleep(wait)
                    break  # quota-tight: restart this pass from the top
                if response.status_code >= 400:
                    logger.warning(f"Poll for upload {upload_id} got HTTP {response.status_code}")
                else:
                    data = response.json()
                    status_text = data.get("status", "")
                    if data.get("activity_id") or "error" in data or "duplicate" in status_text:
                        self._finish(fit_path, data)
                        del pending[upload_id]
                        bar.update(1)
                        continue
                    logger.debug(f"Still processing {fit_path.name}: status={status_text}")

                attempts[upload_id] = attempts.get(upload_id, 0) + 1
                if attempts[upload_id] >= self.MAX_POLL_ATTEMPTS:
                    logger.error(f"Gave up polling {fit_path.name} after {attempts[upload_id]} attempts")
                    del pending[upload_id]
                    self._record_failure(fit_path)
                    bar.update(1)
            if pending:
                time.sleep(self.POLL_INTERVAL)

    def _finish(self, fit_path: Path, final_status: dict[str, Any]) -> None:
        """Apply the final outcome of an upload to the local file."""
        status = final_status.get("status") or ""
        upload_id = final_status.get("id") or final_status.get("upload_id")
        activity_id = final_status.get("activity_id")

        if activity_id:
            self.upload_stats["success"] += 1
            logger.info(f"✓ Upload successful: {fit_path.name} → activity_id={activity_id}, upload_id={upload_id}")
            self._delete_file(fit_path, "uploaded")
        elif "duplicate" in str(status).lower():
            self.upload_stats["duplicate"] += 1
            logger.info(f"⊗ Duplicate detected: {fit_path.name} (upload_id={upload_id})")
            self._delete_file(fit_path, "duplicate", "duplicate ")
        else:
            logger.info(f"✗ Upload failed: {fit_path.name} | Status: {status} | upload_id={upload_id}")
            self._record_failure(fit_path)

    def _record_failure(self, fit_path: Path) -> None:
        """Count the file as failed and park it in _failed."""
        self.upload_stats["failed"] += 1
        self._move_to_failed(fit_path)

    def _move_to_failed(self, fit_path: Path) -> None:
        """Move a failed upload to the _failed folder."""
        if not fit_path.exists():
            return
        failed_dir = self.config.fit_folder / "_failed"
        failed_dir.mkdir(exist_ok=True)
        try:
            fit_path.replace(failed_dir / fit_path.name)
            logger.debug(f"Moved failed file to {failed_dir / fit_path.name}")
        except Exception:
            logger.debug(f"Could not move {fit_path} to _failed (likely already processed)")

    def _delete_file(self, fit_path: Path, ok_label: str, err_label: str = "") -> None:
        """Delete a processed file; it may already be gone."""
        try:
            if fit_path.exists():
                fit_path.unlink()
                logger.debug(f"Deleted {ok_label} file: {fit_path.name}")
        except Exception as e:
            logger.debug(f"Could not delete {err_label}{fit_path.name}: {e}")

    def _print_summary(self) -> None:
        """Print a summary of the upload session."""
        print("\n--- Upload Report ---")
        print(f"  Total files to process: {self.upload_stats['total']}")
        print(f"  Successfully uploaded: {self.upload_stats['success']}")
        print(f"  Duplicates (already on Strava): {self.upload_stats['duplicate']}")
        print(f"  Failed uploads: {self.upload_stats['failed']}")
        if self.upload_stats["retries"] > 0:
            print(f"  Files re-queued due to rate limits: {self.upload_stats['retries']}")
        print("---------------------\n")
