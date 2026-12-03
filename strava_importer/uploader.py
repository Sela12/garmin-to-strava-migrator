"""Uploads FIT files in waves: POST a batch back-to-back, then poll the
batch until it drains. Throughput is bounded by Strava's quota, and the
scarce part of it is status GETs (default 100 per 15 min / 1,000 per day;
POSTs only count toward the 200/2,000 overall budget). The real budgets are
tracked by the client from Strava's X-RateLimit-* headers; when a window is
spent the uploader sleeps to the next :00/:15/:30/:45 reset instead of
burning 429s, and each upload is polled sparingly with growing backoff.
Tuning lives in ``AppConfig``; the HTTP calls themselves live in ``client``.
"""
import logging
import time
from pathlib import Path
from typing import Any

import requests
from tqdm import tqdm

from .auth import StravaAuth
from .client import StravaClient
from .config import AppConfig
from .token_store import FileTokenStore
from .utils import seconds_to_rate_limit_reset

logger = logging.getLogger(__name__)

UploadStats = dict[str, int]


class StravaUploader:
    """Uploads FIT files to Strava in waves of POST-then-poll."""

    def __init__(self, config: AppConfig, auth: StravaAuth | None = None) -> None:
        self.config = config
        self.auth = auth or StravaAuth(
            config.client_id,
            config.client_secret,
            config.auth_code,
            token_store=FileTokenStore(config.token_file or Path.cwd() / ".strava_tokens.json"),
        )
        self.client = StravaClient(self.auth, timeout=config.request_timeout)
        self.wave_size = config.wave_size
        self.poll_first_wait = config.poll_first_wait
        self.poll_backoff_factor = config.poll_backoff_factor
        self.poll_interval_cap = config.poll_interval_cap
        self.max_poll_attempts = config.max_poll_attempts
        self.upload_stats: UploadStats = {"total": 0, "success": 0, "duplicate": 0, "failed": 0, "retries": 0}

    def run(self, files: list[Path] | None = None) -> None:
        """Upload the given FIT files in waves, draining each wave before the
        next. ``files`` normally comes from the pre-sweep; when omitted the
        folder is globbed here instead."""
        if files is None:
            folder = self.config.fit_folder
            files = sorted(folder.glob("*.fit")) + sorted(folder.glob("*.FIT"))
        if not files:
            logger.info("No FIT files to upload")
            return

        self.upload_stats["total"] = len(files)
        print(f"Found {len(files)} FIT files to upload.")
        logger.info(f"Starting upload session: {len(files)} files queued")

        bar = tqdm(total=len(files), desc="Uploading + resolving FIT files")
        try:
            for start in range(0, len(files), self.wave_size):
                pending: dict[int, Path] = {}
                for fit_path in files[start:start + self.wave_size]:
                    upload_id = self._upload_single(fit_path)
                    if upload_id is not None:
                        pending[upload_id] = fit_path
                self._resolve_wave(pending, bar)
        except KeyboardInterrupt:
            print("\nUpload cancelled by user.")
        finally:
            bar.close()

        self._print_summary()

    def _wait_for_quota(self, need_read: bool) -> None:
        """If the current 15-min window is spent, sleep to the next boundary.

        Requests fired into a spent window only produce 429s that still count
        toward the daily limit, so the only useful wait is to the clock reset
        at :00/:15/:30/:45. After waking, budgets are unknown until the next
        response's headers refresh them.
        """
        spent = (self.client.overall_left is not None and self.client.overall_left <= 0) or (
            need_read and self.client.read_left is not None and self.client.read_left <= 0
        )
        if spent:
            wait = seconds_to_rate_limit_reset()
            logger.warning(f"15-minute quota spent; sleeping {wait:.0f}s to the next reset")
            time.sleep(wait)
            self.client.overall_left = None
            self.client.read_left = None

    def _upload_single(self, fit_path: Path) -> int | None:
        """POST one file; wait and retry the same file whenever Strava answers 429.
        Returns the upload id when accepted, None when the outcome is already recorded."""
        while True:
            if not fit_path.exists():
                logger.info(f"File disappeared before upload: {fit_path.name}")
                return None
            self._wait_for_quota(need_read=False)

            try:
                with fit_path.open("rb") as f:
                    content = f.read()
                result = self.client.create_upload(fit_path, content)
            except requests.RequestException as e:
                logger.error(f"✗ Network error uploading {fit_path.name}: {e}")
                self._record_failure(fit_path)
                return None

            logger.info(f"← Response for {fit_path.name}: HTTP {result.status}")

            if result.status in (200, 201):
                upload_id = (result.data or {}).get("id")
                if upload_id is None:
                    logger.error(f"Upload of {fit_path.name} accepted but returned no upload id")
                    self._record_failure(fit_path)
                return upload_id
            if result.status == 409:
                logger.info(f"⊗ Duplicate at upload: {fit_path.name}")
                self.upload_stats["duplicate"] += 1
                self._delete_file(fit_path, "duplicate", "duplicate ")
                return None
            if result.status != 429:
                logger.error(f"Upload failed with status {result.status} for {fit_path.name}")
                self._record_failure(fit_path)
                return None

            # Strava does not document Retry-After; windows reset on the clock,
            # so without it the right wait is to the next :00/:15/:30/:45.
            wait = result.retry_after if result.retry_after is not None else seconds_to_rate_limit_reset()
            logger.info(f"⚠ Rate limit 429 for {fit_path.name}; waiting {wait:.0f}s for quota")
            self.upload_stats["retries"] += 1
            time.sleep(wait)

    def _resolve_wave(self, pending: dict[int, Path], bar: tqdm) -> None:
        """Poll each upload only when its backing-off due time arrives.

        Status GETs are the scarce quota (default 100 per 15 min, 1,000 per
        day, vs 200/2,000 overall), so an upload is first checked ~20s after
        POST — by then most are already processed — and then at growing
        intervals instead of every couple of seconds.
        """
        attempts: dict[int, int] = {}
        backoff = {uid: self.poll_first_wait for uid in pending}
        next_due = {uid: time.monotonic() + wait for uid, wait in backoff.items()}
        while pending:
            self._wait_for_quota(need_read=True)
            now = time.monotonic()
            due = [uid for uid, when in next_due.items() if when <= now]
            if not due:
                time.sleep(max(min(next_due.values()) - now, 0))
                continue

            for upload_id in due:
                fit_path = pending[upload_id]
                try:
                    result = self.client.get_upload(upload_id)
                except requests.RequestException as e:
                    logger.warning(f"Poll for upload {upload_id} failed: {e}")
                    next_due[upload_id] = time.monotonic() + backoff[upload_id]
                    continue

                if result.status == 429:
                    wait = result.retry_after if result.retry_after is not None else seconds_to_rate_limit_reset()
                    logger.warning(f"Poll: 429, sleeping {wait:.0f}s for quota")
                    time.sleep(wait)
                    self.client.overall_left = None
                    self.client.read_left = None
                    restart = time.monotonic() + self.poll_first_wait
                    for uid in next_due:
                        next_due[uid] = restart
                    break
                if result.status >= 400:
                    logger.warning(f"Poll for upload {upload_id} got HTTP {result.status}")
                else:
                    data: dict[str, Any] = result.data or {}
                    status_text = data.get("status", "")
                    if data.get("activity_id") or "error" in data or "duplicate" in status_text:
                        self._finish(fit_path, data)
                        del pending[upload_id]
                        next_due.pop(upload_id, None)
                        bar.update(1)
                        continue
                    logger.debug(f"Still processing {fit_path.name}: status={status_text}")

                attempts[upload_id] = attempts.get(upload_id, 0) + 1
                if attempts[upload_id] >= self.max_poll_attempts:
                    logger.error(f"Gave up polling {fit_path.name} after {attempts[upload_id]} attempts")
                    del pending[upload_id]
                    next_due.pop(upload_id, None)
                    self._record_failure(fit_path)
                    bar.update(1)
                    continue
                backoff[upload_id] = min(backoff[upload_id] * self.poll_backoff_factor, self.poll_interval_cap)
                next_due[upload_id] = time.monotonic() + backoff[upload_id]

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
