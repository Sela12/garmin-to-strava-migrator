"""Async uploader for FIT files to Strava using aiohttp."""
import asyncio
import logging
from pathlib import Path
from typing import Any

import aiohttp
from tqdm.asyncio import tqdm

from .auth import StravaAuth
from .config import AppConfig
from .history import UploadHistory
from .limiter import AsyncRateLimiter
from .poller import UploadPoller
from .token_store import FileTokenStore
from .utils import parse_retry_after

logger = logging.getLogger(__name__)

UploadStats = dict[str, int]
ProcessedEntry = dict[str, Any]


class AsyncStravaUploader:
    """Async uploader for FIT files to Strava using OAuth tokens."""

    UPLOAD_URL = "https://www.strava.com/api/v3/uploads"
    UPLOAD_STATUS_URL = "https://www.strava.com/api/v3/uploads/{upload_id}"

    def __init__(
        self,
        config: AppConfig,
        auth: StravaAuth | None = None,
        limiter: AsyncRateLimiter | None = None,
        history: UploadHistory | None = None,
    ) -> None:
        self.config = config
        self.auth = auth or StravaAuth(
            config.client_id,
            config.client_secret,
            config.auth_code,
            token_store=FileTokenStore(config.token_file or Path.cwd() / ".strava_tokens.json"),
        )
        self.limiter = limiter or AsyncRateLimiter()
        self.history = history or UploadHistory()
        self.upload_stats: UploadStats = {"total": 0, "success": 0, "duplicate": 0, "failed": 0, "retries": 0}
        # list of processed files for after-action report
        self.processed: list[ProcessedEntry] = []
        self._pbar: tqdm | None = None
        self._poller: UploadPoller | None = None

    def _tick(self) -> None:
        if self._pbar:
            self._pbar.update(1)

    async def _move_to_failed(self, fit_path: Path) -> None:
        """Move a failed upload to the _failed folder."""
        if not fit_path.exists():
            # File already gone (system/antivirus moved it)
            return

        failed_dir = self.config.fit_folder / "_failed"
        failed_dir.mkdir(exist_ok=True)
        try:
            dest = failed_dir / fit_path.name
            fit_path.replace(dest)
            logger.debug(f"Moved failed file to {dest}")
        except FileNotFoundError:
            # File disappeared between check and move
            pass
        except Exception:
            logger.debug(f"Could not move {fit_path} to _failed (likely already processed)")

    def _record_result(
        self,
        fit_path: Path,
        outcome: str,
        upload_id: Any,
        activity_id: Any,
        reason: str | None = None,
    ) -> None:
        """Append one processed-file entry for the after-action report."""
        entry: ProcessedEntry = {"file": str(fit_path), "status": outcome, "upload_id": upload_id, "activity_id": activity_id}
        if reason is not None:
            entry["reason"] = reason
        self.processed.append(entry)

    def _delete_quietly(self, fit_path: Path, ok_label: str, err_label: str = "") -> None:
        """Delete a processed file; it may already be gone.

        Debug log wording is kept byte-identical to the previous inline
        blocks so existing log output does not drift.
        """
        try:
            if fit_path.exists():
                fit_path.unlink()
                logger.debug(f"Deleted {ok_label} file: {fit_path.name}")
        except Exception as e:
            logger.debug(f"Could not delete {err_label}{fit_path.name}: {e}")

    async def _process_upload_status(self, fit_path: Path, final_status: dict[str, Any]) -> None:
        """Process the final status of an upload and move the file accordingly."""
        status = final_status.get("status") or ""
        upload_id = final_status.get("id") or final_status.get("upload_id")
        activity_id = final_status.get("activity_id")

        if activity_id:
            self.upload_stats["success"] += 1
            logger.info(f"✓ Upload successful: {fit_path.name} → activity_id={activity_id}, upload_id={upload_id}")
            self._record_result(fit_path, "created", upload_id, activity_id)
            self._delete_quietly(fit_path, "uploaded")
        elif "duplicate" in str(status).lower():
            self.upload_stats["duplicate"] += 1
            logger.info(f"⊗ Duplicate detected: {fit_path.name} (upload_id={upload_id})")
            self._record_result(fit_path, "duplicate", upload_id, activity_id)
            self._delete_quietly(fit_path, "duplicate", "duplicate ")
        else:
            # Log all failure statuses to file only (not terminal)
            logger.info(f"✗ Upload failed: {fit_path.name} | Status: {status} | upload_id={upload_id}")
            self.upload_stats["failed"] += 1
            self._record_result(fit_path, "failed", upload_id, activity_id, reason=str(status))
            await self._move_to_failed(fit_path)

    async def _handle_upload_response(self, response: dict[str, Any], fit_path: Path) -> bool:
        """Handle the response from the initial upload POST. Returns True if retry is needed."""
        status_code = response.get("status_code")
        headers = response.get("headers", {})
        body = response.get("body", {})

        if status_code == 201:
            upload_id = body.get("id")
            if self._poller is not None:
                await self._poller.enqueue(upload_id, fit_path, self._process_upload_status)
            else:
                # Poller is always started by run_async; log if a caller skips it
                logger.info("Poller not available for upload_id %s", upload_id)
        elif status_code == 409:  # Duplicate
            self.upload_stats["duplicate"] += 1
            logger.info(f"⊗ Duplicate at upload: {fit_path.name}")
            if fit_path.exists():
                fit_path.unlink()
                logger.debug(f"Deleted duplicate: {fit_path.name}")
        elif status_code == 429:  # Rate limited
            ra_val = parse_retry_after(headers)
            if self._pbar:
                self._pbar.set_description("Rate limited. Re-queueing...")
            logger.info(f"⚠ Rate limit 429 for {fit_path.name} | Retry-After: {ra_val or 'not specified'}")
            await self.limiter.force_backoff(ra_val)
            return True  # Retry
        elif status_code and status_code >= 400:
            logger.error(f"Upload failed with status {status_code} for {fit_path.name}")
        return False

    async def _upload_single(self, fit_path: Path, queue: asyncio.Queue[Path], session: aiohttp.ClientSession) -> None:
        """Upload a single file and re-queue on rate limit."""
        if not fit_path.exists():
            logger.info(f"File disappeared before upload: {fit_path.name}")
            self._tick()
            return

        try:
            await self.limiter.acquire()
            token = self.auth.ensure_token()
            headers = {"Authorization": f"Bearer {token}"}

            logger.info(f"→ Uploading: {fit_path.name}")

            try:
                with fit_path.open("rb") as f:
                    fit_content = f.read()
                logger.debug(f"Read {len(fit_content)} bytes from {fit_path.name}")
            except FileNotFoundError:
                logger.info(f"File disappeared before upload: {fit_path.name}")
                self._tick()
                return

            data = aiohttp.FormData()
            data.add_field("data_type", "fit")
            data.add_field("file", fit_content, filename=fit_path.name, content_type="application/octet-stream")

            timeout = aiohttp.ClientTimeout(total=60)
            resp = await session.post(self.UPLOAD_URL, headers=headers, data=data, timeout=timeout)

            logger.info(f"← Response for {fit_path.name}: HTTP {resp.status}")

            response: dict[str, Any] = {
                "status_code": resp.status,
                "headers": resp.headers,
                "body": await resp.json() if resp.status == 201 else {},
            }

            if resp.status == 201 and response["body"]:
                logger.debug(f"Upload response body for {fit_path.name}: {response['body']}")

            self.limiter.update_limits(dict(resp.headers))

            retry_needed = await self._handle_upload_response(response, fit_path)
            if retry_needed:
                self.upload_stats["retries"] += 1
                logger.info(f"↻ Re-queuing {fit_path.name} for retry (rate limited)")
                await queue.put(fit_path)  # Re-add to the queue for retry
            else:
                self._tick()

        except Exception as e:
            if isinstance(e, asyncio.TimeoutError):
                logger.error(f"✗ Upload timeout (60s) for {fit_path.name}")
            elif isinstance(e, aiohttp.ClientError):
                logger.error(f"✗ Network error uploading {fit_path.name}: {e}")
            else:
                logger.error(f"✗ Unexpected error uploading {fit_path.name}: {e}")
            self.upload_stats["failed"] += 1
            await self._move_to_failed(fit_path)
            self._tick()

    async def _worker(self, queue: asyncio.Queue[Path], session: aiohttp.ClientSession) -> None:
        """Worker task that consumes from the queue."""
        while True:
            fit_path = await queue.get()
            try:
                await self._upload_single(fit_path, queue, session)
            finally:
                queue.task_done()

    async def run_async(self, max_concurrent: int = 5) -> None:
        """Run the async uploader with a queue and worker pattern."""
        folder = self.config.fit_folder

        # Only files in the main directory (glob is non-recursive, so
        # _junk/_failed/_processing subdirs are never included)
        all_fits = sorted(list(folder.glob("*.fit")) + list(folder.glob("*.FIT")))
        fits_to_upload = [f for f in all_fits if f.exists()]

        if not fits_to_upload:
            print("No new FIT files to upload.")
            logger.info("No FIT files found in main directory")
            return

        self.upload_stats["total"] = len(fits_to_upload)
        print(f"Found {len(fits_to_upload)} FIT files to upload.")
        logger.info(f"Starting upload session: {len(fits_to_upload)} files queued")

        queue: asyncio.Queue[Path] = asyncio.Queue()
        for fit in fits_to_upload:
            await queue.put(fit)

        async with aiohttp.ClientSession() as session:
            poller = UploadPoller(self.auth, self.limiter, session, self.UPLOAD_STATUS_URL)
            self._poller = poller
            poller.start()

            with tqdm(total=len(fits_to_upload), desc="Uploading FIT files") as pbar:
                self._pbar = pbar
                tasks = [
                    asyncio.create_task(self._worker(queue, session))
                    for _ in range(min(max_concurrent, len(fits_to_upload)))
                ]

                await queue.join()  # Wait for all files to be processed

                # Wait for poller to finish processing any pending status checks
                await poller.stop()

                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

        self._print_summary()

    def _print_summary(self) -> None:
        """Print a summary of the upload session and append it to the history file."""
        print("\n--- Upload Report ---")
        print(f"  Total files to process: {self.upload_stats['total']}")
        print(f"  Successfully uploaded: {self.upload_stats['success']}")
        print(f"  Duplicates (already on Strava): {self.upload_stats['duplicate']}")
        print(f"  Failed uploads: {self.upload_stats['failed']}")
        if self.upload_stats["retries"] > 0:
            print(f"  Files re-queued due to rate limits: {self.upload_stats['retries']}")
        print("---------------------\n")

        self.history.append_report(self.upload_stats, self.processed)

    def run(self, max_concurrent: int = 5) -> None:
        """Run the uploader synchronously with configurable concurrency."""
        try:
            asyncio.run(self.run_async(max_concurrent=max_concurrent))
        except KeyboardInterrupt:
            print("\nUpload cancelled by user.")
            # Print summary even when interrupted
            self._print_summary()
