"""Async upload engine: rate limiter, status poller, history and uploader."""
import asyncio
import json
import logging
import random
import time
from collections import deque
from collections.abc import Awaitable, Callable, Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import aiohttp
from tqdm.asyncio import tqdm

from .auth import FileTokenStore, StravaAuth
from .config import AppConfig

logger = logging.getLogger(__name__)


def parse_retry_after(headers: Mapping[str, object] | None) -> float | None:
    """Extract a `Retry-After` delay in seconds from response headers.

    Returns None when the header is absent or not a number. Handles both
    capitalizations because some layers pass plain dicts (case-sensitive).
    """
    if not headers:
        return None
    raw = headers.get("Retry-After") or headers.get("retry-after")
    if raw is None:
        return None
    try:
        return float(raw)
    except (TypeError, ValueError):
        return None


class AsyncRateLimiter:
    """
    An asyncio-compatible rate limiter that adjusts to Strava's API limits.
    This limiter avoids very long sleeps that block workers by performing
    short incremental waits and supports forced backoff with Retry-After.
    """

    def __init__(self, initial_daily_limit: int = 1000, initial_window_limit: int = 100):
        self.daily_limit = initial_daily_limit
        self.window_limit = initial_window_limit
        self.window_size = 15 * 60  # 15 minutes in seconds

        self.daily_count = 0
        self.daily_start_time = time.time()

        self.window_requests = deque()
        self._lock = asyncio.Lock()

    def _prune_window(self) -> None:
        """Remove requests from the window that are older than the window size."""
        now = time.time()
        while self.window_requests and self.window_requests[0] < now - self.window_size:
            self.window_requests.popleft()

    async def acquire(self) -> None:
        """Acquire a permit to make a request, waiting in short increments if needed."""
        # Use a loop with short sleeps so workers don't get blocked for very long
        while True:
            async with self._lock:
                now = time.time()

                # Reset daily count if a day has passed
                if now - self.daily_start_time > 24 * 3600:
                    self.daily_count = 0
                    self.daily_start_time = now

                if self.daily_count >= self.daily_limit:
                    logger.info("Daily limit of %d reached. Sleeping for 24 hours.", self.daily_limit)
                    # Keep a cooperative short-sleep loop even for daily limit to allow cancellation
                    # Sleep in 60-second increments up to 24 hours
                    remaining = 24 * 3600
                    while remaining > 0:
                        to_sleep = min(60, remaining)
                        await asyncio.sleep(to_sleep)
                        remaining -= to_sleep
                    self.daily_count = 0
                    self.daily_start_time = time.time()

                self._prune_window()

                if len(self.window_requests) < self.window_limit:
                    # permit one request
                    self.window_requests.append(time.time())
                    self.daily_count += 1
                    return

                # compute how long until the oldest request falls out of the window
                wait_time = self.window_requests[0] + self.window_size - now

            # Release lock and wait a short time before retrying to acquire
            # Sleep in small increments (max 5s) so backpressure is cooperative
            sleep_for = min(max(wait_time, 0.5), 5.0)
            logger.debug("RateLimiter waiting %.1fs before trying again", sleep_for)
            await asyncio.sleep(sleep_for)

    def update_limits(self, headers: Mapping[str, str] | None) -> None:
        """Update rate limits based on Strava API response headers."""
        if not headers:
            return

        try:
            short_term_usage, short_term_limit = map(int, headers.get("X-RateLimit-Usage", "0,0").split(','))
            long_term_usage, long_term_limit = map(int, headers.get("X-RateLimit-Limit", "0,0").split(','))

            # Only update if values look sane
            if short_term_limit > 0:
                self.window_limit = short_term_limit
            if long_term_limit > 0:
                self.daily_limit = long_term_limit

            # Adjust current counts based on headers
            now = time.time()
            self._prune_window()

            # Update window count to match the server's view
            while len(self.window_requests) < short_term_usage:
                self.window_requests.append(now)

            self.daily_count = long_term_usage

        except (ValueError, IndexError):
            logger.info("Could not parse Strava rate limit headers.")

    async def force_backoff(self, retry_after: float | None = None) -> None:
        """Force a backoff when a 429 is received.

        If `retry_after` is provided (seconds), respect it up to a cap. Otherwise use
        a sensible default based on window size and current limit, clamped to a range.
        Backoff uses small increments and jitter to stay cooperative.
        """
        if retry_after is None:
            # base wait proportional to the per-request spacing, but clamp
            base = (self.window_size / max(self.window_limit, 1))
            wait_time = max(1.0, min(base, 60.0))
        else:
            wait_time = float(retry_after)

        # clamp and add a bit of jitter
        wait_time = min(max(wait_time, 1.0), 300.0)
        jitter = random.uniform(0, min(5.0, wait_time * 0.1))
        total = wait_time + jitter
        logger.info("Forced backoff due to 429. Sleeping for %.1f seconds (retry_after=%s).", total, retry_after)

        remaining = total
        # Sleep in short increments so tasks can be cancelled cooperatively
        while remaining > 0:
            to_sleep = min(5.0, remaining)
            await asyncio.sleep(to_sleep)
            remaining -= to_sleep


StatusCallback = Callable[[Path, dict[str, Any]], Awaitable[None]]


class UploadPoller:
    """Central poller for upload status checks."""

    def __init__(
        self,
        auth: StravaAuth,
        limiter: AsyncRateLimiter,
        session: aiohttp.ClientSession,
        status_url_template: str,
        poll_interval: float = 2.0,
    ) -> None:
        self.auth = auth
        self.limiter = limiter
        self.session = session
        self.status_url_template = status_url_template
        self.poll_interval = poll_interval

        self._queue: asyncio.Queue[tuple[int, Path, StatusCallback]] = asyncio.Queue()
        self._task: asyncio.Task | None = None
        self._stopping = False

    def start(self) -> None:
        if self._task is None:
            self._task = asyncio.create_task(self._run())

    async def stop(self) -> None:
        self._stopping = True
        # Wait until queue is drained
        await self._queue.join()
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def enqueue(self, upload_id: int, fit_path: Path, callback: StatusCallback) -> None:
        await self._queue.put((upload_id, fit_path, callback))

    async def _run(self) -> None:
        try:
            while True:
                upload_id, fit_path, callback = await self._queue.get()
                try:
                    await self._poll_and_handle(upload_id, fit_path, callback)
                except Exception:
                    logger.exception("Error while polling upload %s", upload_id)
                    # If polling fails hard, call callback with a timed_out status
                    try:
                        await callback(fit_path, {"id": upload_id, "status": "timed_out"})
                    except Exception:
                        logger.exception("Callback failed for %s after polling error", fit_path)
                finally:
                    self._queue.task_done()

                if self._stopping and self._queue.empty():
                    break
        except asyncio.CancelledError:
            logger.debug("UploadPoller task cancelled")

    async def _poll_and_handle(self, upload_id: int, fit_path: Path, callback: StatusCallback) -> None:
        token = self.auth.ensure_token()
        headers = {"Authorization": f"Bearer {token}"}

        attempt = 0
        backoff = self.poll_interval
        while True:
            attempt += 1
            try:
                await self.limiter.acquire()
                url = self.status_url_template.format(upload_id=upload_id)
                async with self.session.get(url, headers=headers) as resp:
                    self.limiter.update_limits(dict(resp.headers))
                    if resp.status == 429:
                        ra_val = parse_retry_after(resp.headers)
                        logger.warning("Poller: 429 for upload %s, Retry-After=%s", upload_id, resp.headers.get("Retry-After"))
                        await self.limiter.force_backoff(ra_val)
                        continue

                    resp.raise_for_status()
                    data = await resp.json()
                    # Done when the activity is created or an error/duplicate occurred
                    status_text = data.get("status", "")
                    if data.get("activity_id") or "error" in data or "duplicate" in status_text:
                        await callback(fit_path, data)
                        return

            except aiohttp.ClientError as e:
                logger.warning("Poll attempt %d for %s failed: %s", attempt, upload_id, e)

            # Not final: wait and try again with incremental backoff (capped)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 1.5, 10.0)


HISTORY_FILE = "upload_history.json"


class UploadHistory:
    """Owns the upload_history.json after-action report file."""

    def __init__(self, path: str | Path = HISTORY_FILE) -> None:
        self.path = Path(path)

    def append_report(self, summary: dict[str, int], processed: list[dict[str, Any]]) -> None:
        """Append one session report, creating the file on first use."""
        try:
            report_entry = {
                "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
                "summary": summary,
                "processed": processed,
            }

            try:
                with open(self.path, "r", encoding="utf-8") as jf:
                    history = json.load(jf)
                    if not isinstance(history, list):
                        history = []
            except (FileNotFoundError, json.JSONDecodeError):
                history = []

            history.append(report_entry)

            with open(self.path, "w", encoding="utf-8") as jf:
                json.dump(history, jf, ensure_ascii=False, indent=2)

            print(f"After-action report appended to: {self.path}")
        except Exception:
            logger.exception("Failed to write after-action report")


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
            return

        failed_dir = self.config.fit_folder / "_failed"
        failed_dir.mkdir(exist_ok=True)
        try:
            dest = failed_dir / fit_path.name
            fit_path.replace(dest)
            logger.debug(f"Moved failed file to {dest}")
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

    def _delete_file(self, fit_path: Path, ok_label: str, err_label: str = "") -> None:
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
            self._delete_file(fit_path, "uploaded")
        elif "duplicate" in str(status).lower():
            self.upload_stats["duplicate"] += 1
            logger.info(f"⊗ Duplicate detected: {fit_path.name} (upload_id={upload_id})")
            self._record_result(fit_path, "duplicate", upload_id, activity_id)
            self._delete_file(fit_path, "duplicate", "duplicate ")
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
