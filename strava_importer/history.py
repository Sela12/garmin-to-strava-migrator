"""Persistence of the after-action upload report (upload_history.json)."""
import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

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
