import logging
from pathlib import Path

from strava_importer.async_core import AsyncStravaUploader
from strava_importer.cleaner import pre_sweep_move_junk
from strava_importer.config import AppConfig, ConfigError


def configure_logging(log_file: str = "strava_upload.log", level: int = logging.INFO, truncate: bool = True) -> None:
    """Configure root logger to write to both console and file."""
    log_path = Path(log_file)
    log_path.parent.mkdir(parents=True, exist_ok=True)

    if truncate and log_path.exists():
        log_path.write_text("", encoding="utf-8")

    root = logging.getLogger()
    root.setLevel(level)
    for h in list(root.handlers):
        root.removeHandler(h)

    fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")

    fh = logging.FileHandler(log_file, encoding="utf-8")
    fh.setFormatter(fmt)
    fh.setLevel(level)

    ch = logging.StreamHandler()
    ch.setFormatter(fmt)
    ch.setLevel(logging.WARNING)
    root.addHandler(ch)
    root.addHandler(fh)


def main() -> None:
    configure_logging("strava_upload.log", truncate=True)

    try:
        config = AppConfig.from_env()
    except ConfigError as e:
        logging.critical(str(e))
        return

    if not config.fit_folder.exists():
        logging.critical(f"FIT_FOLDER is missing or does not exist: {config.fit_folder}")
        return

    try:
        pre_sweep_summary = pre_sweep_move_junk(config.fit_folder)
        print("\n--- Pre-sweep Report ---")
        print(f"  Inspected: {pre_sweep_summary['inspected']}")
        print(f"  Moved to _junk: {pre_sweep_summary['moved']}")
        if pre_sweep_summary["errors"] > 0:
            print(f"  Errors: {pre_sweep_summary['errors']}")
        print("------------------------\n")
    except Exception:
        logging.exception("Pre-sweep failed; continuing to upload existing files")

    try:
        uploader = AsyncStravaUploader(config)
        uploader.run(max_concurrent=config.max_concurrent)
    except KeyboardInterrupt:
        print("\nStopped by user.")
    except Exception as e:
        logging.critical(f"Fatal Error: {e}")


if __name__ == "__main__":
    main()
