import logging

from strava_importer.async_core import AsyncStravaUploader
from strava_importer.cleaner import pre_sweep_move_junk
from strava_importer.config import AppConfig, ConfigError
from strava_importer.utils import configure_logging


def main() -> None:
    # configure logging (truncate previous log to keep tidy)
    configure_logging("strava_upload.log", truncate=True)

    # Load and validate configuration (single source: strava_importer.config)
    try:
        config = AppConfig.from_env()
    except ConfigError as e:
        logging.critical(str(e))
        return

    if not config.fit_folder.exists():
        logging.critical(f"FIT_FOLDER is missing or does not exist: {config.fit_folder}")
        return

    # Run a pre-sweep to move non-activity files to `_junk` to save API quota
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
        # Run async uploader with configured concurrency
        uploader = AsyncStravaUploader(config)
        uploader.run(max_concurrent=config.max_concurrent)
    except KeyboardInterrupt:
        print("\nStopped by user.")
    except Exception as e:
        logging.critical(f"Fatal Error: {e}")


if __name__ == "__main__":
    main()
