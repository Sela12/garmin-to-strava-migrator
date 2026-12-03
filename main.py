import logging
import sys

from strava_importer.cleaner import delete_junk
from strava_importer.config import AppConfig
from strava_importer.exceptions import ConfigError
from strava_importer.oauth_catcher import run_login
from strava_importer.uploader import StravaUploader
from strava_importer.utils import configure_logging


def main() -> None:
    configure_logging("strava_upload.log", truncate=True)

    if len(sys.argv) > 1 and sys.argv[1] == "login":
        sys.exit(run_login())

    try:
        config = AppConfig.from_env()
    except ConfigError as e:
        logging.critical(str(e))
        return

    if not config.fit_folder.exists():
        logging.critical(f"FIT_FOLDER is missing or does not exist: {config.fit_folder}")
        return

    try:
        pre_sweep_summary = delete_junk(config.fit_folder)
        print("\n--- Pre-sweep Report ---")
        print(f"  Inspected: {pre_sweep_summary['inspected']}")
        print(f"  Deleted junk files: {pre_sweep_summary['deleted']}")
        if pre_sweep_summary["errors"] > 0:
            print(f"  Errors: {pre_sweep_summary['errors']}")
        print("------------------------\n")
    except Exception:
        logging.exception("Pre-sweep failed; continuing to upload existing files")

    try:
        uploader = StravaUploader(config)
        uploader.run()
    except KeyboardInterrupt:
        print("\nStopped by user.")
    except Exception as e:
        logging.critical(f"Fatal Error: {e}")


if __name__ == "__main__":
    main()
