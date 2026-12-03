"""Pre-sweep: delete non-activity FIT files so they don't burn upload quota.

Heuristics: ``file_id.type`` containing "activity" is kept (unless the session
sport is "training" with no distance); everything else is deleted. Files that
fail to parse are kept (safer). ``delete_junk`` is the entry point: it prints
the pre-sweep report and returns the surviving FIT paths for the uploader.
"""
import logging
from pathlib import Path

from fitparse import FitFile, FitParseError
from tqdm import tqdm

logger = logging.getLogger(__name__)


def delete_junk(fit_folder: Path) -> list[Path]:
    """Delete every non-activity FIT file, print the report, and return the
    surviving FIT paths (sorted) so the uploader does not re-glob the folder."""
    fit_folder = Path(fit_folder)
    if not fit_folder.exists():
        logger.critical("FIT folder does not exist: %s", fit_folder)
        return []

    fits = sorted(fit_folder.glob("*.fit")) + sorted(fit_folder.glob("*.FIT"))
    logger.info(f"Pre-sweep starting: {len(fits)} files to inspect")

    inspected = errors = deleted = 0
    kept: list[Path] = []
    junk: list[Path] = []
    for fit_path in tqdm(fits, desc="Inspecting FIT files"):
        if not fit_path.exists():
            continue  # moved by system/antivirus mid-scan

        inspected += 1
        try:
            is_junk = _is_junk(fit_path)
        except FitParseError as e:
            logger.warning(f"Could not inspect {fit_path.name}: fitparse:{e}")
            errors += 1
            kept.append(fit_path)
            continue
        except Exception as e:
            logger.warning(f"Could not inspect {fit_path.name}: {e}")
            errors += 1
            kept.append(fit_path)
            continue

        if is_junk:
            junk.append(fit_path)
        else:
            logger.debug(f"Keeping activity: {fit_path.name}")
            kept.append(fit_path)

    for fit_path in junk:
        try:
            fit_path.unlink()
            deleted += 1
            logger.info(f"Deleted junk FIT: {fit_path.name}")
        except Exception as e:
            logger.warning(f"Could not delete junk FIT {fit_path.name}: {e}")
            errors += 1

    print("\n--- Pre-sweep Report ---")
    print(f"  Inspected: {inspected}")
    print(f"  Deleted junk files: {deleted}")
    if errors > 0:
        print(f"  Errors: {errors}")
    print("------------------------\n")
    logger.info(f"Pre-sweep complete: inspected={inspected}, deleted={deleted}, errors={errors}")
    return kept


def _is_junk(path: Path) -> bool:
    """True when this FIT file is not a real activity."""
    fit = FitFile(str(path))
    file_ids = list(fit.get_messages("file_id"))
    if not file_ids:
        return False

    ftype = file_ids[0].get_value("type")
    if ftype is None:
        return False
    if "activity" not in str(ftype).lower():
        return True

    sessions = list(fit.get_messages("session"))
    if sessions:
        sport = str(sessions[0].get_value("sport") or "").lower()
        distance = sessions[0].get_value("total_distance")
        if sport == "training" or (distance is None and "training" in sport):
            return True
    return False
