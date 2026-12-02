"""Pre-sweep: delete non-activity FIT files so they don't burn upload quota.

Heuristics: ``file_id.type`` containing "activity" is kept (unless the session
sport is "training" with no distance); everything else is deleted. Files that
fail to parse are kept (safer).
"""
import logging
from pathlib import Path

from fitparse import FitFile, FitParseError
from tqdm import tqdm

logger = logging.getLogger(__name__)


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


def delete_junk(fit_folder: Path) -> dict[str, int]:
    """Delete every non-activity FIT file in ``fit_folder``."""
    fit_folder = Path(fit_folder)
    if not fit_folder.exists():
        logger.critical("FIT folder does not exist: %s", fit_folder)
        return {"inspected": 0, "deleted": 0, "errors": 0}

    fits = sorted(fit_folder.glob("*.fit")) + sorted(fit_folder.glob("*.FIT"))
    logger.info(f"Pre-sweep starting: {len(fits)} files to inspect")

    inspected = deleted = errors = 0
    for fit_path in tqdm(fits, desc="Inspecting FIT files"):
        if not fit_path.exists():
            continue  # moved by system/antivirus mid-scan

        inspected += 1
        try:
            junk = _is_junk(fit_path)
        except FitParseError as e:
            logger.warning(f"Could not inspect {fit_path.name}: fitparse:{e}")
            errors += 1
            continue
        except Exception as e:
            logger.warning(f"Could not inspect {fit_path.name}: {e}")
            errors += 1
            continue

        if not junk:
            logger.debug(f"Keeping activity: {fit_path.name}")
            continue

        try:
            fit_path.unlink()
            deleted += 1
            logger.info(f"Deleted junk FIT: {fit_path.name}")
        except Exception as e:
            logger.warning(f"Could not delete junk FIT {fit_path.name}: {e}")
            errors += 1

    logger.info(f"Pre-sweep complete: inspected={inspected}, deleted={deleted}, errors={errors}")
    return {"inspected": inspected, "deleted": deleted, "errors": errors}
