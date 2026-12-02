"""Pre-sweep: move non-activity FIT files to _junk so they don't burn upload quota.

Heuristics: ``file_id.type`` containing "activity" is kept (unless the session
sport is "training" with no distance), other types move to ``_junk``, and
files that fail to parse are kept (safer).
"""
import logging
from pathlib import Path

from fitparse import FitFile, FitParseError
from tqdm import tqdm

logger = logging.getLogger(__name__)


def _junk_reason(path: Path) -> str | None:
    """Return why this file is junk (and should be moved), or None to keep it."""
    fit = FitFile(str(path))
    file_ids = list(fit.get_messages("file_id"))
    if not file_ids:
        return None

    ftype = file_ids[0].get_value("type")
    if ftype is None:
        return None
    ftype_str = str(ftype).lower()
    if "activity" not in ftype_str:
        return ftype_str

    sessions = list(fit.get_messages("session"))
    if sessions:
        sport = str(sessions[0].get_value("sport") or "").lower()
        distance = sessions[0].get_value("total_distance")
        if sport == "training" or (distance is None and "training" in sport):
            return f"training_activity:{sport}"
    return None


def pre_sweep_move_junk(fit_folder: Path) -> dict[str, int]:
    """Scan ``fit_folder`` and move non-activity files to a ``_junk`` subfolder."""
    fit_folder = Path(fit_folder)
    if not fit_folder.exists():
        logger.critical("FIT folder does not exist: %s", fit_folder)
        return {"inspected": 0, "moved": 0, "errors": 0}

    junk_dir = fit_folder / "_junk"
    junk_dir.mkdir(parents=True, exist_ok=True)
    fits = sorted(fit_folder.glob("*.fit")) + sorted(fit_folder.glob("*.FIT"))

    logger.info(f"Pre-sweep starting: {len(fits)} files to inspect")
    if not fits:
        logger.info("No FIT files found to inspect")
        return {"inspected": 0, "moved": 0, "errors": 0}

    inspected = moved = errors = 0
    for fit_path in tqdm(fits, desc="Inspecting FIT files"):
        if not fit_path.exists():
            continue  # moved by system/antivirus mid-scan

        inspected += 1
        try:
            reason = _junk_reason(fit_path)
        except FitParseError as e:
            logger.warning(f"Could not inspect {fit_path.name}: fitparse:{e}")
            errors += 1
            continue
        except Exception as e:
            logger.warning(f"Could not inspect {fit_path.name}: {e}")
            errors += 1
            continue

        if reason is None:
            logger.debug(f"Keeping activity: {fit_path.name}")
            continue

        try:
            fit_path.replace(junk_dir / fit_path.name)
            moved += 1
            logger.info(f"Moved to _junk: {fit_path.name} (type: {reason})")
        except FileNotFoundError:
            logger.debug(f"File disappeared during move: {fit_path.name}")
        except Exception as e:
            logger.warning(f"Could not move {fit_path.name} to _junk: {e}")
            errors += 1

    logger.info(f"Pre-sweep complete: inspected={inspected}, moved_to_junk={moved}, errors={errors}")
    return {"inspected": inspected, "moved": moved, "errors": errors}
