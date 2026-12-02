"""Pre-sweep: move non-activity FIT files to _junk so they don't burn upload quota.

Heuristics: ``file_id.type`` containing "activity" is kept (unless the
session sport is "training"), other types move to ``_junk``, and files that
fail to parse are kept (safer).
"""
import logging
from pathlib import Path

from fitparse import FitFile, FitParseError
from tqdm import tqdm

logger = logging.getLogger(__name__)


def _inspect_fit(path: Path) -> tuple[str, str]:
    """Return (action, reason): action is 'move', 'keep' or 'error'."""
    try:
        fit = FitFile(str(path))
        file_ids = list(fit.get_messages("file_id"))
        if not file_ids:
            return "keep", "no_file_id"

        try:
            ftype = file_ids[0].get_value("type")
        except Exception:
            ftype = None
        if ftype is None:
            return "keep", "no_type"
        ftype_str = str(ftype).lower()

        if "activity" not in ftype_str:
            return "move", ftype_str

        try:
            sessions = list(fit.get_messages("session"))
            if sessions:
                sport = sessions[0].get_value("sport")
                distance = sessions[0].get_value("total_distance")
                sport_str = str(sport).lower() if sport else ""
                if sport_str == "training" or (distance is None and "training" in sport_str):
                    return "move", f"training_activity:{sport_str}"
        except Exception:
            pass
        return "keep", ftype_str

    except FitParseError as e:
        return "error", f"fitparse:{e}"
    except Exception as e:
        return "error", str(e)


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

        action, reason = _inspect_fit(fit_path)
        inspected += 1

        if action == "move":
            try:
                fit_path.replace(junk_dir / fit_path.name)
                moved += 1
                logger.info(f"Moved to _junk: {fit_path.name} (type: {reason})")
            except FileNotFoundError:
                logger.debug(f"File disappeared during move: {fit_path.name}")
            except Exception as e:
                logger.warning(f"Could not move {fit_path.name} to _junk: {e}")
                errors += 1
        elif action == "error":
            logger.warning(f"Could not inspect {fit_path.name}: {reason}")
            errors += 1
        else:
            logger.debug(f"Keeping activity: {fit_path.name} (type: {reason})")

    logger.info(f"Pre-sweep complete: inspected={inspected}, moved_to_junk={moved}, errors={errors}")
    return {"inspected": inspected, "moved": moved, "errors": errors}
