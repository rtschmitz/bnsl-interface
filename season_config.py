"""Season is selected by the data directory, never by the calendar date.

``season.json`` in the DB directory is written by ``season_rollover.py``. A data
directory without it is the original 2026 deployment, which still bootstraps
from the legacy CSV/OOTP input files.  Completed seasons are frozen under
``archives/<year>/`` and browsed read-only through ``season_history.py``.
"""
import json
from bnsl_paths import DB_DIR

FIRST_SEASON = 2026
MARKER = DB_DIR / 'season.json'
ARCHIVE_DIR = DB_DIR / 'archives'
SEASON_DATA = json.loads(MARKER.read_text()) if MARKER.exists() else {}
SEASON = int(SEASON_DATA.get('season', FIRST_SEASON))
COMPLETED_SEASON = SEASON - 1
# True once a rollover has produced this data directory. Legacy bootstraps
# (2025 roster CSV, OOTP FA text, draft CSVs, demo Rule V order) are disabled
# and the season's financial/contract values come from SEASON_DATA instead.
ROLLED_OVER = bool(SEASON_DATA)

_DEFAULT_MIN_SALARIES = {'R': 673_000, 'X': 750_000, 'FA': 750_000}
MIN_SALARIES = {**_DEFAULT_MIN_SALARIES, **{k: int(v) for k, v in SEASON_DATA.get('min_salaries', {}).items()}}


def archived_seasons() -> list[int]:
    """Completed seasons with a frozen archive, newest first."""
    if not ARCHIVE_DIR.is_dir():
        return []
    return sorted((int(p.name) for p in ARCHIVE_DIR.iterdir()
                   if p.is_dir() and p.name.isdigit() and (p / 'manifest.json').exists()), reverse=True)
