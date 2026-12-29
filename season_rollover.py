#!/usr/bin/env python3
"""Roll a BNSL data directory over to the next season, in place.

Stop the web app and any scheduled jobs first, then run from the repository:

    venv/bin/python season_rollover.py --data-dir ~/bnsldata \\
        --workbook BNSL_2026-27_Migration_v1_4.xlsx \\
        --arbitration BNSL_2027_Arb_v4.xlsx

Steps (the live databases are not touched until step 5):
  1. Snapshot every database (and season.json, inputs/trades.txt, the
     hometown-discount DB) to backups/pre_rollover_<old>_to_<new>_<stamp>/.
  2. Build the next season from that snapshot in a staging directory
     (season_build.py) and validate it against the workbook.
  3. Compute the completed season's final financials.
  4. Check the live databases did not change while building.
  5. Freeze the completed season under archives/<old>/ (read-only; browsed at
     /history/<old>/), install the new databases, start an empty trades.txt and
     write season.json last.

Use --dry-run to stop after step 4 and inspect the staging directory.
Rollback: stop the app, copy the backup's *.db (and trades.txt into inputs/, bns_ootp_id_map.csv into ootp27/,
hometown_discounts.db into generated/) back, restore or delete season.json as
in the backup, and remove archives/<old>/.
"""
from __future__ import annotations

import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys

from season_build import DBS, source_season, sqlite_copy

ROOT = Path(__file__).resolve().parent


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def table_counts(path: Path) -> dict[str, int]:
    with sqlite3.connect(path.as_uri() + '?mode=ro', uri=True) as conn:
        names = [r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")]
        return {n: conn.execute(f'SELECT COUNT(*) FROM "{n}"').fetchone()[0] for n in names}


def final_financials(snapshot: Path, scratch: Path) -> dict:
    """Run in a child process: financials_app reads the season at import time."""
    scratch.mkdir(parents=True, exist_ok=True)
    for name in ('roster.db', 'draft_stock.db'):
        sqlite_copy(snapshot / name, scratch / name)
    if (snapshot / 'season.json').exists():
        shutil.copy2(snapshot / 'season.json', scratch / 'season.json')
    code = (
        'import json, sys\n'
        'from flask import Flask\n'
        'import financials_app as f\n'
        'app = Flask(__name__)\n'
        'app.config.update(ROSTER_DB_PATH=sys.argv[1] + "/roster.db", DRAFT_STOCK_DB_PATH=sys.argv[1] + "/draft_stock.db")\n'
        'with app.app_context():\n'
        '    print(json.dumps({"teams": f.compute_financial_rows(), "payments": f.list_payments()}))\n'
    )
    env = {k: v for k, v in os.environ.items() if not k.startswith(('BNSL_', 'FA_DB', 'DRAFT_DB', 'DB_PATH'))}
    env['BNSL_DATA_DIR'] = str(scratch)
    out = subprocess.run([sys.executable, '-c', code, str(scratch)], cwd=ROOT, env=env,
                         capture_output=True, text=True, check=True)
    return json.loads(out.stdout.strip().splitlines()[-1])


def rollover(data_dir: Path, workbook: Path, arbitration: Path | None, dry_run: bool) -> None:
    data_dir = data_dir.expanduser().resolve()
    old = source_season(data_dir)
    new = old + 1
    marker = data_dir / 'season.json'
    if marker.exists() and not json.loads(marker.read_text()).get('ready'):
        raise SystemExit(f'{marker} is not marked ready; a previous rollover did not finish.')
    missing = [n for n in DBS if not (data_dir / f'{n}.db').is_file()]
    if missing:
        raise SystemExit(f'Missing databases in {data_dir}: {missing}')
    archive_dir = data_dir / 'archives' / str(old)
    if archive_dir.exists():
        raise SystemExit(f'{archive_dir} already exists; season {old} has already been archived.')
    busy = [p.name for n in DBS for p in (data_dir / f'{n}.db-wal', data_dir / f'{n}.db-journal') if p.exists()]
    if busy:
        raise SystemExit(f'Found {busy}: stop the app (or let it finish writing) before rolling over.')

    stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    backup = data_dir / 'backups' / f'pre_rollover_{old}_to_{new}_{stamp}'
    staging = data_dir / f'.rollover_staging_{new}_{stamp}'
    print(f'Rolling {data_dir} from {old} to {new}')

    # 1. Consistent snapshot of the completed season.
    before = {n: sha256(data_dir / f'{n}.db') for n in DBS}
    for n in DBS:
        sqlite_copy(data_dir / f'{n}.db', backup / f'{n}.db')
    extras = {'season.json': marker, 'trades.txt': data_dir / 'inputs' / 'trades.txt',
              'hometown_discounts.db': data_dir / 'generated' / 'hometown_discounts.db',
              'bns_ootp_id_map.csv': data_dir / 'ootp27' / 'bns_ootp_id_map.csv',
              'calendar.json': data_dir / 'calendar.json'}
    for name, path in extras.items():
        if path.exists():
            shutil.copy2(path, backup / name)
    print(f'1. Backup written: {backup}')

    # 2. Build and validate the next season in isolation.
    cmd = [sys.executable, str(ROOT / 'season_build.py'), '--source', str(backup), '--output', str(staging),
           '--workbook', str(workbook.resolve())]
    if arbitration:
        cmd += ['--arbitration', str(arbitration.resolve())]
    result = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True,
                            env={k: v for k, v in os.environ.items() if k != 'BNSL_DATA_DIR'})
    if result.returncode:
        raise SystemExit(f'Build failed; live data unchanged. Staging left at {staging}\n{result.stdout}{result.stderr}')
    report = json.loads((staging / 'migration-report.json').read_text())
    print(f'2. Built {new}: {report["workbook_players"]} workbook players, {report["free_agents_released"]} free agents, '
          f'{len(report["teams_validated"])}/30 teams reconciled with the workbook')

    # 3. Freeze the completed season's financial standing for the history page.
    financials = final_financials(backup, staging / '_final_financials')
    shutil.rmtree(staging / '_final_financials')
    print(f'3. Final {old} financials computed for {len(financials["teams"])} teams')

    # 4. Nothing may have written to the live databases since the snapshot.
    changed = [n for n in DBS if sha256(data_dir / f'{n}.db') != before[n]]
    if changed:
        raise SystemExit(f'Live databases changed during the rollover: {changed}. Stop the app and rerun. '
                         f'Nothing was installed; staging left at {staging}')
    print('4. Live databases unchanged since the snapshot')
    if dry_run:
        print(f'Dry run: nothing installed. Inspect {staging} (and its migration-report.json).')
        return

    # 5. Archive, then install. season.json is written last.
    archive_dir.mkdir(parents=True)
    for n in DBS:
        shutil.copy2(backup / f'{n}.db', archive_dir / f'{n}.db')
    for name in ('season.json', 'trades.txt', 'hometown_discounts.db', 'bns_ootp_id_map.csv', 'calendar.json'):
        if (backup / name).exists():
            shutil.copy2(backup / name, archive_dir / name)
    (archive_dir / 'financials.json').write_text(json.dumps(financials, indent=2) + '\n')
    shutil.copy2(staging / 'migration-report.json', archive_dir / f'rollover-to-{new}-report.json')
    manifest = {'season': old, 'next_season': new, 'archived_at': datetime.now(timezone.utc).isoformat(timespec='seconds'),
                'backup': str(backup), 'tables': {n: table_counts(archive_dir / f'{n}.db') for n in DBS}}
    (archive_dir / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
    for path in archive_dir.iterdir():
        path.chmod(0o444)

    for n in DBS:
        os.replace(staging / f'{n}.db', data_dir / f'{n}.db')
    (data_dir / 'inputs').mkdir(exist_ok=True)
    os.replace(staging / 'inputs' / 'trades.txt', data_dir / 'inputs' / 'trades.txt')
    # Last season's hometown discounts are based on stale stats: keep them only in the archive.
    htd = data_dir / 'generated' / 'hometown_discounts.db'
    if htd.exists():
        htd.unlink()
    shutil.copy2(staging / 'migration-report.json', data_dir / f'rollover-{old}-to-{new}-report.json')
    os.replace(staging / 'season.json', marker)
    shutil.rmtree(staging)
    print(f'5. Installed season {new}. Archive: {archive_dir}  Backup: {backup}')
    # The OOTP export's id map is keyed by live BNSL ids, which the workbook may change.
    if (data_dir / 'ootp27').is_dir():
        from ootp_id_map import regenerate
        s = regenerate(data_dir, backup_previous=False)
        print(f"6. Regenerated {s['path']}: {s['mapped']} usable rows, {len(s['identity_mismatch'])} excluded as identity "
              f"mismatches, {s['rostered_without_ootp_id']} rostered players without an OOTP id. Review: {s['review_path']}")
    print(f'   Report: {data_dir / f"rollover-{old}-to-{new}-report.json"}')


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--data-dir', type=Path, default=Path(os.environ.get('BNSL_DATA_DIR', '~/bnsldata')),
                        help='Live data directory (default: $BNSL_DATA_DIR or ~/bnsldata)')
    parser.add_argument('--workbook', type=Path, required=True, help='Roster migration workbook for the completed season')
    parser.add_argument('--arbitration', type=Path, help='Arbitration workbook with an "LTC Offers" sheet (optional)')
    parser.add_argument('--dry-run', action='store_true', help='Back up, build and validate only; install nothing')
    args = parser.parse_args(argv)
    rollover(args.data_dir, args.workbook, args.arbitration, args.dry_run)


if __name__ == '__main__':
    main()
