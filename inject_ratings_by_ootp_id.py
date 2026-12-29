#!/usr/bin/env python3
"""Set OVR/POT/DEF in roster.db from OOTP ratings exports, matched by OOTP id.

Name-based matching gave some players a same-name player's ratings (e.g. a
minor-league Juan Soto's). roster_players.ootp_id is now verified (see
ootp_id_map.py), so ratings are matched by that id instead, and applied only
when the export row is the same person: same date of birth and same last name
(accents and Jr./Sr./II/III ignored). OOTP can reuse ids, so an older export may
hold someone else under an id; those rows are skipped and reported.

    venv/bin/python inject_ratings_by_ootp_id.py --data-dir ~/bnsldata \\
        --ratings bnsl_ootp27_allratingsexport_fa.csv bnsl_ootp2027_allratingsexport.csv [--dry-run]

Later --ratings files win for the same id. Rows whose ratings were hidden in
the export (OVR 20 / POT 0, "-" sub-ratings) are ignored. The FA pool is refreshed afterwards
so its ratings match. Backups of roster.db and fa.db are written first.
"""
from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import unicodedata

SUFFIX = re.compile(r'\b(jr|sr|ii|iii|iv)\b\.?', re.I)


def norm_last(name: str) -> str:
    name = unicodedata.normalize('NFKD', name or '')
    name = ''.join(ch for ch in name if not unicodedata.combining(ch)).lower()
    return re.sub(r'[^a-z]', '', SUFFIX.sub('', name))


def norm_dob(value: str) -> str:
    value = (value or '').strip()
    for fmt in ('%m/%d/%Y', '%Y-%m-%d', '%d-%m-%y'):
        try:
            return datetime.strptime(value, fmt).date().isoformat()
        except ValueError:
            pass
    return value


def to_int(value):
    try:
        return int(str(value).strip())
    except (TypeError, ValueError):
        return None


def ratings_hidden(row: dict) -> bool:
    """OOTP writes placeholders when ratings are not visible to the exporting
    account: OVR 20 / POT 0 with "-" for every sub-rating. Never apply those."""
    if (row.get('POT') or '').strip() in ('0', '', '-') or (row.get('OVR') or '').strip() in ('', '-'):
        return True
    subs = [row.get(k) for k in ('CON', 'POW', 'EYE', 'STU', 'MOV') if k in row]
    return bool(subs) and all((v or '').strip() in ('', '-') for v in subs)


def load_ratings(paths: list[Path]) -> dict[str, dict]:
    ratings = {}
    for path in paths:
        with path.open(encoding='utf-8-sig', newline='') as f:
            reader = csv.DictReader(f)
            for row in reader:
                if (row.get('ID') or '').strip().isdigit() and not ratings_hidden(row):
                    ratings[row['ID'].strip()] = row
    return ratings


def plan(roster_db: Path, ratings: dict) -> tuple[list[dict], list[dict]]:
    changes, skipped = [], []
    with sqlite3.connect(roster_db.as_uri() + '?mode=ro', uri=True) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute("SELECT id, name, last_name, date_of_birth, franchise, ootp_id, ovr, pot, def "
                            "FROM roster_players WHERE ootp_id IS NOT NULL").fetchall()
    for r in rows:
        e = ratings.get(str(r['ootp_id']))
        if not e:
            continue
        same_person = (norm_dob(e.get('DOB')) == norm_dob(r['date_of_birth'])
                       and norm_last(e.get('Last Name') or e.get('Name', '').split()[-1]) == norm_last(r['last_name'] or r['name'].split()[-1]))
        new = {'ovr': to_int(e.get('OVR')), 'pot': to_int(e.get('POT')), 'def': to_int(e.get('DEF'))}
        old = {k: r[k] for k in new}
        if not same_person:
            skipped.append({'id': r['id'], 'name': r['name'], 'dob': r['date_of_birth'], 'ootp_id': r['ootp_id'],
                            'export_name': e.get('Name'), 'export_dob': norm_dob(e.get('DOB'))})
        elif new != old:
            changes.append({'id': r['id'], 'name': r['name'], 'franchise': r['franchise'] or '', **{f'old_{k}': v for k, v in old.items()},
                            **{f'new_{k}': v for k, v in new.items()}})
    return changes, skipped


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--data-dir', type=Path, default=Path(os.environ.get('BNSL_DATA_DIR', '~/bnsldata')))
    parser.add_argument('--ratings', type=Path, nargs='+', required=True, help='OOTP "all ratings" export CSVs (ID, OVR, POT, DEF, DOB columns)')
    parser.add_argument('--dry-run', action='store_true')
    args = parser.parse_args(argv)
    data_dir = args.data_dir.expanduser().resolve()
    changes, skipped = plan(data_dir / 'roster.db', load_ratings(args.ratings))
    stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    report = data_dir / f'ratings_by_ootp_id_{stamp}.csv'
    with report.open('w', newline='') as f:
        fields = ['id', 'name', 'franchise', 'old_ovr', 'old_pot', 'old_def', 'new_ovr', 'new_pot', 'new_def']
        writer = csv.DictWriter(f, fieldnames=fields + ['skipped_reason'])
        writer.writeheader()
        writer.writerows(changes)
        for s in skipped:
            writer.writerow({'id': s['id'], 'name': s['name'],
                             'skipped_reason': f"OOTP id {s['ootp_id']} is {s['export_name']} ({s['export_dob']}) in this export"})
    print(f'{len(changes)} players to update, {len(skipped)} skipped (OOTP id belongs to someone else in this export). Report: {report}')
    if args.dry_run or not changes:
        return
    backups = data_dir / 'backups'
    backups.mkdir(exist_ok=True)
    for name in ('roster', 'fa'):
        with sqlite3.connect(data_dir / f'{name}.db') as src, sqlite3.connect(backups / f'{name}.before_ratings_by_ootp_id_{stamp}.db') as dst:
            src.backup(dst)
    with sqlite3.connect(data_dir / 'roster.db') as conn:
        conn.executemany('UPDATE roster_players SET ovr=:new_ovr, pot=:new_pot, "def"=:new_def WHERE id=:id', changes)
    # Refresh the FA pool's copies of the ratings (the app reads the data dir at import time).
    code = 'from app import create_app\nimport fa_app\nwith create_app().app_context():\n    print(fa_app.sync_free_agents_from_roster_db())'
    env = dict(os.environ, BNSL_DATA_DIR=str(data_dir), BNSL_TEST_MODE='1')
    subprocess.run([sys.executable, '-c', code], cwd=Path(__file__).resolve().parent, env=env, check=True, capture_output=True)
    print(f'Updated {len(changes)} players and refreshed the FA pool. Backups in {backups}')


if __name__ == '__main__':
    main()
