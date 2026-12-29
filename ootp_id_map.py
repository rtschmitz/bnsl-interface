#!/usr/bin/env python3
"""Regenerate ootp27/bns_ootp_id_map.csv from the live roster.db.

The admin "Generate OOTP import" runs bnsl_ootp_roster_import.py with
--use-id-map --input-id-map ootp27/bns_ootp_id_map.csv. In that mode the
importer ignores roster_players.ootp_id and trusts the map completely: a mapped
OOTP id is applied even if it belongs to someone else. The map is keyed by the
live BNSL ``id``, so it must be regenerated whenever IDs change (every season
rollover does this automatically).

Rows come from roster_players.ootp_id (for rollovers, the workbook's verified
OOTP ID). Players without one are left out. When an OOTP export is available
(default: ootp27/mlb_rosters.csv), each row is checked against it: if the OOTP
ID exists there but belongs to a different person, the row is written with
match_success=0 and the importer skips it. IDs missing from that export are
kept (the importer reports them as ID_NOT_FOUND), because the export may be
older than the roster. Use the newest OOTP export for the check before importing:

    venv/bin/python ootp_id_map.py --data-dir ~/bnsldata --ootp-export path/to/mlb_rosters.csv
"""
from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
import os
from pathlib import Path
import shutil
import sqlite3

from bnsl_ootp_roster_import import (
    build_bns_identity, build_ootp_identity, compare_features, find_player_rows,
    locate_ootp_header, read_csv_rows, row_to_ootp_dict,
)

COLUMNS = ['bns_id', 'ootp_id', 'match_mode', 'match_success', 'match_code', 'match_score',
           'bns_name', 'ootp_name', 'bns_dob', 'ootp_dob', 'bns_franchise', 'details']


def load_ootp_export(path: Path) -> dict:
    rows = read_csv_rows(path)
    header_idx, colmap, header = locate_ootp_header(rows)
    players = {}
    for idx, (row_number, row) in enumerate(find_player_rows(rows, header_idx, len(header))):
        p = build_ootp_identity(row_to_ootp_dict(row, colmap, len(header)), idx, row_number)
        players.setdefault(p.player_id, []).append(p)
    return players


def build_map(roster_db: Path, ootp_export: Path | None = None) -> tuple[list[dict], dict]:
    export = load_ootp_export(ootp_export) if ootp_export else None
    with sqlite3.connect(roster_db.as_uri() + '?mode=ro', uri=True) as conn:
        conn.row_factory = sqlite3.Row
        players = [dict(r) for r in conn.execute(
            "SELECT * FROM roster_players WHERE ootp_id IS NOT NULL AND CAST(ootp_id AS TEXT) <> '' ORDER BY id")]
    seen: dict[str, int] = {}
    out, summary = [], {'mapped': 0, 'verified': 0, 'not_in_export': 0, 'identity_mismatch': [], 'duplicate_ootp_id': []}
    for idx, player in enumerate(players):
        row = {k: '' if v is None else str(v) for k, v in player.items()}
        ootp_id = str(int(float(row['ootp_id'])))
        bns = build_bns_identity(row, idx)
        entry = {'bns_id': row['id'], 'ootp_id': ootp_id, 'match_mode': 'roster_ootp_id', 'match_success': 1,
                 'match_code': 'UNVERIFIED', 'match_score': '', 'bns_name': row['name'], 'ootp_name': '',
                 'bns_dob': bns.dob, 'ootp_dob': '', 'bns_franchise': row.get('franchise', ''), 'details': ''}
        if ootp_id in seen:
            entry.update(match_success=0, match_code='DUPLICATE_OOTP_ID',
                         details=f'OOTP id also mapped from BNSL id {seen[ootp_id]}')
            summary['duplicate_ootp_id'].append(entry)
        seen.setdefault(ootp_id, int(row['id']))
        if export is not None and entry['match_success']:
            hits = export.get(ootp_id, [])
            if not hits:
                entry.update(match_code='ID_NOT_IN_EXPORT', details='OOTP id not in this export; importer will report ID_NOT_FOUND')
                summary['not_in_export'] += 1
            else:
                o = hits[0]
                f = compare_features(bns, o)
                entry.update(ootp_name=o.display_name, ootp_dob=o.dob, match_score=f.score)
                # Same person: birth date and a name part agree, or three identity features agree.
                if (f.dob and (f.last or f.first)) or f.score >= 3:
                    entry.update(match_code='VERIFIED', details=f'identity score {f.score}/5')
                    summary['verified'] += 1
                else:
                    entry.update(match_success=0, match_code='IDENTITY_MISMATCH',
                                 details=f'OOTP id {ootp_id} is {o.display_name} ({o.dob}) in the export; identity score {f.score}/5')
                    summary['identity_mismatch'].append(entry)
        summary['mapped'] += int(entry['match_success'])
        out.append(entry)
    return out, summary


def missing_id_review(roster_db: Path, export: dict | None) -> list[dict]:
    """Rostered players with no OOTP id, with exact name+DOB candidates from the export.

    Candidates are suggestions only; they are never written to the map.
    """
    with sqlite3.connect(roster_db.as_uri() + '?mode=ro', uri=True) as conn:
        conn.row_factory = sqlite3.Row
        rows = [dict(r) for r in conn.execute(
            "SELECT * FROM roster_players WHERE COALESCE(franchise,'') <> '' "
            "AND (ootp_id IS NULL OR CAST(ootp_id AS TEXT) = '') ORDER BY franchise, name")]
        used = {str(r[0]) for r in conn.execute("SELECT ootp_id FROM roster_players WHERE ootp_id IS NOT NULL")}
    everyone = [p for hits in (export or {}).values() for p in hits]
    out = []
    for idx, player in enumerate(rows):
        bns = build_bns_identity({k: '' if v is None else str(v) for k, v in player.items()}, idx)
        cands = [p for p in everyone if p.last == bns.last and p.dob == bns.dob and p.player_id not in used]
        out.append({'issue': 'PENDING_OOTP_ID', 'bns_id': player['id'], 'name': player['name'], 'dob': bns.dob,
                    'franchise': player['franchise'], 'roster_status': player['roster_status'], 'mapped_ootp_id': '',
                    'export_candidates': '; '.join(f'{p.player_id} {p.display_name} {p.dob} (score {compare_features(bns, p).score}/5)'
                                                   for p in cands)})
    return out


REVIEW_COLUMNS = ['issue', 'bns_id', 'name', 'dob', 'franchise', 'roster_status', 'mapped_ootp_id', 'export_candidates']


def write_map(rows: list[dict], path: Path) -> None:
    tmp = path.with_suffix('.csv.tmp')
    with tmp.open('w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    os.replace(tmp, path)


def regenerate(data_dir: Path, ootp_export: Path | None = None, backup_previous: bool = True) -> dict:
    data_dir = data_dir.expanduser().resolve()
    ootp_dir = data_dir / 'ootp27'
    ootp_dir.mkdir(exist_ok=True)
    target = ootp_dir / 'bns_ootp_id_map.csv'
    if ootp_export is None and (ootp_dir / 'mlb_rosters.csv').exists():
        ootp_export = ootp_dir / 'mlb_rosters.csv'
    rows, summary = build_map(data_dir / 'roster.db', ootp_export)
    if backup_previous and target.exists():
        stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
        shutil.copy2(target, ootp_dir / f'bns_ootp_id_map.before_{stamp}.csv')
    missing = missing_id_review(data_dir / 'roster.db', load_ootp_export(ootp_export) if ootp_export else None)
    # Placeholder rows for rostered players not yet in OOTP (e.g. new draftees). The
    # importer ignores rows without an ootp_id, so these never touch an OOTP player.
    rows += [{'bns_id': m['bns_id'], 'ootp_id': '', 'match_mode': 'placeholder', 'match_success': 0,
              'match_code': 'PENDING_OOTP_ID', 'match_score': '', 'bns_name': m['name'], 'ootp_name': '',
              'bns_dob': m['dob'], 'ootp_dob': '', 'bns_franchise': m['franchise'],
              'details': 'Not in OOTP yet; add the OOTP id to roster_players.ootp_id once the player exists in OOTP'}
             for m in missing]
    write_map(rows, target)
    review = [{'issue': e['match_code'], 'bns_id': e['bns_id'], 'name': e['bns_name'], 'dob': e['bns_dob'],
               'franchise': e['bns_franchise'], 'roster_status': '', 'mapped_ootp_id': e['ootp_id'],
               'export_candidates': e['details']}
              for e in summary['identity_mismatch'] + summary['duplicate_ootp_id']]
    review_path = ootp_dir / 'ootp_id_review.csv'
    with review_path.open('w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=REVIEW_COLUMNS)
        writer.writeheader()
        writer.writerows(missing + review)
    summary['rostered_without_ootp_id'] = len(missing)
    summary['with_unique_candidate'] = sum(1 for m in missing if m['export_candidates'] and ';' not in m['export_candidates'])
    summary['review_path'] = str(review_path)
    summary['path'] = str(target)
    summary['checked_against'] = str(ootp_export) if ootp_export else None
    return summary


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--data-dir', type=Path, default=Path(os.environ.get('BNSL_DATA_DIR', '~/bnsldata')))
    parser.add_argument('--ootp-export', type=Path, help='OOTP roster export to verify against (default: ootp27/mlb_rosters.csv)')
    args = parser.parse_args(argv)
    s = regenerate(args.data_dir, args.ootp_export)
    print(f"Wrote {s['path']}: {s['mapped']} usable rows")
    if s['checked_against']:
        print(f"Checked against {s['checked_against']}: {s['verified']} verified, {s['not_in_export']} not in export, "
              f"{len(s['identity_mismatch'])} identity mismatches (excluded)")
    print(f"{s['rostered_without_ootp_id']} rostered players are not in OOTP yet: placeholder rows written (the importer skips them); "
          f"{s['with_unique_candidate']} have an exact name+DOB candidate in this export worth checking.")
    print(f"Review: {s['review_path']}")


if __name__ == '__main__':
    main()
