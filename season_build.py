#!/usr/bin/env python3
"""Build the next season's databases from a snapshot of the completed season.

This is the build half of ``season_rollover.py`` (which snapshots, archives and
installs in place). It never modifies ``--source``; everything is written to a
new ``--output`` directory. It can also be run alone to preview a rollover:

    venv/bin/python season_build.py --source /path/to/snapshot --output /tmp/preview

The application modules read the season from the data directory at import
time, so this must run in its own process with BNSL_DATA_DIR set to --output
(``main`` does that before importing them).
"""
from __future__ import annotations

import argparse
import ast
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3

from migration_workbook import read_workbook

DBS = ('roster', 'fa', 'draft', 'rulev', 'draft_stock', 'admin')
FIRST_SEASON = 2026


def sqlite_copy(source: Path, target: Path) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(source.as_uri() + '?mode=ro', uri=True) as src, sqlite3.connect(target) as dst:
        src.backup(dst)


def source_season(source: Path) -> int:
    marker = source / 'season.json'
    return int(json.loads(marker.read_text()).get('season', FIRST_SEASON)) if marker.exists() else FIRST_SEASON


def tables(conn: sqlite3.Connection) -> set[str]:
    return {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}


def prepare(workbook: Path, old_season: int):
    """Validate the roster workbook and return its players, releases and finances."""
    w = read_workbook(workbook)
    if int(w['league'][0]['old_season']) != old_season:
        raise ValueError(f'Workbook is for {w["league"][0]["old_season"]}, but the data directory is season {old_season}')
    players = {int(p['id']): p for p in w['rostered']}
    if len(players) != len(w['rostered']):
        raise ValueError('Duplicate roster IDs')
    free = {int(p['id']) for p in w['free_agent']}
    if len(free) != len(w['free_agent']):
        raise ValueError('Duplicate free-agent IDs')
    for p in w['free_agent']:
        players.setdefault(int(p['id']), p)
    # Contract expiry is authoritative even if a free-agent-sheet row is missing.
    for pid, p in players.items():
        if p.get('contract_type') in ('FA', 'X') and p.get('contract_expires'):
            if int(float(p['contract_expires'])) <= old_season:
                free.add(pid)
        if p.get('contract_type') in ('R', 'A') and float(p.get('service_time') or 0) >= 6:
            free.add(pid)
    finances = {}
    for f in w['franchise']:
        code = f['franchise'].rsplit('(', 1)[1].rstrip(')')
        finances[code] = {'team_name': f['franchise'].rsplit(' (', 1)[0],
                          'revenue': float(f['new_net_revenue']), 'hard_cap': float(f['new_hard_cap'])}
    if len(finances) != 30:
        raise ValueError('Expected 30 franchises')
    for pid, p in players.items():
        for key in w['rostered'][0]:
            p.setdefault(key, '')
        if pid in free:
            continue
        if p['franchise'] not in finances and p['franchise'] != 'WSH':
            raise ValueError(f'Unknown franchise: {p["franchise"]}')
        if p['status'] not in ('Active', '40-man', 'Reserve'):
            raise ValueError(f'Unknown roster status: {p["status"]}')
        if float(p['salary'] or 0) < 0:
            raise ValueError('Negative salary')
    league = w['league'][0]
    min_salaries = ast.literal_eval(league['new_min_salaries']) if league.get('new_min_salaries') else {}
    return w, players, free, finances, min_salaries


def finishing_order(w: dict, rng=None) -> list[str]:
    """Completed season's finish, best to worst: playoff round reached, then wins.

    Ties are broken randomly. Waiver priority is the reverse of this order.
    """
    import random
    rng = rng or random.SystemRandom()
    teams = [(f['franchise'].rsplit('(', 1)[1].rstrip(')'), int(f['playoff_result']), int(f['wins']), rng.random())
             for f in w['franchise']]
    return ['WAS' if t[0] == 'WSH' else t[0] for t in sorted(teams, key=lambda t: (-t[1], -t[2], t[3]))]


def read_ltc_offers(arbitration: Path, players: dict, free: set) -> dict:
    ltc_sheet = read_workbook(arbitration, {'LTC Offers': 8})['LTC Offers']
    offers = {}
    for offer in ltc_sheet:
        if not offer.get('BNSL ID'):
            continue
        pid = int(offer['BNSL ID'])
        player = players.get(pid)
        if not player or player['contract_type'] not in ('R', 'A') or pid in free:
            raise ValueError(f'LTC offer has no eligible roster player: {pid}')
        if float(offer[next(k for k in offer if k.endswith(' award'))]) != float(player['salary']):
            raise ValueError(f'LTC arbitration salary disagrees with migration: {pid}')
        if str(pid) in offers:
            raise ValueError(f'Duplicate LTC player: {pid}')
        terms = {str(years): int(offer[str(years)]) for years in range(2, 7)
                 if offer.get(str(years)) not in ('', '-', None)}
        if not terms or any(value <= 0 for value in terms.values()):
            raise ValueError(f'Invalid LTC terms: {pid}')
        award = next(k for k in offer if k.endswith(' award'))
        offers[str(pid)] = {'name': offer['Player'], 'arb_salary': int(offer[award]),
                            'stage': int(offer['Arb stage']), 'terms': terms}
    eligible = {str(pid) for pid, p in players.items()
                if pid not in free and p['contract_type'] in ('R', 'A') and 3 <= float(p['service_time'] or 0) < 6}
    if set(offers) != eligible:
        raise ValueError('LTC offers must cover every arbitration player exactly once')
    return offers


def reset_draft(conn: sqlite3.Connection, old_season: int, new_season: int) -> dict:
    """Archive the completed draft into draft_pick_archive and clear the active board.

    Archive tables and team preferences carry forward, so /draft/archive keeps
    every season. The next draft's pool and order are loaded separately.
    """
    from archive_2025_update_2026_draft_pool import archive_active_draft, ensure_archive_schema
    ensure_archive_schema(conn)
    picks, pool, written = archive_active_draft(conn, old_season)
    existing = tables(conn)
    for table in ('players', 'draft_order', 'draft_queue', 'pick_overrides'):
        if table in existing:
            conn.execute(f'DELETE FROM "{table}"')
            conn.execute('DELETE FROM sqlite_sequence WHERE name=?', (table,))
    conn.execute("DELETE FROM app_meta WHERE key LIKE 'last_on_clock%'")
    conn.execute("INSERT INTO app_meta(key, value) VALUES('current_draft_year', ?) "
                 "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (str(new_season),))
    conn.commit()
    return {'picks_archived': picks, 'pool_archived': pool, 'archive_written': written}


def reset_rulev(conn: sqlite3.Connection) -> None:
    """Clear the completed Rule V draft; keep team queue preferences."""
    existing = tables(conn)
    for table in ('rulev_order', 'rulev_pick_overrides', 'rulev_draft_queue', 'rulev_pick_miss_state', 'rulev_players'):
        if table in existing:
            conn.execute(f'DELETE FROM "{table}"')
            conn.execute('DELETE FROM sqlite_sequence WHERE name=?', (table,))
    conn.commit()


def keep_meta(conn: sqlite3.Connection, keys: tuple[str, ...]) -> None:
    placeholders = ','.join('?' for _ in keys)
    conn.execute(f'DELETE FROM app_meta WHERE key NOT IN ({placeholders})', keys)


def build(source: Path, output: Path, workbook: Path, arbitration: Path | None, preview: bool = False) -> dict:
    source, output = source.resolve(), output.resolve()
    old_season = source_season(source)
    new_season = old_season + 1
    w, players, free, finances, min_salaries = prepare(workbook, old_season)
    ltc_offers = read_ltc_offers(arbitration, players, free) if arbitration else {}
    if output.exists():
        raise ValueError('Output must not exist; reruns must use a fresh directory')
    if output == source or source in output.parents:
        raise ValueError('Output must be separate from the source data directory')
    if not preview:
        missing = [name for name in DBS if not (source / (name + '.db')).is_file()]
        if missing:
            raise ValueError(f'Missing source databases: {missing}. Use --preview only for a workbook-only preview.')
    output.mkdir(parents=True)

    # Carry forward state that outlives a season; everything else starts empty.
    for name in ('roster', 'draft_stock', 'draft', 'rulev'):
        path = source / (name + '.db')
        if path.exists() and path.stat().st_size:
            sqlite_copy(path, output / path.name)
    source_meta = {}
    for name in ('roster', 'fa'):
        path = source / (name + '.db')
        if path.exists() and path.stat().st_size:
            with sqlite3.connect(path.as_uri() + '?mode=ro', uri=True) as conn:
                if 'app_meta' in tables(conn):
                    source_meta[name] = dict(conn.execute('SELECT key, value FROM app_meta'))
    # The new season's trade log starts empty. It must exist: input_path() falls
    # back to the repository's old trades.txt when the data-dir copy is missing.
    (output / 'inputs').mkdir()
    (output / 'inputs' / 'trades.txt').write_text('')

    marker = {'season': new_season, 'previous_season': old_season, 'financials': finances,
              'finishing_order': finishing_order(w),
              'min_salaries': min_salaries, 'ltc_offers': ltc_offers,
              'workbook': workbook.name, 'workbook_sha256': hashlib.sha256(workbook.read_bytes()).hexdigest(),
              'arbitration': arbitration.name if arbitration else None,
              'arbitration_sha256': hashlib.sha256(arbitration.read_bytes()).hexdigest() if arbitration else None,
              'preview': preview, 'ready': False}
    (output / 'season.json').write_text(json.dumps(marker, indent=2) + '\n')

    draft_report = {}
    scheduled_posted = 0
    if (output / 'draft.db').exists():
        with sqlite3.connect(output / 'draft.db') as conn:
            draft_report = reset_draft(conn, old_season, new_season)
    if (output / 'rulev.db').exists():
        with sqlite3.connect(output / 'rulev.db') as conn:
            reset_rulev(conn)
    stock = output / 'draft_stock.db'
    if stock.exists():
        with sqlite3.connect(stock) as conn:
            existing = tables(conn)
            if 'draft_pick_stock' in existing:
                conn.execute('DELETE FROM draft_pick_stock WHERE pick_year <= ?', (old_season,))
                conn.execute('DROP TABLE IF EXISTS season_pick_baseline')
                conn.execute('CREATE TABLE season_pick_baseline AS SELECT * FROM draft_pick_stock')
            for table in ('finance_payments', 'trade_proposal_items', 'trade_proposal_payments',
                          'trade_proposals', 'trade_events', 'trade_legs', 'draft_pick_movements'):
                if table in existing:
                    conn.execute(f'DELETE FROM "{table}"')
            # Payments scheduled for the new season (multi-year retained salary etc.) are
            # posted now; later seasons stay scheduled.
            if 'scheduled_payments' in existing and 'finance_payments' in existing:
                scheduled_posted = conn.execute(
                    "INSERT INTO finance_payments(source_type, source_id, created_at, effective_date, payer_team_abbr, "
                    "receiver_team_abbr, amount, description, status) "
                    "SELECT source_type, id, created_at, ?, payer_team_abbr, receiver_team_abbr, amount, description, 'posted' "
                    "FROM scheduled_payments WHERE season = ?", (f'{new_season}-01-01', new_season)).rowcount
                conn.execute('DELETE FROM scheduled_payments WHERE season <= ?', (new_season,))

    # All module-level DB paths must be selected BEFORE importing the application.
    for key in ('BNSL_DB_DIR', 'BNSL_INPUT_DIR', 'BNSL_GENERATED_DIR', 'BNSL_CACHE_DIR',
                'DRAFT_DB_PATH', 'FA_DB_PATH', 'DB_PATH', 'BNSL_HOMETOWN_DISCOUNTS_DB'):
        os.environ.pop(key, None)
    os.environ['BNSL_DATA_DIR'] = str(output)
    os.environ['BNSL_MIGRATION_BUILD'] = '1'
    os.environ['BNSL_BOOTSTRAP_SYNC_FA'] = '0'
    os.environ['BNSL_BOOTSTRAP_SYNC_DRAFT_TO_ROSTER'] = '0'
    os.environ['BNSL_TEST_MODE'] = '1'
    from app import create_app
    import roster_app
    import fa_app
    from financials_app import compute_financial_rows
    from migration_identity import reconcile, restore_draft_year
    app = create_app()
    incomplete = []
    with app.app_context(), sqlite3.connect(output / 'roster.db') as conn:
        conn.row_factory = sqlite3.Row
        existing = {r['id']: dict(r) for r in conn.execute('SELECT * FROM roster_players')}
        source_rostered = {pid: r for pid, r in existing.items() if r.get('franchise')}
        reconciled, identity_changes = reconcile(existing, players)
        corrected_draft_years = restore_draft_year(reconciled, source / 'draft.db')
        conn.execute('DELETE FROM roster_players')
        for record in reconciled.values():
            fields = list(record)
            quoted = ','.join('"' + k + '"' for k in fields)
            conn.execute(f'INSERT INTO roster_players ({quoted}) VALUES ({",".join("?" for _ in fields)})', list(record.values()))
        columns = {r[1] for r in conn.execute('PRAGMA table_info(roster_players)')}
        service_col = f'service_time_{old_season}'
        if service_col not in columns:
            conn.execute(f'ALTER TABLE roster_players ADD COLUMN "{service_col}" REAL')
            columns.add(service_col)
        # Retain old unrostered players for the FA pool, but not stale ownership.
        conn.execute("UPDATE roster_players SET franchise='', affiliate_team='', roster_status='', active_roster=0, signed=0, salary=0, "
                     "contract_type='FA', contract_expires='', contract_initial_season=NULL, contract_length=NULL, contract_option=0, "
                     "fa_class=?, option_decision=NULL, option_decision_at=NULL, arbitration_decision=NULL, arbitration_decision_at=NULL, "
                     "rulev_status=0, rulev_original_team=NULL, rulev_selected_by=NULL, rulev_selected_at=NULL", (str(new_season),))
        for pid, p in players.items():
            row = {k: (v if v != '' else None) for k, v in p.items() if k in columns}
            row['id'] = pid
            row.update(franchise='WAS' if p['franchise'] == 'WSH' else p['franchise'],
                       affiliate_team=p['team'], roster_status=p['status'],
                       active_roster=int(p['status'] == 'Active'), fa_class='',
                       date_of_birth=p['date_of_birth'])
            row[service_col] = float(p.get(service_col) or 0)
            if p['contract_type'] in ('R', 'A'):
                row['contract_type'] = 'A' if float(p['service_time'] or 0) >= 3 else 'R'
            if pid in free:
                row.update(franchise='', affiliate_team='', roster_status='', active_roster=0,
                           signed=0, salary=0, contract_type='FA', contract_expires='',
                           contract_initial_season=None, contract_length=None, contract_option=0, fa_class=str(new_season))
            elif p['contract_type'] in ('FA', 'X') and not p['contract_expires']:
                incomplete.append({'id': pid, 'name': p['name'], 'team': p['franchise']})
            fields = list(row)
            quoted = ','.join('"' + k + '"' for k in fields)
            updates = ','.join('"' + k + '"=excluded."' + k + '"' for k in fields if k != 'id')
            conn.execute(f'INSERT INTO roster_players ({quoted}) VALUES ({",".join("?" for _ in fields)}) '
                         f'ON CONFLICT(id) DO UPDATE SET {updates}', list(row.values()))
        for table in ('waiver_claims', 'waiver_entries'):
            conn.execute(f'DELETE FROM {table}')
        keep_meta(conn, ('roster_locked',))
        roster_app.normalize_roster_birthdates(conn)
        conn.commit()
        if 'fa_locked' in source_meta.get('fa', {}):
            with fa_app.get_conn() as fa_conn:
                fa_conn.execute("INSERT INTO app_meta(key, value) VALUES('fa_locked', ?) "
                                "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (source_meta['fa']['fa_locked'],))
        fa_app.sync_free_agents_from_roster_db()
        with fa_app.get_conn() as fa_conn:
            for pid in free:
                fa_conn.execute('UPDATE free_agents SET last_team=? WHERE roster_player_id=?',
                                (fa_app.roster_code_to_team(players[pid]['franchise']), pid))
        # Rostered last season, but absent from the workbook: now unrostered. Listed for review.
        workbook_mlbam = {str(int(float(p['mlbam_id']))) for p in players.values() if p.get('mlbam_id')}
        matched_sources = {i for change in identity_changes for i in change['source_ids']}
        dropped = [{'old_id': pid, 'name': r['name'], 'team': r['franchise'], 'status': r['roster_status']}
                   for pid, r in source_rostered.items()
                   if pid not in players and pid not in matched_sources
                   and not (r.get('mlbam_id') and str(int(r['mlbam_id'])) in workbook_mlbam)]
        actual = {r['abbr']: r for r in compute_financial_rows()}
        checks = []
        for expected in w.get('franchise_expenses', []):
            code = expected.get('code')
            if code not in finances:
                continue
            observed = actual[code]
            check = {'team': code}
            for key, field in [('revenue', f'{new_season} Revenue'), ('hard_cap', 'Hard Cap'),
                               ('expenses', 'Salary Outlays'), ('cap_space', 'Cap Space'), ('surplus', 'Surplus')]:
                value = float(expected[field])
                # The workbook excludes payments; scheduled payments posted at rollover are reported separately.
                actual_value = observed[key] - (observed['payments'] if key in ('cap_space', 'surplus') else 0)
                check[key] = actual_value
                if abs(actual_value - value) > 0.01:
                    raise ValueError(f'{code} {key}: app {actual_value} != workbook {value}')
            check['payments'] = observed['payments']
            checks.append(check)
        if w.get('franchise_expenses') and len(checks) != 30:
            raise ValueError('Incomplete payroll reconciliation')
        report = {'season': new_season, 'previous_season': old_season, 'preview': preview,
                  'workbook_players': len(players), 'free_agents_released': len(free),
                  'ltc_players': len(ltc_offers), 'incomplete_contracts': incomplete,
                  'source_players_absent_from_workbook': len(set(reconciled) - set(players)),
                  'previously_rostered_absent_from_workbook': dropped,
                  'identity_changes': identity_changes,
                  'corrected_draft_years': corrected_draft_years,
                  'draft': draft_report,
                  'scheduled_payments_posted': scheduled_posted,
                  'pending_arbitration': conn.execute("SELECT COUNT(*) FROM roster_players WHERE contract_type='A' AND franchise<>'' AND COALESCE(arbitration_decision,'')=''").fetchone()[0],
                  'pending_options': conn.execute("SELECT COUNT(*) FROM roster_players WHERE contract_type='FA' AND franchise<>'' AND contract_option=1 AND contract_expires=? AND COALESCE(option_decision,'')=''", (str(new_season),)).fetchone()[0],
                  'teams_validated': checks, 'workbook_sha256': marker['workbook_sha256']}
    for name in DBS:
        path = output / (name + '.db')
        with sqlite3.connect(path) as conn:
            result = conn.execute('PRAGMA integrity_check').fetchone()[0]
        if result != 'ok':
            raise ValueError(f'{path.name} failed integrity check: {result}')
    (output / 'migration-report.json').write_text(json.dumps(report, indent=2) + '\n')
    marker['ready'] = True
    (output / 'season.json').write_text(json.dumps(marker, indent=2) + '\n')
    return report


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--workbook', type=Path, required=True, help='Roster migration workbook, e.g. BNSL_2026-27_Migration_v1_4.xlsx')
    parser.add_argument('--arbitration', type=Path, help='Arbitration workbook with an "LTC Offers" sheet (optional)')
    parser.add_argument('--source', type=Path, required=True, help='Directory containing the completed season\'s SQLite databases')
    parser.add_argument('--output', type=Path, required=True, help='New, separate directory for the next season')
    parser.add_argument('--preview', action='store_true', help='Allow missing source databases for a workbook-only preview')
    args = parser.parse_args(argv)
    report = build(args.source, args.output, args.workbook, args.arbitration, args.preview)
    print(json.dumps({'output': str(args.output.resolve()), 'season': report['season'],
                      'players': report['workbook_players'], 'released': report['free_agents_released'],
                      'teams_validated': len(report['teams_validated']),
                      'incomplete_contracts': len(report['incomplete_contracts']),
                      'previously_rostered_absent_from_workbook': len(report['previously_rostered_absent_from_workbook'])}, indent=2))


if __name__ == '__main__':
    main()
