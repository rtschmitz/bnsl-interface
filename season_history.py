"""Read-only history of completed seasons.

Every rollover freezes the completed season's databases in
``archives/<year>/`` (see season_rollover.py). These pages read those frozen
files only, so they keep working no matter how the live apps change, and a new
season appears here automatically after each rollover. Draft results also come
from the live draft.db's ``draft_pick_archive``, which holds every past draft
(including 2025, which predates the archive directory).
"""
from __future__ import annotations

import csv
import io
import json
import sqlite3
from pathlib import Path
from typing import Any, Callable

from flask import Blueprint, Response, abort, current_app, redirect, render_template_string, request, url_for

from season_config import ARCHIVE_DIR, SEASON, archived_seasons
from ui_skin import BNSL_GAME_CSS

history_bp = Blueprint('history', __name__)
PAGE_SIZE = 200

# key -> (label, description, archive database it needs or None for draft)
SECTIONS = {
    'draft': ('Draft', 'Every pick of the amateur draft.', None),
    'rulev': ('Rule V', 'Rule V draft order and selections.', 'rulev'),
    'fa': ('Free Agency', 'Completed signings and the full bid log.', 'fa'),
    'trades': ('Trades', 'Logged trades and trades accepted on the site.', 'draft_stock'),
    'waivers': ('Waivers', 'Every waiver placement and its outcome.', 'roster'),
    'payments': ('Payments', 'Retained salary, cash, buyouts and bonuses.', 'draft_stock'),
    'financials': ('Final Financials', 'Team revenue, payroll and cap space at season end.', 'financials'),
    'rosters': ('Final Rosters', 'Every rostered player at season end.', 'roster'),
    'admin': ('Admin Log', 'Commissioner actions (admin login required).', 'admin'),
}


# ---------- data access ----------

def _archive(year: int) -> Path:
    return ARCHIVE_DIR / str(year)


def _ro(path: Path) -> sqlite3.Connection:
    # immutable=1: archived files never change, so skip locking (the files are read-only).
    conn = sqlite3.connect(path.as_uri() + '?mode=ro&immutable=1', uri=True)
    conn.row_factory = sqlite3.Row
    return conn


def _has_table(conn: sqlite3.Connection, name: str) -> bool:
    return conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)).fetchone() is not None


def _live_draft_db() -> Path:
    return Path(current_app.config['DRAFT_DB_PATH'])


def _draft_archive_years() -> set[int]:
    path = _live_draft_db()
    if not path.exists():
        return set()
    with sqlite3.connect(path.as_uri() + '?mode=ro', uri=True) as conn:
        if not _has_table(conn, 'draft_pick_archive'):
            return set()
        return {int(r[0]) for r in conn.execute('SELECT DISTINCT draft_year FROM draft_pick_archive')}


def _sections_for(year: int) -> list[str]:
    root = _archive(year)
    available = []
    for key, (_, _, needs) in SECTIONS.items():
        if key == 'draft':
            if year in _draft_archive_years():
                available.append(key)
        elif needs == 'financials':
            if (root / 'financials.json').exists():
                available.append(key)
        elif (root / f'{needs}.db').exists():
            available.append(key)
    return available


def all_seasons() -> list[int]:
    return sorted(set(archived_seasons()) | _draft_archive_years(), reverse=True)


def _manifest(year: int) -> dict:
    path = _archive(year) / 'manifest.json'
    return json.loads(path.read_text()) if path.exists() else {}


# ---------- formatting ----------

def money(v: Any) -> str:
    try:
        v = float(v)
    except (TypeError, ValueError):
        return ''
    return f'-${abs(v):,.0f}' if v < 0 else f'${v:,.0f}'


def money_m(v: Any) -> str:
    try:
        return f'${float(v):,.3f}M'
    except (TypeError, ValueError):
        return ''


def when(v: Any) -> str:
    s = str(v or '')
    return s.replace('T', ' ')[:16]


def yes(v: Any) -> str:
    return '✓' if str(v or '0') not in ('0', '', 'None', 'False') else ''


# ---------- sections: each returns (columns, rows, filters) ----------
# columns: list of (key, label, formatter or None). rows: list of dicts.

def _matches(row: dict, q: str, keys: tuple[str, ...]) -> bool:
    return not q or any(q in str(row.get(k) or '').lower() for k in keys)


def section_draft(year, args):
    with _ro(_live_draft_db()) as conn:
        rows = [dict(r) for r in conn.execute(
            'SELECT * FROM draft_pick_archive WHERE draft_year=? ORDER BY round, pick', (year,))]
    cols = [('label', 'Pick', None), ('round', 'Round', None), ('team', 'Team', None),
            ('player_name', 'Player', None), ('player_position', 'Pos', None),
            ('player_mlb_org', 'MLB Org', None), ('fg_fv', 'FG FV', None), ('mlb_fv', 'MLB FV', None),
            ('drafted_at', 'Drafted', when)]
    return cols, rows, {'team': 'team', 'search': ('player_name', 'player_mlb_org')}


def section_rulev(year, args):
    with _ro(_archive(year) / 'rulev.db') as conn:
        rows = [dict(r) for r in conn.execute('''
            SELECT o.round, o.pick, o.team, o.drafted_at, p.name AS player_name, p.position, p.org
            FROM rulev_order o LEFT JOIN rulev_players p ON p.id = o.player_id
            ORDER BY o.round, o.pick''')]
    for r in rows:
        if not r['player_name']:
            r['player_name'] = 'No selection'
    cols = [('round', 'Round', None), ('pick', 'Pick', None), ('team', 'Team', None),
            ('player_name', 'Player', None), ('position', 'Pos', None), ('org', 'Selected from', None),
            ('drafted_at', 'Selected', when)]
    return cols, rows, {'team': 'team', 'search': ('player_name', 'org')}


def section_fa(year, args):
    view = args.get('view', 'signings')
    with _ro(_archive(year) / 'fa.db') as conn:
        if view == 'bids':
            rows = [dict(r) for r in conn.execute('''
                SELECT b.created_at, p.name AS player_name, p.position, b.team, b.years, b.has_option,
                       b.aav_m, b.bid_value_m, b.status
                FROM bids b LEFT JOIN free_agents p ON p.id = b.player_id
                ORDER BY b.created_at DESC, b.id DESC''')]
            cols = [('created_at', 'Bid placed', when), ('player_name', 'Player', None), ('position', 'Pos', None),
                    ('team', 'Team', None), ('years', 'Years', None), ('has_option', 'Option', yes),
                    ('aav_m', 'AAV', money_m), ('bid_value_m', '1-yr equiv', money_m), ('status', 'Status', None)]
        else:
            rows = [dict(r) for r in conn.execute('''
                SELECT COALESCE(p.signed_at, b.expires_at, b.created_at) AS signed_at, p.name AS player_name,
                       p.position, b.team, p.last_team, b.years, b.has_option, b.aav_m,
                       b.aav_m * b.years AS total_m
                FROM bids b LEFT JOIN free_agents p ON p.id = b.player_id
                WHERE b.status = 'SIGNED'
                ORDER BY b.aav_m * b.years DESC, p.name''')]
            cols = [('player_name', 'Player', None), ('position', 'Pos', None), ('team', 'Signed with', None),
                    ('last_team', 'Previous team', None), ('years', 'Years', None), ('has_option', 'Option', yes),
                    ('aav_m', 'AAV', money_m), ('total_m', 'Total', money_m), ('signed_at', 'Signed', when)]
    return cols, rows, {'team': 'team', 'search': ('player_name',),
                        'views': [('signings', 'Signings'), ('bids', 'All bids')], 'view': view}


def section_trades(year, args):
    rows = []
    with _ro(_archive(year) / 'draft_stock.db') as conn:
        if _has_table(conn, 'trade_proposals'):
            for p in conn.execute("SELECT * FROM trade_proposals WHERE status='accepted'"):
                legs: dict[tuple[str, str], list[str]] = {}
                for i in conn.execute('SELECT * FROM trade_proposal_items WHERE proposal_id=? ORDER BY id', (p['id'],)):
                    legs.setdefault((i['side_team_abbr'], i['receiving_team_abbr']), []).append(i['display_text'])
                if _has_table(conn, 'trade_proposal_payments'):
                    # Cash and retained salary are already spelled out in the items.
                    for pay in conn.execute("SELECT * FROM trade_proposal_payments WHERE proposal_id=? "
                                            "AND reason LIKE 'Prorated%'", (p['id'],)):
                        legs.setdefault((pay['payer_team_abbr'], pay['receiver_team_abbr']), []).append(
                            f"{money(pay['amount'])} ({pay['reason']})")
                rows.append({'date': p['trade_date'], 'teams': f"{p['proposer_team_abbr']} ↔ {p['target_team_abbr']}",
                             'source': 'Site proposal', 'notes': p['notes'] or '',
                             'details': '\n'.join(f'{a} → {b}: ' + '; '.join(x) for (a, b), x in legs.items()),
                             'team_keys': f"{p['proposer_team_abbr']} {p['target_team_abbr']}"})
        # trades.txt is the source of truth for logged trades; trade_events is only its parsed cache.
        log_path = _archive(year) / 'trades.txt'
        if log_path.exists():
            from trades_app import parse_trade_log
            events = [(e.trade_date, e.title, [(l.from_team, l.to_team, l.asset_text) for l in e.legs])
                      for e in parse_trade_log(log_path.read_text(encoding='utf-8'))]
        elif _has_table(conn, 'trade_events'):
            events = [(e['trade_date'], e['title'],
                       [(l['from_team_abbr'], l['to_team_abbr'], l['asset_text']) for l in conn.execute(
                           'SELECT * FROM trade_legs WHERE trade_event_id=? ORDER BY line_no, id', (e['id'],))])
                      for e in conn.execute('SELECT * FROM trade_events ORDER BY log_index')]
        else:
            events = []
        for date, title, legs in events:
            teams = sorted({a for a, _, _ in legs} | {b for _, b, _ in legs})
            rows.append({'date': date, 'teams': ' ↔ '.join(teams), 'source': 'Trade log', 'notes': title,
                         'details': '\n'.join(f'{a} → {b}: {x}' for a, b, x in legs), 'team_keys': ' '.join(teams)})
    rows.sort(key=lambda r: r['date'] or '', reverse=True)
    # trades.txt is cumulative, so earlier seasons' trades can appear here; filter by trade year.
    years = sorted({(r['date'] or '')[:4] for r in rows if r['date']}, reverse=True)
    view = args.get('view') or (str(year) if str(year) in years else 'all')
    if view != 'all':
        rows = [r for r in rows if (r['date'] or '').startswith(view)]
    cols = [('date', 'Date', None), ('teams', 'Teams', None), ('details', 'Assets', None),
            ('notes', 'Title / notes', None), ('source', 'Source', None)]
    views = [(y, y) for y in years] + [('all', 'All years')] if len(years) > 1 else None
    return cols, rows, {'team': 'team_keys', 'team_contains': True, 'search': ('details', 'notes'),
                        'views': views, 'view': view if views else '',
                        'note': 'This season\'s archive includes the league\'s full trade log; pick a year above.' if views else None}


def section_waivers(year, args):
    with _ro(_archive(year) / 'roster.db') as conn:
        rows = [dict(r) for r in conn.execute('''
            SELECT w.waived_at, w.player_name, w.position, w.waived_from_team, w.waiver_reason, w.contract_type,
                   w.salary, w.status, w.claimed_by_team, w.processed_at,
                   (SELECT COUNT(*) FROM waiver_claims c WHERE c.waiver_id = w.id) AS claims
            FROM waiver_entries w ORDER BY w.waived_at DESC, w.id DESC''')]
    cols = [('waived_at', 'Waived', when), ('player_name', 'Player', None), ('position', 'Pos', None),
            ('waived_from_team', 'From', None), ('waiver_reason', 'Reason', None), ('contract_type', 'Contract', None),
            ('salary', 'Salary', money), ('status', 'Outcome', None), ('claimed_by_team', 'Claimed by', None),
            ('claims', 'Claims', None), ('processed_at', 'Processed', when)]
    return cols, rows, {'team': ('waived_from_team', 'claimed_by_team'), 'search': ('player_name', 'waiver_reason')}


def section_payments(year, args):
    with _ro(_archive(year) / 'draft_stock.db') as conn:
        rows = [dict(r) for r in conn.execute(
            "SELECT * FROM finance_payments WHERE status='posted' ORDER BY effective_date DESC, id DESC")] \
            if _has_table(conn, 'finance_payments') else []
    cols = [('effective_date', 'Date', None), ('payer_team_abbr', 'Paid by', None), ('receiver_team_abbr', 'Paid to', None),
            ('amount', 'Amount', money), ('source_type', 'Type', None), ('description', 'Description', None)]
    return cols, rows, {'team': ('payer_team_abbr', 'receiver_team_abbr'), 'search': ('description',)}


def section_financials(year, args):
    data = json.loads((_archive(year) / 'financials.json').read_text())
    rows = data.get('teams', [])
    cols = [('team_name', 'Team', None), ('abbr', 'Abbr', None), ('active', 'Active', None), ('forty', '40-man', None),
            ('revenue', 'Revenue', money), ('expenses', 'Payroll', money), ('payments', 'Payments', money),
            ('surplus', 'Net balance', money), ('hard_cap', 'Hard cap', money), ('cap_space', 'Cap space', money)]
    return cols, rows, {'team': 'abbr', 'search': ('team_name',),
                        'note': 'As shown on the Financials page when the season was archived.'}


def section_rosters(year, args):
    with _ro(_archive(year) / 'roster.db') as conn:
        rows = [dict(r) for r in conn.execute('''
            SELECT franchise, name, position, roster_status, contract_type, salary, contract_expires,
                   contract_option, service_time, options_remaining, ovr, pot
            FROM roster_players WHERE COALESCE(franchise, '') <> ''
            ORDER BY franchise,
                     CASE roster_status WHEN 'Active' THEN 0 WHEN '40-man' THEN 1 ELSE 2 END,
                     salary DESC, name''')]
    cols = [('franchise', 'Team', None), ('name', 'Player', None), ('position', 'Pos', None),
            ('roster_status', 'Status', None), ('contract_type', 'Contract', None), ('salary', 'Salary', money),
            ('contract_expires', 'Expires', None), ('contract_option', 'Team opt', yes),
            ('service_time', 'Service', lambda v: f'{float(v or 0):.2f}'), ('options_remaining', 'Options', None),
            ('ovr', 'OVR', None), ('pot', 'POT', None)]
    return cols, rows, {'team': 'franchise', 'search': ('name',)}


def section_admin(year, args):
    from admin_app import is_admin_authed
    if not is_admin_authed():
        abort(403, 'Admin login required')
    with _ro(_archive(year) / 'admin.db') as conn:
        rows = [dict(r) for r in conn.execute('SELECT id, created_at, action, actor, summary FROM admin_log ORDER BY id DESC')]
    cols = [('created_at', 'When', when), ('action', 'Action', None), ('actor', 'By', None), ('summary', 'Summary', None)]
    return cols, rows, {'search': ('action', 'summary', 'actor')}


SECTION_FUNCS: dict[str, Callable] = {
    'draft': section_draft, 'rulev': section_rulev, 'fa': section_fa, 'trades': section_trades,
    'waivers': section_waivers, 'payments': section_payments, 'financials': section_financials,
    'rosters': section_rosters, 'admin': section_admin,
}


def _team_values(rows: list[dict], key) -> list[str]:
    keys = key if isinstance(key, tuple) else (key,)
    values = set()
    for r in rows:
        for k in keys:
            for v in str(r.get(k) or '').split(' ' if k == 'team_keys' else '\0'):
                if v.strip():
                    values.add(v.strip())
    return sorted(values)


def _apply_filters(rows: list[dict], filters: dict, team: str, q: str) -> list[dict]:
    if team and filters.get('team'):
        keys = filters['team'] if isinstance(filters['team'], tuple) else (filters['team'],)
        if filters.get('team_contains'):
            rows = [r for r in rows if any(team in str(r.get(k) or '').split() for k in keys)]
        else:
            rows = [r for r in rows if any(str(r.get(k) or '') == team for k in keys)]
    if q:
        rows = [r for r in rows if _matches(r, q, filters.get('search', ()))]
    return rows


# ---------- pages ----------

HEAD = '''<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>{{ title }}</title>{{ skin|safe }}
<style>
  .hist-grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(230px,1fr));gap:12px;margin-top:12px}
  .hist-card{display:flex;flex-direction:column;gap:6px;padding:14px;border-radius:var(--r20);border:1px solid rgba(140,170,255,.18);
    background:rgba(18,26,48,.48);color:var(--text);text-decoration:none}
  .hist-card:hover{border-color:rgba(46,242,255,.45)}
  .hist-card strong{font-family:Rajdhani,Inter,system-ui;font-size:20px}
  .hist-card span{color:var(--muted)}
  .controls{display:flex;gap:10px;align-items:center;flex-wrap:wrap;margin:10px 0}
  td.pre{white-space:pre-line}
  .tabrow a.active{border-color:rgba(46,242,255,.55);background:rgba(46,242,255,.12)}
</style></head><body><div class="page">'''

INDEX_HTML = HEAD + '''
<div class="brand"><div><h1>SEASON HISTORY</h1><div class="sub">Read-only records of completed seasons. Current season: {{ current }}</div></div>
<div class="right"><span class="badge">ARCHIVE</span></div></div>
<div class="panel pad">
{% if not seasons %}<p class="muted">No completed seasons have been archived yet.</p>{% endif %}
{% for s in seasons %}
  <h2>{{ s.year }}</h2>
  {% if s.archived_at %}<p class="muted">Archived {{ s.archived_at }} when the league rolled over to {{ s.next }}.</p>{% endif %}
  <div class="hist-grid">
  {% for key in s.sections %}
    <a class="hist-card" href="{{ url_for('history.section', year=s.year, section=key) }}">
      <strong>{{ sections[key][0] }}</strong><span>{{ sections[key][1] }}</span></a>
  {% endfor %}
  </div>
{% endfor %}
</div></div></body></html>'''

SECTION_HTML = HEAD + '''
<div class="brand"><div><h1>{{ year }} {{ label|upper }}</h1><div class="sub">{{ description }} Read-only archive.</div></div>
<div class="right"><a class="btn" href="{{ url_for('history.index') }}">All seasons</a><span class="badge">{{ year }} ARCHIVE</span></div></div>
<div class="panel pad">
  <div class="tabrow">
    <form method="get" style="display:inline"><select onchange="location.href=this.value" aria-label="Season">
      {% for y in seasons %}<option value="{{ url_for('history.section', year=y, section=section) if section in sections_by_year[y] else url_for('history.season', year=y) }}" {% if y == year %}selected{% endif %}>{{ y }}</option>{% endfor %}
    </select></form>
    {% for key in available %}<a class="btn {% if key == section %}active{% endif %}" href="{{ url_for('history.section', year=year, section=key) }}">{{ all_sections[key][0] }}</a>{% endfor %}
  </div>
  <form class="controls" method="get">
    {% if views %}{% for v, vlabel in views %}<a class="btn {% if v == view %}active{% endif %}" href="?view={{ v }}">{{ vlabel }}</a>{% endfor %}
      <input type="hidden" name="view" value="{{ view }}">{% endif %}
    {% if teams %}<select name="team" onchange="this.form.submit()" aria-label="Team"><option value="">All teams</option>
      {% for t in teams %}<option value="{{ t }}" {% if t == team %}selected{% endif %}>{{ t }}</option>{% endfor %}</select>{% endif %}
    <input type="search" name="q" value="{{ q }}" placeholder="Search" aria-label="Search">
    <button class="btn" type="submit">Filter</button>
    <a class="btn" href="?{{ csv_query }}">Download CSV</a>
    <span class="muted">{{ total }} row{{ '' if total == 1 else 's' }}</span>
  </form>
  {% if note %}<p class="muted">{{ note }}</p>{% endif %}
  <div class="table-wrap"><table>
    <thead><tr>{% for c in columns %}<th>{{ c[1] }}</th>{% endfor %}</tr></thead>
    <tbody>{% for r in rows %}<tr>{% for key, _, fmt in columns %}<td class="{{ 'pre' if key == 'details' else '' }}">{{ fmt(r.get(key)) if fmt else (r.get(key) if r.get(key) is not none else '') }}</td>{% endfor %}</tr>
    {% else %}<tr><td colspan="{{ columns|length }}" class="muted">No records.</td></tr>{% endfor %}</tbody>
  </table></div>
  {% if pages > 1 %}<div class="controls">
    {% if page > 1 %}<a class="btn" href="?{{ page_query(page - 1) }}">← Previous</a>{% endif %}
    <span class="muted">Page {{ page }} of {{ pages }}</span>
    {% if page < pages %}<a class="btn" href="?{{ page_query(page + 1) }}">Next →</a>{% endif %}
  </div>{% endif %}
</div></div></body></html>'''


@history_bp.get('/')
def index():
    seasons = []
    for year in all_seasons():
        m = _manifest(year)
        seasons.append({'year': year, 'sections': _sections_for(year),
                        'archived_at': (m.get('archived_at') or '')[:10], 'next': m.get('next_season')})
    return render_template_string(INDEX_HTML, title='Season History', skin=BNSL_GAME_CSS, seasons=seasons,
                                  sections=SECTIONS, current=SEASON)


@history_bp.get('/<int:year>/')
def season(year):
    available = _sections_for(year)
    if not available:
        abort(404, 'No archive for this season')
    return redirect(url_for('history.section', year=year, section=available[0]))


@history_bp.get('/<int:year>/<section>')
def section(year, section):
    available = _sections_for(year)
    if section not in available:
        abort(404, 'This season has no archive for that section')
    args = request.args
    columns, rows, filters = SECTION_FUNCS[section](year, args)
    team = (args.get('team') or '').strip()
    q = (args.get('q') or '').strip().lower()
    teams = _team_values(rows, filters['team']) if filters.get('team') else []
    rows = _apply_filters(rows, filters, team, q)
    view = filters.get('view', '')

    if args.get('format') == 'csv':
        out = io.StringIO()
        writer = csv.writer(out)
        writer.writerow([label for _, label, _ in columns])
        for r in rows:
            writer.writerow([fmt(r.get(k)) if fmt else ('' if r.get(k) is None else r.get(k)) for k, _, fmt in columns])
        name = f'bnsl_{year}_{section}' + (f'_{view}' if view else '') + '.csv'
        return Response(out.getvalue(), mimetype='text/csv',
                        headers={'Content-Disposition': f'attachment; filename="{name}"'})

    total = len(rows)
    pages = max(1, (total + PAGE_SIZE - 1) // PAGE_SIZE)
    page = min(max(1, args.get('page', 1, type=int)), pages)
    base = {k: v for k, v in (('view', view), ('team', team), ('q', args.get('q', ''))) if v}

    def page_query(n):
        from urllib.parse import urlencode
        return urlencode({**base, 'page': n})

    from urllib.parse import urlencode
    seasons = all_seasons()
    return render_template_string(
        SECTION_HTML, title=f'{year} {SECTIONS[section][0]}', skin=BNSL_GAME_CSS, year=year, section=section,
        label=SECTIONS[section][0], description=SECTIONS[section][1], available=available, all_sections=SECTIONS,
        seasons=seasons, sections_by_year={y: _sections_for(y) for y in seasons},
        columns=columns, rows=rows[(page - 1) * PAGE_SIZE: page * PAGE_SIZE], total=total, page=page, pages=pages,
        page_query=page_query, csv_query=urlencode({**base, 'format': 'csv'}), teams=teams, team=team,
        q=args.get('q', ''), views=filters.get('views'), view=view, note=filters.get('note'))
