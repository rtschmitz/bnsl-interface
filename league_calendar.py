"""League events calendar (/calendar/).

Events live in <data dir>/calendar.json so the commissioner can replace them
each season without a code change. Admins edit them on the page itself, one
event per line:

    2027-02-06 23:59 | Final waiver processing prior to the Rule 5 Draft | detail
    ~2027-01-28 | Winter Meetings close            (~ marks an approximate date)
    TBA | Open Free Agency begins

Anything after a "!" in the detail is shown as an interface note (e.g. what the
site does automatically, or an Admin action to take that day).
"""
from __future__ import annotations

from datetime import date, datetime
import json
import os
from pathlib import Path
from zoneinfo import ZoneInfo

from flask import Blueprint, abort, redirect, render_template_string, request, url_for

from bnsl_paths import DB_DIR
from season_config import SEASON
from ui_skin import BNSL_GAME_CSS

calendar_bp = Blueprint('calendar', __name__)
CALENDAR_PATH = DB_DIR / 'calendar.json'
EASTERN = ZoneInfo('America/New_York')


def load_calendar() -> dict:
    if CALENDAR_PATH.exists():
        return json.loads(CALENDAR_PATH.read_text())
    return {'title': f'{SEASON} League Calendar', 'note': '', 'events': []}


def save_calendar(data: dict) -> None:
    tmp = CALENDAR_PATH.with_suffix('.json.tmp')
    tmp.write_text(json.dumps(data, indent=2) + '\n')
    os.replace(tmp, CALENDAR_PATH)


def parse_lines(text: str) -> list[dict]:
    """Parse the admin editor's one-event-per-line format; raises ValueError on bad lines."""
    events = []
    for n, raw in enumerate(text.splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith('#'):
            continue
        parts = [p.strip() for p in line.split('|')]
        when, title = parts[0], parts[1] if len(parts) > 1 else ''
        detail = ' | '.join(parts[2:]) if len(parts) > 2 else ''
        if not title:
            raise ValueError(f'Line {n}: expected "date | title | detail"')
        note = ''
        if '!' in detail:
            detail, note = (s.strip() for s in detail.split('!', 1))
        event = {'date': None, 'time': None, 'approx': False, 'title': title, 'detail': detail, 'note': note}
        if when.upper() != 'TBA':
            event['approx'] = when.startswith('~')
            bits = when.lstrip('~').split()
            try:
                event['date'] = date.fromisoformat(bits[0]).isoformat()
                if len(bits) > 1:
                    event['time'] = datetime.strptime(bits[1], '%H:%M').strftime('%H:%M')
            except (ValueError, IndexError):
                raise ValueError(f'Line {n}: date must be YYYY-MM-DD [HH:MM] or TBA, got "{when}"')
        events.append(event)
    return events


def to_lines(events: list[dict]) -> str:
    out = []
    for e in events:
        when = 'TBA' if not e.get('date') else ('~' if e.get('approx') else '') + e['date'] + (f" {e['time']}" if e.get('time') else '')
        detail = e.get('detail', '') + (f" ! {e['note']}" if e.get('note') else '')
        out.append(f"{when} | {e['title']}" + (f' | {detail}' if detail.strip() else ''))
    return '\n'.join(out)


def _today() -> date:
    return datetime.now(EASTERN).date()


def dated_events(events: list[dict]) -> list[dict]:
    return sorted((e for e in events if e.get('date')), key=lambda e: (e['date'], e.get('time') or ''))


def next_event(events: list[dict] | None = None) -> dict | None:
    today = _today().isoformat()
    return next((e for e in dated_events(events if events is not None else load_calendar()['events'])
                 if e['date'] >= today), None)


def describe(e: dict) -> str:
    d = date.fromisoformat(e['date'])
    text = ('~' if e.get('approx') else '') + d.strftime('%a, %b ') + str(d.day)
    if e.get('time'):
        text += ', ' + datetime.strptime(e['time'], '%H:%M').strftime('%I:%M %p').lstrip('0') + ' ET'
    return text


PAGE = '''<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>League Calendar</title>{{ skin|safe }}
<style>
  .cal-month{margin:18px 0 8px;font-family:Rajdhani,Inter,system-ui;font-size:22px;letter-spacing:.4px}
  .cal-event{display:grid;grid-template-columns:170px 1fr;gap:14px;padding:12px 14px;border-radius:14px;
    border:1px solid rgba(140,170,255,.14);background:rgba(18,26,48,.40);margin:8px 0}
  .cal-event.past{opacity:.5}
  .cal-event.next{border-color:rgba(46,242,255,.6);background:rgba(46,242,255,.08)}
  .cal-when{font-weight:700;color:var(--muted)}
  .cal-title{font-weight:700}
  .cal-detail{color:var(--muted);margin-top:4px}
  .cal-note{display:inline-block;margin-top:6px;font-size:12px;padding:4px 8px;border-radius:999px;
    border:1px solid rgba(255,209,102,.4);background:rgba(255,209,102,.10);color:var(--gold)}
  textarea{width:100%;min-height:340px;font-family:ui-monospace,monospace;font-size:13px}
  @media (max-width:700px){.cal-event{grid-template-columns:1fr}}
</style></head><body><div class="page">
<div class="brand"><div><h1>LEAGUE CALENDAR</h1><div class="sub">{{ cal.title }}</div></div>
<div class="right"><span class="badge">{{ season }} SEASON</span></div></div>
<div class="panel pad">
  {% if message %}<p class="good">{{ message }}</p>{% endif %}{% if error %}<p class="danger" style="padding:8px;border-radius:10px">{{ error }}</p>{% endif %}
  {% if nxt %}<p><b>Up next:</b> {{ describe(nxt) }} — {{ nxt.title }}</p>{% endif %}
  {% if not events and not tba %}<p class="muted">No events yet.{% if admin %} Add them below.{% endif %}</p>{% endif %}
  {% for month, items in months %}
    <div class="cal-month">{{ month }}</div>
    {% for e in items %}
    <div class="cal-event {{ 'past' if e.date < today else '' }} {{ 'next' if nxt and e is sameas nxt else '' }}">
      <div class="cal-when">{{ describe(e) }}</div>
      <div><div class="cal-title">{{ e.title }}</div>
        {% if e.detail %}<div class="cal-detail">{{ e.detail }}</div>{% endif %}
        {% if e.note %}<span class="cal-note">Interface: {{ e.note }}</span>{% endif %}</div>
    </div>
    {% endfor %}
  {% endfor %}
  {% if tba %}<div class="cal-month">To be announced</div>
    {% for e in tba %}<div class="cal-event"><div class="cal-when">TBA</div><div><div class="cal-title">{{ e.title }}</div>
      {% if e.detail %}<div class="cal-detail">{{ e.detail }}</div>{% endif %}
      {% if e.note %}<span class="cal-note">Interface: {{ e.note }}</span>{% endif %}</div></div>{% endfor %}{% endif %}
  {% if cal.note %}<p class="muted">{{ cal.note }}</p>{% endif %}
</div>
{% if admin %}
<div class="panel pad" style="margin-top:14px">
  <h2>Edit calendar (admin)</h2>
  <p class="muted">One event per line: <code>YYYY-MM-DD [HH:MM] | Title | Detail ! Interface note</code>. Prefix the date with <code>~</code> if approximate; use <code>TBA</code> for undated events. Times are Eastern.</p>
  <form method="post" action="{{ url_for('calendar.save') }}">
    <label>Title <input name="title" value="{{ cal.title }}" style="width:100%"></label>
    <label>Footnote <input name="note" value="{{ cal.note }}" style="width:100%"></label>
    <textarea name="lines">{{ lines }}</textarea>
    <button class="btn primary" type="submit">Save calendar</button>
  </form>
</div>
{% endif %}
</div></body></html>'''


def _is_admin() -> bool:
    from admin_app import is_admin_authed
    return is_admin_authed()


@calendar_bp.get('/')
def index():
    cal = load_calendar()
    events = dated_events(cal['events'])
    months: list[tuple[str, list]] = []
    for e in events:
        label = date.fromisoformat(e['date']).strftime('%B %Y')
        if not months or months[-1][0] != label:
            months.append((label, []))
        months[-1][1].append(e)
    admin = _is_admin()
    return render_template_string(
        PAGE, skin=BNSL_GAME_CSS, cal=cal, season=SEASON, months=months, events=events,
        tba=[e for e in cal['events'] if not e.get('date')], nxt=next_event(cal['events']), today=_today().isoformat(),
        describe=describe, admin=admin, lines=to_lines(cal['events']) if admin else '',
        message=request.args.get('message'), error=request.args.get('error'))


@calendar_bp.post('/save')
def save():
    if not _is_admin():
        abort(403)
    try:
        events = parse_lines(request.form.get('lines', ''))
    except ValueError as exc:
        return redirect(url_for('calendar.index', error=str(exc)))
    data = {'title': (request.form.get('title') or '').strip() or f'{SEASON} League Calendar',
            'note': (request.form.get('note') or '').strip(), 'events': events}
    save_calendar(data)
    from admin_app import log_action
    log_action('update_calendar', f'Updated league calendar: {len(events)} event(s)', {'events': len(events)})
    return redirect(url_for('calendar.index', message='Calendar saved.'))
