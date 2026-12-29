"""Reconcile season-local IDs without transferring another person's metadata."""
from collections import defaultdict
from datetime import datetime
import unicodedata


def identity(row):
    name = ''.join(c for c in unicodedata.normalize('NFKD', row.get('name') or '').casefold() if c.isalnum())
    dob = row.get('date_of_birth') or ''
    for fmt in ('%Y-%m-%d', '%d-%m-%y', '%m/%d/%Y'):
        try:
            dob = datetime.strptime(dob, fmt).date().isoformat()
            break
        except ValueError:
            pass
    return name, dob


def mlbam(row):
    value = row.get('mlbam_id')
    return str(int(float(value))) if value else ''


def reconcile(existing, players):
    by_mlbam, by_identity = defaultdict(list), defaultdict(list)
    for pid, row in existing.items():
        if mlbam(row):
            by_mlbam[mlbam(row)].append(pid)
        key = identity(row)
        if all(key):
            by_identity[key].append(pid)
    result, used, audit = {}, set(), []
    for pid, player in players.items():
        matches = by_mlbam.get(mlbam(player), []) if mlbam(player) else []
        if not matches:
            matches = [i for i in by_identity.get(identity(player), [])
                       if not mlbam(player) or not mlbam(existing[i]) or mlbam(player) == mlbam(existing[i])]
        if not matches:
            continue
        if any(i in used for i in matches):
            raise ValueError(f'Multiple workbook players match the same source identity: {pid}')
        # Prefer the row with draft metadata; fill missing ratings from duplicates.
        matches = sorted(matches, key=lambda i: (bool(existing[i].get('draft_player_id')), i == pid), reverse=True)
        merged = dict(existing[matches[0]])
        for old_id in matches[1:]:
            for key, value in existing[old_id].items():
                if merged.get(key) is None or merged.get(key) == '':
                    merged[key] = value
        merged['id'] = pid
        result[pid] = merged
        used.update(matches)
        if matches != [pid]:
            audit.append({'player': player['name'], 'mlbam_id': mlbam(player), 'source_ids': matches, 'new_id': pid})
    next_id = max([*existing, *players, 0]) + 1
    # Keep players outside the workbook in the FA pool, relocating collisions.
    for old_id, row in existing.items():
        if old_id in used:
            continue
        new_id = old_id
        if new_id in players or new_id in result:
            new_id = next_id
            next_id += 1
            audit.append({'player': row['name'], 'mlbam_id': mlbam(row), 'source_ids': [old_id], 'new_id': new_id})
        result[new_id] = dict(row, id=new_id)
    return result, audit


def restore_draft_year(records, draft_path):
    """Use the draft's explicit season, correcting old roster sync's hardcoded year."""
    import sqlite3
    if not draft_path.exists():
        return 0
    with sqlite3.connect(draft_path.as_uri() + '?mode=ro', uri=True) as conn:
        conn.row_factory = sqlite3.Row
        year = conn.execute("SELECT value FROM app_meta WHERE key='current_draft_year'").fetchone()
        if not year:
            return 0
        picks = conn.execute('SELECT p.id,p.name,p.dob AS date_of_birth,p.mlbamid AS mlbam_id FROM players p JOIN draft_order d ON d.player_id=p.id').fetchall()
    by_mlbam, by_identity = defaultdict(list), defaultdict(list)
    for row in records.values():
        if mlbam(row):
            by_mlbam[mlbam(row)].append(row)
        by_identity[identity(row)].append(row)
    changed = 0
    for pick in picks:
        pick = dict(pick)
        matches = by_mlbam.get(mlbam(pick), []) or by_identity.get(identity(pick), [])
        if len(matches) == 1:
            row = matches[0]
            if row.get('draft_year') != int(year[0]):
                changed += 1
            row['draft_year'] = int(year[0])
            row['draft_player_id'] = pick['id']
    return changed
