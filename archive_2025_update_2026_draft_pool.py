#!/usr/bin/env python3
"""
Archive a completed BNSL draft, then replace the active draft-eligible player pool.

Intended use for the 2025 -> 2026 rollover:

  python archive_2025_update_2026_draft_pool.py \
    --db draft.db \
    --csv "With MLB FA.csv" \
    --archive-year 2025 \
    --current-year 2026

What this does:
  1. Snapshots completed picks from draft_order into draft_pick_archive.
  2. Snapshots the old players table into draft_player_pool_archive.
  3. Clears the active draft state: draft_order.player_id/drafted_at, queues, overrides,
     and last-on-clock metadata.
  4. Replaces players with the new eligible pool from the supplied CSV.
  5. Optionally replaces the active draft_order if you pass --draft-order-csv.

The archive tables are deliberately independent of the active players table, so old
2025 player_id references remain readable even after the active pool is replaced.
"""
from __future__ import annotations

import argparse
import csv
import shutil
import sqlite3
from datetime import datetime, timezone
from pathlib import Path


PLAYER_COLUMNS = {
    "mlbamid": "INTEGER",
    "first": "TEXT",
    "last": "TEXT",
    "bats": "TEXT",
    "throws": "TEXT",
    "dob_month": "INTEGER",
    "dob_day": "INTEGER",
    "dob_year": "INTEGER",
    "mlb_org": "TEXT",
    "fg_30": "INTEGER",
    "fg_fv": "INTEGER",
    "mlb_30": "INTEGER",
    "mlb_fv": "INTEGER",
    "fg100": "INTEGER",
    "mlb100": "INTEGER",
}

OWNER_TO_FULL = {
    "Diamondbacks": "Arizona Diamondbacks",
    "Braves": "Atlanta Braves",
    "Orioles": "Baltimore Orioles",
    "Red Sox": "Boston Red Sox",
    "Cubs": "Chicago Cubs",
    "White Sox": "Chicago White Sox",
    "Reds": "Cincinnati Reds",
    "Guardians": "Cleveland Guardians",
    "Rockies": "Colorado Rockies",
    "Tigers": "Detroit Tigers",
    "Astros": "Houston Astros",
    "Royals": "Kansas City Royals",
    "Angels": "Los Angeles Angels",
    "Dodgers": "Los Angeles Dodgers",
    "Marlins": "Miami Marlins",
    "Brewers": "Milwaukee Brewers",
    "Twins": "Minnesota Twins",
    "Mets": "New York Mets",
    "Yankees": "New York Yankees",
    "Athletics": "Oakland Athletics",
    "Phillies": "Philadelphia Phillies",
    "Pirates": "Pittsburgh Pirates",
    "Padres": "San Diego Padres",
    "Giants": "San Francisco Giants",
    "Mariners": "Seattle Mariners",
    "Cardinals": "St. Louis Cardinals",
    "Rays": "Tampa Bay Rays",
    "Rangers": "Texas Rangers",
    "Blue Jays": "Toronto Blue Jays",
    "Nationals": "Washington Nationals",
}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def csv_value(row: dict, *names: str) -> str:
    norm = {
        str(k).strip().lower().replace("_", " ").replace(".", ""): v
        for k, v in (row or {}).items()
    }
    for name in names:
        key = str(name).strip().lower().replace("_", " ").replace(".", "")
        if key in norm and norm[key] is not None:
            return str(norm[key]).strip()
    return ""


def int_or_none(x):
    try:
        s = str(x).strip()
        if not s or s.lower() in {"nan", "none", "null"}:
            return None
        return int(float(s))
    except Exception:
        return None


def parse_player_row(row: dict) -> dict | None:
    mlbamid = int_or_none(csv_value(row, "MLBAMID", "mlbam_id", "mlbamid"))
    first = csv_value(row, "First")
    last = csv_value(row, "Last")
    name = (
        csv_value(row, "Name", "Player name", "Player")
        or csv_value(row, "bnsl_name")
        or f"{first} {last}".strip()
    )
    if not name:
        return None

    dob_m = int_or_none(csv_value(row, "DOB_Month", "Month"))
    dob_d = int_or_none(csv_value(row, "DOB_Day", "Day"))
    dob_y = int_or_none(csv_value(row, "DOB_Year", "Year"))
    dob = None
    if dob_y and dob_m and dob_d:
        dob = f"{dob_y:04d}-{dob_m:02d}-{dob_d:02d}"
    else:
        dob = csv_value(row, "DOB", "Date of birth") or None

    return {
        "mlbamid": mlbamid if mlbamid and mlbamid > 0 else None,
        "name": name,
        "dob": dob,
        "position": (csv_value(row, "Position", "Pos") or "").upper(),
        "franchise": "",
        "eligible": 1,
        "first": first,
        "last": last,
        "bats": csv_value(row, "Bats", "B"),
        "throws": csv_value(row, "Throws", "T"),
        "dob_month": dob_m,
        "dob_day": dob_d,
        "dob_year": dob_y,
        "mlb_org": csv_value(row, "MLB org", "MLB org.", "MLB_org", "MLB Organization"),
        "fg_30": int_or_none(csv_value(row, "FG_30", "FG30")),
        "fg_fv": int_or_none(csv_value(row, "FG_FV", "FGFV")),
        "mlb_30": int_or_none(csv_value(row, "MLB_30", "MLB30")),
        "mlb_fv": int_or_none(csv_value(row, "MLB_FV", "MLBFV")),
        "fg100": int_or_none(csv_value(row, "FG100")),
        "mlb100": int_or_none(csv_value(row, "MLB100")),
    }


def normalize_team(name: str) -> str:
    n = (name or "").strip()
    return OWNER_TO_FULL.get(n, n)


def parse_round_pick_token(token: str) -> tuple[int, int, str]:
    import re
    s = (token or "").strip()
    m = re.match(r"^\s*[Cc]\s*(\d+)\.(\d+)\s*$", s)
    if m:
        rnd = int(m.group(1))
        pick_sort = 30 + int(m.group(2))
        return rnd, pick_sort, s
    m = re.match(r"^\s*(\d+)\.(\d+)\s*$", s)
    if m:
        rnd = int(m.group(1))
        pick = int(m.group(2))
        return rnd, pick, f"{rnd}.{pick:02d}"
    raise ValueError(f"Cannot parse Round/Pick token: {token!r}")


def ensure_core_schema(conn: sqlite3.Connection) -> None:
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS players (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            dob TEXT,
            position TEXT,
            franchise TEXT,
            eligible INTEGER NOT NULL DEFAULT 1
        )
    """)
    cur.execute("PRAGMA table_info(players)")
    cols = {row[1] for row in cur.fetchall()}
    for col, typ in PLAYER_COLUMNS.items():
        if col not in cols:
            cur.execute(f"ALTER TABLE players ADD COLUMN {col} {typ}")

    cur.execute("""
        CREATE TABLE IF NOT EXISTS draft_order (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            round INTEGER NOT NULL,
            pick INTEGER NOT NULL,
            team TEXT NOT NULL,
            player_id INTEGER,
            drafted_at TEXT,
            label TEXT,
            UNIQUE(round, pick) ON CONFLICT IGNORE
        )
    """)
    cur.execute("PRAGMA table_info(draft_order)")
    dcols = {row[1] for row in cur.fetchall()}
    if "label" not in dcols:
        cur.execute("ALTER TABLE draft_order ADD COLUMN label TEXT")

    cur.execute("""
        CREATE TABLE IF NOT EXISTS draft_queue (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            team TEXT NOT NULL,
            player_id INTEGER NOT NULL,
            position INTEGER NOT NULL,
            created_at TEXT NOT NULL,
            UNIQUE(team, player_id) ON CONFLICT IGNORE
        )
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS app_meta (
            key TEXT PRIMARY KEY,
            value TEXT
        )
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS pick_overrides (
            draft_order_id INTEGER PRIMARY KEY,
            scheduled_time TEXT NOT NULL,
            missed INTEGER DEFAULT 0,
            skipped_at TEXT
        )
    """)
    conn.commit()


def ensure_archive_schema(conn: sqlite3.Connection) -> None:
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS draft_archive_meta (
            draft_year INTEGER PRIMARY KEY,
            archived_at TEXT NOT NULL,
            picks_archived INTEGER NOT NULL DEFAULT 0,
            players_archived INTEGER NOT NULL DEFAULT 0,
            note TEXT
        )
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS draft_pick_archive (
            draft_year INTEGER NOT NULL,
            original_draft_order_id INTEGER NOT NULL,
            round INTEGER NOT NULL,
            pick INTEGER NOT NULL,
            label TEXT,
            team TEXT NOT NULL,
            player_id INTEGER,
            drafted_at TEXT,
            player_name TEXT,
            player_dob TEXT,
            player_position TEXT,
            player_mlbamid INTEGER,
            player_first TEXT,
            player_last TEXT,
            player_bats TEXT,
            player_throws TEXT,
            player_mlb_org TEXT,
            fg_30 INTEGER,
            fg_fv INTEGER,
            mlb_30 INTEGER,
            mlb_fv INTEGER,
            fg100 INTEGER,
            mlb100 INTEGER,
            archived_at TEXT NOT NULL,
            PRIMARY KEY (draft_year, original_draft_order_id)
        )
    """)
    cur.execute("""
        CREATE TABLE IF NOT EXISTS draft_player_pool_archive (
            draft_year INTEGER NOT NULL,
            original_player_id INTEGER NOT NULL,
            mlbamid INTEGER,
            name TEXT NOT NULL,
            dob TEXT,
            position TEXT,
            franchise TEXT,
            eligible INTEGER,
            first TEXT,
            last TEXT,
            bats TEXT,
            throws TEXT,
            dob_month INTEGER,
            dob_day INTEGER,
            dob_year INTEGER,
            mlb_org TEXT,
            fg_30 INTEGER,
            fg_fv INTEGER,
            mlb_30 INTEGER,
            mlb_fv INTEGER,
            fg100 INTEGER,
            mlb100 INTEGER,
            archived_at TEXT NOT NULL,
            PRIMARY KEY (draft_year, original_player_id)
        )
    """)
    conn.commit()


def archive_active_draft(conn: sqlite3.Connection, archive_year: int, replace_existing: bool = False) -> tuple[int, int, bool]:
    cur = conn.cursor()
    stamped = utc_now()
    drafted_count = cur.execute("SELECT COUNT(*) FROM draft_order WHERE player_id IS NOT NULL").fetchone()[0]
    existing_picks = cur.execute("SELECT COUNT(*) FROM draft_pick_archive WHERE draft_year=?", (archive_year,)).fetchone()[0]
    existing_pool = cur.execute("SELECT COUNT(*) FROM draft_player_pool_archive WHERE draft_year=?", (archive_year,)).fetchone()[0]

    if existing_picks or existing_pool:
        if not replace_existing:
            if drafted_count and existing_picks < drafted_count:
                raise SystemExit(
                    f"Archive year {archive_year} already has {existing_picks} archived picks, but the active draft has {drafted_count}. "
                    "Use --replace-existing-archive if you intend to overwrite the archive."
                )
            return existing_picks, existing_pool, False
        cur.execute("DELETE FROM draft_pick_archive WHERE draft_year=?", (archive_year,))
        cur.execute("DELETE FROM draft_player_pool_archive WHERE draft_year=?", (archive_year,))
        cur.execute("DELETE FROM draft_archive_meta WHERE draft_year=?", (archive_year,))

    # Snapshot every old player, not just selected players. This makes the archive a true 2025 pool snapshot.
    cur.execute("""
        INSERT INTO draft_player_pool_archive (
            draft_year, original_player_id, mlbamid, name, dob, position, franchise, eligible,
            first, last, bats, throws, dob_month, dob_day, dob_year, mlb_org,
            fg_30, fg_fv, mlb_30, mlb_fv, fg100, mlb100, archived_at
        )
        SELECT ?, id, mlbamid, name, dob, position, franchise, eligible,
               first, last, bats, throws, dob_month, dob_day, dob_year, mlb_org,
               fg_30, fg_fv, mlb_30, mlb_fv, fg100, mlb100, ?
        FROM players
    """, (archive_year, stamped))
    players_archived = cur.rowcount if cur.rowcount is not None else 0

    # Snapshot completed picks with player fields denormalized so the archive is independent of active players.
    cur.execute("""
        INSERT INTO draft_pick_archive (
            draft_year, original_draft_order_id, round, pick, label, team,
            player_id, drafted_at, player_name, player_dob, player_position, player_mlbamid,
            player_first, player_last, player_bats, player_throws, player_mlb_org,
            fg_30, fg_fv, mlb_30, mlb_fv, fg100, mlb100, archived_at
        )
        SELECT ?, d.id, d.round, d.pick, d.label, d.team,
               d.player_id, d.drafted_at, p.name, p.dob, p.position, p.mlbamid,
               p.first, p.last, p.bats, p.throws, p.mlb_org,
               p.fg_30, p.fg_fv, p.mlb_30, p.mlb_fv, p.fg100, p.mlb100, ?
        FROM draft_order d
        LEFT JOIN players p ON p.id = d.player_id
        WHERE d.player_id IS NOT NULL
        ORDER BY d.round ASC, d.pick ASC
    """, (archive_year, stamped))
    picks_archived = cur.rowcount if cur.rowcount is not None else 0

    cur.execute("""
        INSERT INTO draft_archive_meta(draft_year, archived_at, picks_archived, players_archived, note)
        VALUES (?, ?, ?, ?, ?)
    """, (archive_year, stamped, picks_archived, players_archived, "Archived before replacing active draft pool"))
    conn.commit()
    return picks_archived, players_archived, True


def replace_player_pool(conn: sqlite3.Connection, csv_path: Path) -> int:
    cur = conn.cursor()
    cur.execute("DELETE FROM players")
    cur.execute("DELETE FROM sqlite_sequence WHERE name='players'")

    insert_sql = """
        INSERT INTO players
          (mlbamid, name, dob, position, franchise, eligible,
           first, last, bats, throws, dob_month, dob_day, dob_year, mlb_org,
           fg_30, fg_fv, mlb_30, mlb_fv, fg100, mlb100)
        VALUES
          (:mlbamid, :name, :dob, :position, :franchise, :eligible,
           :first, :last, :bats, :throws, :dob_month, :dob_day, :dob_year, :mlb_org,
           :fg_30, :fg_fv, :mlb_30, :mlb_fv, :fg100, :mlb100)
    """
    inserted = 0
    seen_mlbamids: set[int] = set()
    with csv_path.open(newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        for row in reader:
            parsed = parse_player_row(row)
            if not parsed:
                continue
            mlbamid = parsed["mlbamid"]
            if mlbamid and mlbamid in seen_mlbamids:
                # Prefer first occurrence; duplicate IDs would violate the app's unique index anyway.
                continue
            if mlbamid:
                seen_mlbamids.add(mlbamid)
            cur.execute(insert_sql, parsed)
            inserted += 1
    return inserted


def clear_active_draft_state(conn: sqlite3.Connection, current_year: int) -> None:
    cur = conn.cursor()
    cur.execute("DELETE FROM draft_queue")
    cur.execute("DELETE FROM pick_overrides")
    cur.execute("UPDATE draft_order SET player_id=NULL, drafted_at=NULL")
    cur.execute("DELETE FROM app_meta WHERE key IN ('last_on_clock_pick_id', 'last_on_clock_pick_label')")
    cur.execute("""
        INSERT INTO app_meta(key, value) VALUES('current_draft_year', ?)
        ON CONFLICT(key) DO UPDATE SET value=excluded.value
    """, (str(current_year),))


def import_draft_order_csv(conn: sqlite3.Connection, path: Path) -> int:
    cur = conn.cursor()
    cur.execute("DELETE FROM draft_order")
    cur.execute("DELETE FROM sqlite_sequence WHERE name='draft_order'")
    imported = 0
    with path.open(newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        fieldset = {str(x).strip().lower() for x in (reader.fieldnames or [])}
        for row in reader:
            if "round/pick" in fieldset:
                rnd, pick_sort, label = parse_round_pick_token(csv_value(row, "Round/Pick"))
                team = normalize_team(csv_value(row, "Owner", "Slot", "Team"))
            else:
                rnd = int(csv_value(row, "Round"))
                pick_sort = int(csv_value(row, "Pick"))
                label = csv_value(row, "Label") or f"{rnd}.{pick_sort:02d}"
                team = normalize_team(csv_value(row, "Team", "Owner", "Slot"))
            if not team:
                continue
            cur.execute(
                "INSERT INTO draft_order(round, pick, team, label) VALUES(?,?,?,?)",
                (rnd, pick_sort, team, label),
            )
            imported += 1
    return imported


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", required=True, type=Path, help="draft.db to update, or source DB if --out is used")
    ap.add_argument("--csv", required=True, type=Path, help="New draft-pool CSV, e.g. 'With MLB FA.csv'")
    ap.add_argument("--out", type=Path, help="Optional output DB path. If omitted, updates --db in place")
    ap.add_argument("--archive-year", type=int, default=2025, help="Year label for the completed draft being archived")
    ap.add_argument("--current-year", type=int, default=2026, help="Year label for the now-active draft")
    ap.add_argument("--replace-existing-archive", action="store_true", help="Overwrite archive rows for --archive-year if they already exist")
    ap.add_argument("--draft-order-csv", type=Path, help="Optional new current-year draft order CSV to replace active draft_order")
    ap.add_argument("--no-file-backup", action="store_true", help="Do not create a .bak timestamp copy when updating in place")
    args = ap.parse_args()

    if not args.db.exists():
        raise SystemExit(f"DB not found: {args.db}")
    if not args.csv.exists():
        raise SystemExit(f"CSV not found: {args.csv}")
    if args.draft_order_csv and not args.draft_order_csv.exists():
        raise SystemExit(f"Draft order CSV not found: {args.draft_order_csv}")

    target = args.out or args.db
    if args.out:
        shutil.copy2(args.db, target)
    elif not args.no_file_backup:
        backup = args.db.with_suffix(args.db.suffix + f".bak_{datetime.now().strftime('%Y%m%d_%H%M%S')}")
        shutil.copy2(args.db, backup)
        print(f"Backup written: {backup}")

    conn = sqlite3.connect(target)
    conn.row_factory = sqlite3.Row
    try:
        ensure_core_schema(conn)
        ensure_archive_schema(conn)
        old_players = conn.execute("SELECT COUNT(*) FROM players").fetchone()[0]
        old_drafted = conn.execute("SELECT COUNT(*) FROM draft_order WHERE player_id IS NOT NULL").fetchone()[0]
        old_order = conn.execute("SELECT COUNT(*) FROM draft_order").fetchone()[0]

        picks_archived, players_archived, archive_written = archive_active_draft(
            conn,
            archive_year=args.archive_year,
            replace_existing=args.replace_existing_archive,
        )

        clear_active_draft_state(conn, current_year=args.current_year)
        if args.draft_order_csv:
            active_order_rows = import_draft_order_csv(conn, args.draft_order_csv)
        else:
            active_order_rows = old_order

        inserted = replace_player_pool(conn, args.csv)
        conn.commit()

        new_players = conn.execute("SELECT COUNT(*) FROM players").fetchone()[0]
        available = conn.execute("SELECT COUNT(*) FROM players WHERE COALESCE(franchise,'')='' AND COALESCE(eligible,1)=1").fetchone()[0]
        active_drafted = conn.execute("SELECT COUNT(*) FROM draft_order WHERE player_id IS NOT NULL").fetchone()[0]
        active_queue = conn.execute("SELECT COUNT(*) FROM draft_queue").fetchone()[0]
        archive_pick_total = conn.execute("SELECT COUNT(*) FROM draft_pick_archive WHERE draft_year=?", (args.archive_year,)).fetchone()[0]
        archive_pool_total = conn.execute("SELECT COUNT(*) FROM draft_player_pool_archive WHERE draft_year=?", (args.archive_year,)).fetchone()[0]
    finally:
        conn.close()

    print(f"Updated DB: {target}")
    print(f"Archived year: {args.archive_year} ({'written' if archive_written else 'already existed / unchanged'})")
    print(f"Old active players: {old_players}")
    print(f"Old completed picks in active draft_order: {old_drafted}")
    print(f"Archived picks now stored: {archive_pick_total} (this run: {picks_archived})")
    print(f"Archived player-pool rows now stored: {archive_pool_total} (this run: {players_archived})")
    print(f"Current active draft year set to: {args.current_year}")
    print(f"Active draft_order rows: {active_order_rows}")
    print(f"Active drafted rows after reset: {active_drafted}")
    print(f"Active draft_queue rows after reset: {active_queue}")
    print(f"New active players: {new_players} (inserted from CSV: {inserted})")
    print(f"New active available/eligible players: {available}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
