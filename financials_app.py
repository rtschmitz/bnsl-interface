from __future__ import annotations

from pathlib import Path
from datetime import datetime, timezone
import sqlite3
from typing import Any, Dict, List

from flask import Blueprint, current_app, jsonify, render_template_string, request

from ui_skin import BNSL_GAME_CSS

SORTABLE_TABLES_ASSETS = r"""
<style>
  table[data-sortable="true"] th.bnsl-sortable-header {
    cursor: pointer;
    user-select: none;
    white-space: nowrap;
  }
  table[data-sortable="true"] th.bnsl-sortable-header:hover {
    filter: brightness(1.18);
  }
  table[data-sortable="true"] th.bnsl-sortable-header:focus {
    outline: 2px solid rgba(140,170,255,.55);
    outline-offset: -2px;
  }
  .bnsl-sort-arrow {
    opacity: 0.78;
    margin-left: 6px;
    font-size: 11px;
  }
  /* "Sort by" control, shown only while a table is stacked as cards (header row hidden). */
  .bnsl-sortbar { display: none; align-items: center; gap: 8px; margin: 0 0 10px; }
  .bnsl-sortbar:has(+ .table-wrap table.bnsl-stacked) { display: flex; }
  .bnsl-sortbar > span { flex: 0 0 auto; font-size: 13px; opacity: .8; white-space: nowrap; }
  .bnsl-sortbar select { flex: 1 1 auto; width: auto !important; min-width: 0; }
  .bnsl-sortbar button { flex: 0 0 auto; width: auto !important; white-space: nowrap; }
</style>
<script>
(function () {
  const DISABLED_HEADER_NAMES = new Set(["action", "actions", "reorder", "controls"]);

  function cellText(row, colIndex) {
    const cell = row.cells[colIndex];
    if (!cell) return "";
    return (cell.getAttribute("data-sort") || cell.textContent || "").trim();
  }

  function valueForSort(text) {
    const raw = String(text || "").trim();
    if (!raw || raw === "—" || raw === "-") return { empty: true, type: "text", value: "" };

    const maybeDate = raw.match(/^\d{4}-\d{2}-\d{2}/) ? Date.parse(raw) : NaN;
    if (Number.isFinite(maybeDate)) return { empty: false, type: "number", value: maybeDate };

    let compact = raw
      .replace(/[,$£€]/g, "")
      .replace(/\s+/g, "")
      .trim();

    let multiplier = 1;
    if (/m$/i.test(compact)) {
      multiplier = 1000000;
      compact = compact.slice(0, -1);
    } else if (/k$/i.test(compact)) {
      multiplier = 1000;
      compact = compact.slice(0, -1);
    } else if (/%$/.test(compact)) {
      compact = compact.slice(0, -1);
    }

    let neg = false;
    const paren = compact.match(/^\((.*)\)$/);
    if (paren) {
      neg = true;
      compact = paren[1];
    }

    if (/^[+-]?\d+(\.\d+)?$/.test(compact)) {
      let num = Number(compact) * multiplier;
      if (neg) num = -num;
      if (Number.isFinite(num)) return { empty: false, type: "number", value: num };
    }

    return { empty: false, type: "text", value: raw.toLocaleLowerCase() };
  }

  function compareSortValues(a, b, dir) {
    if (a.value.empty && !b.value.empty) return 1;
    if (!a.value.empty && b.value.empty) return -1;
    if (a.value.empty && b.value.empty) return a.index - b.index;

    let cmp = 0;
    if (a.value.type === "number" && b.value.type === "number") {
      cmp = a.value.value - b.value.value;
    } else {
      cmp = String(a.value.value).localeCompare(String(b.value.value), undefined, {
        numeric: true,
        sensitivity: "base"
      });
    }

    if (cmp === 0) return a.index - b.index;
    return dir === "desc" ? -cmp : cmp;
  }

  function clearIndicators(table) {
    table.querySelectorAll("th.bnsl-sortable-header").forEach(th => {
      th.setAttribute("aria-sort", "none");
      const arrow = th.querySelector(".bnsl-sort-arrow");
      if (arrow) arrow.remove();
    });
  }

  function markIndicator(table, th, dir) {
    clearIndicators(table);
    th.setAttribute("aria-sort", dir === "asc" ? "ascending" : "descending");
    const arrow = document.createElement("span");
    arrow.className = "bnsl-sort-arrow";
    arrow.textContent = dir === "asc" ? "▲" : "▼";
    th.appendChild(arrow);
    if (table.bnslSyncSortBar) table.bnslSyncSortBar();
  }

  function sortTable(table, colIndex, th, toggle, forcedDir) {
    const tbody = table.tBodies && table.tBodies[0];
    if (!tbody) return;

    let dir = "asc";
    if (forcedDir) {
      dir = forcedDir;
    } else if (toggle && table.dataset.sortCol === String(colIndex)) {
      dir = table.dataset.sortDir === "asc" ? "desc" : "asc";
    } else if (!toggle && table.dataset.sortDir) {
      dir = table.dataset.sortDir;
    }

    table.dataset.bnslSorting = "1";
    table.dataset.bnslIgnoreMutation = "1";
    const rows = Array.from(tbody.rows).map((row, index) => ({
      row,
      index,
      value: valueForSort(cellText(row, colIndex))
    }));
    rows.sort((a, b) => compareSortValues(a, b, dir));
    rows.forEach(item => tbody.appendChild(item.row));
    table.dataset.sortCol = String(colIndex);
    table.dataset.sortDir = dir;
    table.dataset.bnslSorting = "0";

    if (th) markIndicator(table, th, dir);
  }

  function remoteSort(table, colIndex, th, toggle, forcedDir) {
    const dir = forcedDir || (table.dataset.sortCol === String(colIndex) && table.dataset.sortDir === "asc" ? "desc" : "asc");
    table.dataset.sortCol = String(colIndex);
    table.dataset.sortDir = dir;
    markIndicator(table, th, dir);
    table.dispatchEvent(new CustomEvent("bnsl:sort", { detail: { key: th.dataset.sortKey || "", dir } }));
  }

  // Stacked cards hide the header row, so offer the same sorts as a dropdown.
  function addSortBar(table, headerRow, remote) {
    const columns = Array.from(headerRow.cells)
      .map((th, colIndex) => ({ th, colIndex, label: (th.textContent || "").replace(/[\u25B2\u25BC]/g, "").trim() }))
      .filter(c => c.th.classList.contains("bnsl-sortable-header") && c.label);
    if (columns.length < 2) return;
    const bar = document.createElement("div");
    bar.className = "bnsl-sortbar";
    const caption = document.createElement("span");
    caption.textContent = "Sort by";
    const select = document.createElement("select");
    select.setAttribute("aria-label", "Sort by");
    select.innerHTML = '<option value="" disabled selected>Choose a column</option>' +
      columns.map(c => '<option value="' + c.colIndex + '"></option>').join("");
    columns.forEach((c, i) => { select.options[i + 1].textContent = c.label; });
    const dirButton = document.createElement("button");
    dirButton.type = "button";
    dirButton.className = "btn";
    let barDir = "asc";
    const apply = () => {
      const col = columns.find(c => String(c.colIndex) === select.value);
      if (col) (remote ? remoteSort : sortTable)(table, col.colIndex, col.th, false, barDir);
    };
    const showDir = () => {
      dirButton.textContent = barDir === "asc" ? "▲ Asc" : "▼ Desc";
      dirButton.setAttribute("aria-label", barDir === "asc" ? "Ascending" : "Descending");
    };
    // Called after every sort (header click or this bar) to mirror the table.
    table.bnslSyncSortBar = () => {
      if (table.dataset.sortCol) select.value = table.dataset.sortCol;
      barDir = table.dataset.sortDir || barDir;
      showDir();
    };
    select.addEventListener("change", apply);
    dirButton.addEventListener("click", () => { barDir = barDir === "asc" ? "desc" : "asc"; showDir(); apply(); });
    table.bnslSyncSortBar();
    bar.append(caption, select, dirButton);
    const anchor = table.closest(".table-wrap") || table;
    anchor.parentNode.insertBefore(bar, anchor);
  }

  function initSortableTable(table) {
    if (!table || table.dataset.bnslSortInit === "1") return;
    const headerRow = table.tHead && table.tHead.rows.length ? table.tHead.rows[0] : null;
    if (!headerRow) return;
    // Paginated tables sort on the server, across every page: the page listens
    // for "bnsl:sort" and reloads page 1 with the column's data-sort-key.
    const remote = table.dataset.sortRemote === "true";

    Array.from(headerRow.cells).forEach((th, colIndex) => {
      const label = (th.textContent || "").trim().toLocaleLowerCase();
      if (th.dataset.noSort === "true" || th.dataset.sortDisabled === "true" || DISABLED_HEADER_NAMES.has(label)) return;

      th.classList.add("bnsl-sortable-header");
      th.setAttribute("role", "button");
      th.setAttribute("tabindex", "0");
      th.setAttribute("aria-sort", "none");
      const activate = () => (remote ? remoteSort : sortTable)(table, colIndex, th, true);
      th.addEventListener("click", activate);
      th.addEventListener("keydown", (ev) => {
        if (ev.key === "Enter" || ev.key === " ") {
          ev.preventDefault();
          activate();
        }
      });
    });

    addSortBar(table, headerRow, remote);

    const tbody = table.tBodies && table.tBodies[0];
    if (!remote && tbody && "MutationObserver" in window) {
      let queued = false;
      const observer = new MutationObserver(() => {
        if (table.dataset.bnslIgnoreMutation === "1") {
          table.dataset.bnslIgnoreMutation = "0";
          return;
        }
        if (table.dataset.bnslSorting === "1") return;
        if (!table.dataset.sortCol) return;
        if (queued) return;
        queued = true;
        window.requestAnimationFrame(() => {
          queued = false;
          const colIndex = Number(table.dataset.sortCol);
          const th = headerRow.cells[colIndex];
          if (th) sortTable(table, colIndex, th, false);
        });
      });
      observer.observe(tbody, { childList: true });
    }

    table.dataset.bnslSortInit = "1";
  }

  function initAllSortableTables() {
    document.querySelectorAll('table[data-sortable="true"]').forEach(initSortableTable);
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", initAllSortableTables);
  } else {
    initAllSortableTables();
  }
  window.BNSLSortableTables = { initAll: initAllSortableTables };
})();
</script>
"""

from bnsl_paths import db_path

financials_bp = Blueprint("financials", __name__)


def canonical_team_abbr(team: str | None) -> str:
    """Use WAS as the single app-facing code for Washington."""
    code = (team or "").strip().upper()
    return "WAS" if code == "WSH" else code

TEAM_FINANCIALS: Dict[str, Dict[str, Any]] = {
    "ARI": {"team_name": "Arizona Diamondbacks", "revenue": 154_009_000, "hard_cap": 177_053_000},
    "ATL": {"team_name": "Atlanta Braves", "revenue": 150_246_000, "hard_cap": 172_694_000},
    "BAL": {"team_name": "Baltimore Orioles", "revenue": 132_968_000, "hard_cap": 155_433_000},
    "BOS": {"team_name": "Boston Red Sox", "revenue": 166_977_000, "hard_cap": 192_014_000},
    "CHC": {"team_name": "Chicago Cubs", "revenue": 157_707_000, "hard_cap": 182_510_000},
    "CHW": {"team_name": "Chicago White Sox", "revenue": 152_294_000, "hard_cap": 176_589_000},
    "CIN": {"team_name": "Cincinnati Reds", "revenue": 130_034_000, "hard_cap": 152_710_000},
    "CLE": {"team_name": "Cleveland Guardians", "revenue": 150_921_000, "hard_cap": 173_799_000},
    "COL": {"team_name": "Colorado Rockies", "revenue": 168_188_000, "hard_cap": 193_330_000},
    "DET": {"team_name": "Detroit Tigers", "revenue": 177_492_000, "hard_cap": 203_469_000},
    "HOU": {"team_name": "Houston Astros", "revenue": 156_495_000, "hard_cap": 180_036_000},
    "KC": {"team_name": "Kansas City Royals", "revenue": 159_383_000, "hard_cap": 182_527_000},
    "LAA": {"team_name": "Los Angeles Angels", "revenue": 157_049_000, "hard_cap": 179_403_000},
    "LAD": {"team_name": "Los Angeles Dodgers", "revenue": 121_206_000, "hard_cap": 144_507_000},
    "MIA": {"team_name": "Miami Marlins", "revenue": 176_064_000, "hard_cap": 202_897_000},
    "MIL": {"team_name": "Milwaukee Brewers", "revenue": 137_502_000, "hard_cap": 158_660_000},
    "MIN": {"team_name": "Minnesota Twins", "revenue": 164_220_000, "hard_cap": 186_833_000},
    "NYM": {"team_name": "New York Mets", "revenue": 158_265_000, "hard_cap": 181_632_000},
    "NYY": {"team_name": "New York Yankees", "revenue": 166_831_000, "hard_cap": 191_824_000},
    "OAK": {"team_name": "Oakland Athletics", "revenue": 163_970_000, "hard_cap": 189_106_000},
    "PHI": {"team_name": "Philadelphia Phillies", "revenue": 148_779_000, "hard_cap": 172_352_000},
    "PIT": {"team_name": "Pittsburgh Pirates", "revenue": 144_847_000, "hard_cap": 167_049_000},
    "SD": {"team_name": "San Diego Padres", "revenue": 144_951_000, "hard_cap": 168_353_000},
    "SF": {"team_name": "San Francisco Giants", "revenue": 160_599_000, "hard_cap": 184_668_000},
    "SEA": {"team_name": "Seattle Mariners", "revenue": 147_691_000, "hard_cap": 169_528_000},
    "STL": {"team_name": "St. Louis Cardinals", "revenue": 143_815_000, "hard_cap": 165_110_000},
    "TB": {"team_name": "Tampa Bay Rays", "revenue": 138_430_000, "hard_cap": 159_805_000},
    "TEX": {"team_name": "Texas Rangers", "revenue": 127_445_000, "hard_cap": 148_725_000},
    "TOR": {"team_name": "Toronto Blue Jays", "revenue": 147_043_000, "hard_cap": 169_541_000},
    "WAS": {"team_name": "Washington Nationals", "revenue": 147_924_000, "hard_cap": 169_704_000},
}


from season_config import SEASON_DATA, SEASON, ROLLED_OVER
if ROLLED_OVER:
    TEAM_FINANCIALS = SEASON_DATA["financials"]


def get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(current_app.config["ROSTER_DB_PATH"])
    conn.row_factory = sqlite3.Row
    return conn


def get_payments_db_path() -> Path:
    configured = current_app.config.get("DRAFT_STOCK_DB_PATH")
    if configured:
        return Path(configured)
    return db_path("draft_stock.db")


def get_payments_conn() -> sqlite3.Connection:
    path = get_payments_db_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    init_payments_schema(conn)
    return conn


def init_payments_schema(conn: sqlite3.Connection) -> None:
    conn.execute("""
        CREATE TABLE IF NOT EXISTS finance_payments (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            source_type TEXT NOT NULL,
            source_id INTEGER,
            created_at TEXT NOT NULL,
            effective_date TEXT NOT NULL,
            payer_team_abbr TEXT NOT NULL,
            receiver_team_abbr TEXT NOT NULL,
            amount REAL NOT NULL,
            description TEXT,
            status TEXT NOT NULL DEFAULT 'posted',
            UNIQUE(source_type, source_id, payer_team_abbr, receiver_team_abbr, amount, description) ON CONFLICT IGNORE
        )
    """)
    conn.execute("CREATE INDEX IF NOT EXISTS idx_finance_payments_teams ON finance_payments(payer_team_abbr, receiver_team_abbr, status)")
    # Payments owed in a future season (e.g. multi-year retained salary). They do not
    # count until season_rollover.py posts them into finance_payments for their season.
    conn.execute("""
        CREATE TABLE IF NOT EXISTS scheduled_payments (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            season INTEGER NOT NULL,
            source_type TEXT NOT NULL,
            payer_team_abbr TEXT NOT NULL,
            receiver_team_abbr TEXT NOT NULL,
            amount REAL NOT NULL,
            description TEXT,
            created_at TEXT NOT NULL
        )
    """)
    conn.commit()


def record_finance_payment(
    source_type: str,
    source_id: int | None,
    payer_team_abbr: str,
    receiver_team_abbr: str,
    amount: float,
    description: str,
    effective_date: str | None = None,
) -> None:
    """Post a one-way financial payment into the shared finance_payments table."""
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    effective = effective_date or now[:10]
    conn = get_payments_conn()
    conn.execute("""
        INSERT OR IGNORE INTO finance_payments(
            source_type, source_id, created_at, effective_date,
            payer_team_abbr, receiver_team_abbr, amount, description, status
        ) VALUES (?,?,?,?,?,?,?,?, 'posted')
    """, (
        source_type,
        source_id,
        now,
        effective,
        canonical_team_abbr(payer_team_abbr),
        canonical_team_abbr(receiver_team_abbr),
        float(amount or 0.0),
        description,
    ))
    conn.commit()
    conn.close()


def _has_column(conn: sqlite3.Connection, table: str, column: str) -> bool:
    cur = conn.cursor()
    cur.execute(f"PRAGMA table_info({table})")
    return column in {row[1] for row in cur.fetchall()}


def money(value: Any) -> str:
    try:
        v = float(value)
        return f"-${abs(v):,.0f}" if v < 0 else f"${v:,.0f}"
    except Exception:
        return "$0"


def signed_money(value: Any) -> str:
    try:
        v = float(value)
        prefix = "+" if v > 0 else ""
        return f"{prefix}${v:,.0f}" if v >= 0 else f"-${abs(v):,.0f}"
    except Exception:
        return "$0"


def schedule_finance_payment(
    season: int,
    source_type: str,
    payer_team_abbr: str,
    receiver_team_abbr: str,
    amount: float,
    description: str,
) -> None:
    """Record a payment owed in a future season; the rollover to that season posts it."""
    if int(season) <= SEASON:
        raise ValueError(f"Season {season} is not in the future; post it with record_finance_payment")
    conn = get_payments_conn()
    conn.execute("""
        INSERT INTO scheduled_payments(season, source_type, payer_team_abbr, receiver_team_abbr, amount, description, created_at)
        VALUES (?,?,?,?,?,?,?)
    """, (int(season), source_type, canonical_team_abbr(payer_team_abbr), canonical_team_abbr(receiver_team_abbr),
          float(amount), description, datetime.now(timezone.utc).isoformat(timespec="seconds")))
    conn.commit()
    conn.close()


def list_scheduled_payments() -> list[dict[str, Any]]:
    try:
        conn = get_payments_conn()
    except Exception:
        return []
    rows = [dict(r) for r in conn.execute(
        "SELECT * FROM scheduled_payments WHERE season > ? ORDER BY season, payer_team_abbr, id", (SEASON,))]
    conn.close()
    return rows


def payment_sums_by_team() -> dict[str, float]:
    """Positive values mean money received; negative values mean money paid."""
    try:
        conn = get_payments_conn()
    except Exception:
        return {}
    cur = conn.cursor()
    sums = {code: 0.0 for code in TEAM_FINANCIALS}
    cur.execute("""
        SELECT payer_team_abbr, receiver_team_abbr, COALESCE(SUM(amount), 0) AS amount
        FROM finance_payments
        WHERE status='posted'
        GROUP BY payer_team_abbr, receiver_team_abbr
    """)
    for r in cur.fetchall():
        amount = float(r["amount"] or 0.0)
        payer = canonical_team_abbr(r["payer_team_abbr"])
        receiver = canonical_team_abbr(r["receiver_team_abbr"])
        if payer in sums:
            sums[payer] -= amount
        if receiver in sums:
            sums[receiver] += amount
    conn.close()
    return sums


def list_payments(team: str | None = None) -> list[dict[str, Any]]:
    try:
        conn = get_payments_conn()
    except Exception:
        return []
    params: list[Any] = []
    where = "WHERE status='posted'"
    if team:
        team_code = canonical_team_abbr(team)
        aliases = [team_code]
        if team_code == "WAS":
            aliases.append("WSH")
        placeholders = ",".join("?" for _ in aliases)
        where += f" AND (payer_team_abbr IN ({placeholders}) OR receiver_team_abbr IN ({placeholders}))"
        params.extend(aliases + aliases)
    cur = conn.cursor()
    cur.execute(
        f"""
        SELECT *
        FROM finance_payments
        {where}
        ORDER BY effective_date DESC, created_at DESC, id DESC
        LIMIT 500
        """,
        params,
    )
    rows = [dict(r) for r in cur.fetchall()]
    conn.close()
    return rows


def compute_financial_rows(team: str | None = None) -> List[Dict[str, Any]]:
    """
    Compute live financials from roster.db.

    Expenses are defined as:
      salaries for every player with roster_status='Active'
      + salaries for A/X/FA players with roster_status in ('40-man', 'Reserve')

    Payments are posted finance_payment rows. A received payment is positive;
    a payment made is negative. Payments are added to surplus and cap space.
    """
    conn = get_conn()
    cur = conn.cursor()
    payments_by_team = payment_sums_by_team()

    rows: List[Dict[str, Any]] = []
    codes = [canonical_team_abbr(team)] if team else sorted(TEAM_FINANCIALS.keys())

    # One grouped query for every team (was one query per team).
    cur.execute("""
            SELECT
                franchise,
                COALESCE(SUM(CASE WHEN roster_status = 'Active' THEN 1 ELSE 0 END), 0) AS active_count,
                COALESCE(SUM(CASE WHEN roster_status IN ('Active', '40-man') THEN 1 ELSE 0 END), 0) AS forty_count,
                COUNT(*) AS total_count,
                COALESCE(SUM(
                    CASE
                        WHEN roster_status = 'Active'
                             OR (
                                roster_status IN ('40-man', 'Reserve')
                                AND UPPER(COALESCE(contract_type, '')) IN ('A', 'X', 'FA')
                             )
                        THEN COALESCE(salary, 0)
                        ELSE 0
                    END
                    * CASE WHEN ? AND UPPER(COALESCE(contract_type, '')) IN ('FA', 'X')
                                AND COALESCE(CAST(contract_expires AS INTEGER), 0) < ?
                           THEN 0 ELSE 1 END
                ), 0) AS expenses
            FROM roster_players
            GROUP BY franchise
        """, (int(ROLLED_OVER), SEASON))
    by_team = {row["franchise"]: row for row in cur.fetchall()}
    empty = {"active_count": 0, "forty_count": 0, "total_count": 0, "expenses": 0.0}
    for code in codes:
        meta = TEAM_FINANCIALS.get(code)
        if not meta:
            continue
        r = by_team.get(code, empty)

        revenue = float(meta["revenue"])
        hard_cap = float(meta["hard_cap"])
        expenses = float(r["expenses"] or 0.0)
        payments = float(payments_by_team.get(code, 0.0))
        surplus = revenue - expenses + payments
        cap_space = hard_cap - expenses + payments

        rows.append({
            "team_name": meta["team_name"],
            "abbr": code,
            "active": int(r["active_count"] or 0),
            "forty": int(r["forty_count"] or 0),
            "total": int(r["total_count"] or 0),
            "revenue": revenue,
            "expenses": expenses,
            "payments": payments,
            "surplus": surplus,
            "hard_cap": hard_cap,
            "cap_space": cap_space,
        })

    conn.close()
    return rows


def get_cap_space_by_team(team: str) -> float | None:
    rows = compute_financial_rows(team)
    if not rows:
        return None
    return float(rows[0]["cap_space"])


@financials_bp.get("/api/summary")
def api_financial_summary():
    return jsonify({"teams": compute_financial_rows()})


@financials_bp.get("/api/payments")
def api_payments():
    team = canonical_team_abbr(request.args.get("team")) or None
    return jsonify({"payments": list_payments(team)})


@financials_bp.get("/api/cap_space/<team>")
def api_cap_space(team: str):
    rows = compute_financial_rows(team)
    if not rows:
        return ("Unknown team", 404)
    row = rows[0]
    return jsonify({
        "team": row["abbr"],
        "expenses": row["expenses"],
        "payments": row["payments"],
        "hard_cap": row["hard_cap"],
        "cap_space": row["cap_space"],
    })


FINANCIALS_HTML = f"""
<!doctype html>
<html>
<head>
  <base href="/financials/">
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>{SEASON} Financials</title>
  {BNSL_GAME_CSS}
  {SORTABLE_TABLES_ASSETS}
  <style>
    .wrap {{ max-width: 1450px; margin: 0 auto; padding: 18px; }}
    table {{ width: 100%; border-collapse: collapse; }}
    th, td {{ padding: 8px 10px; border-bottom: 1px solid rgba(255,255,255,.08); }}
    th {{ text-align: left; position: sticky; top: 0; }}
    td.num, th.num {{ text-align: right; white-space: nowrap; }}
    .muted {{ opacity: .75; margin: 4px 0 14px; }}
    .tabbar {{ display:flex; gap:10px; flex-wrap:wrap; margin: 12px 0 16px; }}
    .subtab {{ border-radius: 999px; padding: 9px 12px; border: 1px solid rgba(140,170,255,.22); background: rgba(255,255,255,.06); color: inherit; text-decoration:none; }}
    .subtab.active {{ border-color: rgba(46,242,255,.55); box-shadow: 0 0 0 3px rgba(46,242,255,.10); }}
    .positive {{ color: var(--good); }}
    .negative {{ color: var(--warn); }}
  </style>
</head>
<body>
  <div class="wrap">
    {f"<p>Opening payroll includes pending options at full salary. FA/X contracts without a {SEASON} expiry or later remain excluded until completed.</p>" if ROLLED_OVER else ""}
    <h1>{SEASON} Financials</h1>
    <p class="muted">Expenses = Active salaries + A/X/FA salaries on 40-man or Reserve. R-contract players only count while Active. Payments are added to net balance and cap space.</p>

    <div class="tabbar">
      <a class="subtab {{% if view == 'summary' %}}active{{% endif %}}" href="/financials/">Summary</a>
      <a class="subtab {{% if view == 'payments' %}}active{{% endif %}}" href="/financials/?view=payments">Payments</a>
    </div>

    {{% if view == 'payments' %}}
      <table data-sortable="true">
        <thead>
          <tr>
            <th>Date</th>
            <th>Payer</th>
            <th>Receiver</th>
            <th class="num">Amount</th>
            <th>Description</th>
            <th>Source</th>
          </tr>
        </thead>
        <tbody>
          {{% for p in payments %}}
          <tr>
            <td>{{{{ p.effective_date }}}}</td>
            <td>{{{{ p.payer_team_abbr }}}}</td>
            <td>{{{{ p.receiver_team_abbr }}}}</td>
            <td class="num">{{{{ money(p.amount) }}}}</td>
            <td>{{{{ p.description or '' }}}}</td>
            <td>{{{{ p.source_type }}}} #{{{{ p.source_id or '' }}}}</td>
          </tr>
          {{% endfor %}}
          {{% if not payments %}}
          <tr><td colspan="6" class="muted">No posted payments yet.</td></tr>
          {{% endif %}}
        </tbody>
      </table>
      <h2>Scheduled future payments</h2>
      <p class="muted">Owed in later seasons. They count toward a team's finances from the start of that season.</p>
      <table data-sortable="true">
        <thead><tr><th>Season</th><th>Payer</th><th>Receiver</th><th class="num">Amount</th><th>Description</th></tr></thead>
        <tbody>
          {{% for p in scheduled %}}
          <tr>
            <td>{{{{ p.season }}}}</td>
            <td>{{{{ p.payer_team_abbr }}}}</td>
            <td>{{{{ p.receiver_team_abbr }}}}</td>
            <td class="num">{{{{ money(p.amount) }}}}</td>
            <td>{{{{ p.description or '' }}}}</td>
          </tr>
          {{% endfor %}}
          {{% if not scheduled %}}
          <tr><td colspan="5" class="muted">No scheduled payments.</td></tr>
          {{% endif %}}
        </tbody>
      </table>
    {{% else %}}
      <table data-sortable="true">
        <thead>
          <tr>
            <th>Team Name</th>
            <th>Abbr</th>
            <th class="num">Active</th>
            <th class="num">40</th>
            <th class="num">Total</th>
            <th class="num">Revenue</th>
            <th class="num">Expenses</th>
            <th class="num">Payments</th>
            <th class="num">Net Balance</th>
            <th class="num">Hard Cap</th>
            <th class="num">Cap Space</th>
          </tr>
        </thead>
        <tbody>
          {{% for row in rows %}}
          <tr>
            <td>{{{{ row.team_name }}}}</td>
            <td>{{{{ row.abbr }}}}</td>
            <td class="num">{{{{ row.active }}}}</td>
            <td class="num">{{{{ row.forty }}}}</td>
            <td class="num">{{{{ row.total }}}}</td>
            <td class="num">{{{{ money(row.revenue) }}}}</td>
            <td class="num">{{{{ money(row.expenses) }}}}</td>
            <td class="num {{% if row.payments > 0 %}}positive{{% elif row.payments < 0 %}}negative{{% endif %}}">{{{{ signed_money(row.payments) }}}}</td>
            <td class="num">{{{{ money(row.surplus) }}}}</td>
            <td class="num">{{{{ money(row.hard_cap) }}}}</td>
            <td class="num">{{{{ money(row.cap_space) }}}}</td>
          </tr>
          {{% endfor %}}
        </tbody>
      </table>
    {{% endif %}}
  </div>
</body>
</html>
"""


@financials_bp.get("/")
def financials_index():
    view = (request.args.get("view") or "summary").strip().lower()
    if view not in {"summary", "payments"}:
        view = "summary"
    return render_template_string(
        FINANCIALS_HTML,
        view=view,
        rows=compute_financial_rows(),
        payments=list_payments(),
        scheduled=list_scheduled_payments(),
        money=money,
        signed_money=signed_money,
    )
