# Season rollover

Run once a year, after the season ends, to move the live data directory to the
next season. The season is selected by `season.json` in the data directory,
never by the calendar date. A directory without it is the original 2026
deployment.

## What it does

`season_rollover.py` works in place on the live data directory:

1. **Backs up** every database (plus `season.json`, `inputs/trades.txt` and
   `generated/hometown_discounts.db`) to
   `backups/pre_rollover_<old>_to_<new>_<timestamp>/`.
2. **Builds** the next season from that backup in a staging directory
   (`season_build.py`) and checks it against the workbook: every player's team,
   status and salary, and revenue, hard cap, payroll, surplus and cap space for
   all 30 teams. Any mismatch stops the run before anything live is touched.
3. **Computes** the completed season's final financials.
4. **Checks** that nothing wrote to the live databases during the build. If
   something did, the run stops (stop the app and rerun).
5. **Archives** the completed season read-only under `archives/<old>/`, then
   **installs** the new databases, starts an empty `inputs/trades.txt`, and writes
   `season.json` last. The report is saved as `rollover-<old>-to-<new>-report.json`.

### What carries over, what resets

| Database | Next season |
| --- | --- |
| `roster.db` | Rebuilt from the workbook (IDs, teams, statuses, contracts, salaries, service, options, external IDs including `ootp_id`). Players outside the workbook stay as unrostered free agents. Ratings and draft metadata carry over by MLBAM ID or name+DOB. Waivers are cleared. Roster lock state is kept. |
| `fa.db` | New FA pool from the roster. Bids and watchlists are cleared. FA lock state is kept. |
| `draft.db` | The completed draft is appended to `draft_pick_archive` (so `/draft/archive` shows every year). Pool, order, queues and overrides are cleared. Team queue preferences are kept. `current_draft_year` becomes the new season. |
| `rulev.db` | Order, selections, queues and overrides are cleared. Team preferences are kept. |
| `draft_stock.db` | Pick ownership for future years becomes `season_pick_baseline`. Trades, proposals, payments and pick movements are cleared. New trades (from `trades.txt` or the site) are replayed on top of the baseline. A third future year is added automatically. |
| `admin.db` | Empty log. |
| `generated/hometown_discounts.db` | Moved to the archive. It was built from last year's stats, so rebuild it with `build_hometown_discounts.py` (defaults to the completed season) once new stats are available. Until then, "Assign HTD" matches nobody. |

Season values come from the workbook and are stored in `season.json`: team
revenue/hard cap, minimum salaries (`R` = rookie / Rule V minimum, `FA` = 1-year
FA minimum) and LTC offers. The legacy CSV/OOTP bootstraps are disabled once a
data directory has been rolled over.

## OOTP IDs

The admin **Generate OOTP import** runs `bnsl_ootp_roster_import.py` with
`--use-id-map ootp27/bns_ootp_id_map.csv`. In that mode the importer ignores
`roster_players.ootp_id` and applies whatever OOTP ID the map gives for each live
BNSL `id`, with no identity check. The workbook can change BNSL IDs (in 2027 it
set `id` = `ootp_id` for its 3,100 verified players), so the rollover
regenerates the map (`ootp_id_map.py`) after installing:

- **Map contents:** `bns_id` is the live `id` and `ootp_id` is `roster_players.ootp_id`.
  Rostered players not yet in OOTP (e.g. new draftees) get a placeholder row
  (`PENDING_OOTP_ID`, blank `ootp_id`). The importer ignores these rows and
  reports the players as `NO_ID_MAP`; it doesn't touch them. Never use a
  made-up number: the importer trusts the map without an identity check. Once a
  player exists in OOTP, set `roster_players.ootp_id` and regenerate the map.
- **Verification:** each row is checked against `ootp27/mlb_rosters.csv`. If an
  OOTP ID belongs to a different person there (name and DOB disagree), the row is
  written with `match_success=0` and the importer skips it.
- **Review list:** `ootp27/ootp_id_review.csv` lists those rows, plus rostered
  players with no OOTP ID and any exact name+DOB candidates from the export.
  Candidates are suggestions only and are never written to the map.
- **Old map:** the previous map is kept in the backup and in `archives/<old>/`.

Before importing into OOTP, put the newest OOTP roster export at
`ootp27/mlb_rosters.csv` and re-run the check:

```bash
venv/bin/python ootp_id_map.py --data-dir ~/bnsldata
```

The importer's contract year defaults to the data directory's season.

## History pages

`/history/` (also in the top navigation bar and on the home page) lists every
archived season. Each one has Draft, Rule V, Free Agency (signings and full bid
log), Trades, Waivers, Payments, Final Financials, Final Rosters and the Admin
Log (admin login required). Every table can be filtered by team, searched and
downloaded as CSV. The pages read only the read-only files in
`archives/<year>/`, so they keep working when the live apps change. Each
rollover adds a season automatically. Past drafts also remain at
`/draft/archive`.

## Running it

Stop the app and any scheduled jobs. Then, from the repository:

```bash
venv/bin/python season_rollover.py --data-dir ~/bnsldata \
  --workbook BNSL_2026-27_Migration_v1_4.xlsx \
  --arbitration BNSL_2027_Arb_v4.xlsx
```

On Render use `--data-dir /data`. Add `--dry-run` to back up, build and validate
without installing, then inspect `.rollover_staging_<new>_*/migration-report.json`.
`--arbitration` is optional. It needs an `LTC Offers` sheet (header row 8)
keyed by BNSL ID.

The script refuses to run twice for the same season, refuses if the workbook's
`old_season` does not match the data directory, and refuses while SQLite
journal/WAL files are present.

**Rollback:** stop the app, copy the backup's `*.db` files back into the data
directory (`trades.txt` into `inputs/`, `hometown_discounts.db` into
`generated/`, `bns_ootp_id_map.csv` into `ootp27/`), restore `season.json` from the backup (or delete it if the backup
has none), and remove `archives/<old>/`.

## Not covered by the rollover

These inputs aren't in the workbooks, so load or set them separately:

- **New draft pool and order.** Until a draft order is loaded, current-year
  picks trade as pick stock only. When loading the order, use the current pick
  ownership from `/draft/pick-stock`.
- **Rule V.** The 3-round order is seeded automatically from the reverse of
  `finishing_order`. Set the start with `"rulev_start": "YYYY-MM-DDTHH:MM:SS"`
  (Eastern) in `season.json`.
- **Draft start time.** Set `BNSL_DRAFT_START`.
- **Qualifying-offer value.** Set `qo_aav_m` in `season.json`. The default is
  22.773.
- **Hometown discounts.** See the table above.
- **Waiver priority.** The rollover derives `finishing_order` in `season.json`
  from the workbook: playoff round reached, then wins, with ties broken
  randomly. Waiver priority and the Rule V order are its reverse. Edit it there
  if the league's order differs. Set off-season waiver run dates in Admin: a
  custom date applies to everyone waived more than 48 hours before it.
- **Multi-year payments** (e.g. retained salary): post the current season's
  amount as a payment and schedule later seasons with
  `financials_app.schedule_finance_payment`. The rollover posts each season's
  scheduled payments when it starts. They're listed on Financials → Payments.
- **Ratings.** After the OOTP IDs are verified, load the new season's ratings by
  OOTP ID with `inject_ratings_by_ootp_id.py --ratings <OOTP all-ratings export(s)>`
  (add `--dry-run` first). It updates a player only when the export row has the
  same DOB and last name, which avoids the same-name mix-ups of name matching.

## Tests

```bash
venv/bin/python -m unittest discover -s tests -v
```

The tests build a synthetic 2026 data directory, roll it over in place with the
real workbooks, and check that:

- the archive and backup match the source, and history access controls work
- every workbook player and team financial line is correct
- pick ownership survives, and new trades replay on top of it
- current-year pick trades work before a draft order exists
- LTC offers and contract-action confirmations work
- a second run is refused and changes nothing

No test sends notifications.
