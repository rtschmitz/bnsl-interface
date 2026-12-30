# Site review: performance and design (Dec 2026)

Work is on the `site-perf-design` branch; nothing here is deployed yet.
Measurements used a copy of production data (11,045 roster rows, 7,962 FA rows,
5,844 cached headshots) and Render's own numbers where noted.

## Performance

### What was slow, and why

| Where | Live site (Render) | Cause |
| --- | --- | --- |
| FA player list (every FA page view, filter, page change) | 2.9–3.0 s | One new DB connection + query per player (~5,000) to find each current high bid |
| Roster list, no team filter (the default) | 1.1–1.7 s | Python work on all 11,045 rows, then 50 kept; 275,000 slow field lookups |
| Any large list while others use the site | ~10 s for 10 at once | Python's sqlite3 releases/re-takes the GIL per row read; one 75 ms read took 1.4 s next to one busy thread |
| FA headshots | ~15–21 KB each, re-checked every view | 213 px originals shown at 34 px; `Cache-Control: no-cache` |
| Trades / Pick Stock page views | DB rewritten every view | Pick-ownership tables deleted and rebuilt even when nothing changed |
| Financials | 0.1–0.18 s | 30 payroll queries (one per team) |

### What changed (branch `site-perf-design`)

- `read_cache.py`: large reads (roster list, FA list, draft and Rule V pools, pick
  stock) are kept in memory and reloaded only when the database file changes
  (modification time, size and SQLite's own change counter, so no stale data).
- FA list: one query for all current bids. Roster list: only the requested page is
  fully computed. Name sorting moved out of SQL callbacks.
- Pick-stock rebuild skipped when `trades.txt` and accepted proposals are unchanged.
- Financials: one grouped query.
- Headshots: 72 px WebP thumbnails (21 KB → ~1 KB; FA page images 300 KB → 14 KB),
  30-day browser caching, correct image types. Adds `Pillow` to requirements.
- Phones: off-screen stacked cards are skipped until scrolled to.
- `app.py` no longer turns on Flask's debugger by default.

All API responses were compared with the previous commit on production data and
are identical; the test suite passes.

| Same load, before → after | |
| --- | --- |
| FA list, one request (local) | 444 ms → 50 ms |
| Roster list, one request (local) | 360 ms → ~100 ms uncached, ~8 ms cached |
| 10 roster requests at once | 10.1 s → 0.10 s |
| 60 mixed requests, 10 at once | 15.4 s → 0.9 s |

### Needs you: production server

The live site runs Flask's built-in development server in **debug mode**
(`python3 app.py`). Besides being slower, debug mode can show an interactive
debugger on errors and runs a second file-watching process (~55 MB of the
512 MB plan). Change Render's **Start Command** (Settings → Build & Deploy) to:

```
gunicorn --threads 8 --timeout 120 "app:create_app()"
```

Render already sets `GUNICORN_CMD_ARGS=--preload --access-logfile - --bind=0.0.0.0:10000`
and `WEB_CONCURRENCY=1`, so this runs one worker with 8 threads (tested locally with
those exact settings). Keep one worker: the plan has 512 MB and half a CPU, and the
in-memory caches are per process.

### Further ideas, not done

1. Draft Pick Stock (1,080 rows) is rendered in full on both the Trades page and the
   Pick Stock page (~12,000 page elements). Default it to the logged-in team or one year.
2. Rule V shows all ~930 eligible players at once; a page size like the roster's would
   make phones snappier on draft day.
3. The shared stylesheet/script (~17 KB) is inlined in every page; serving it as a
   cached static file would save a little on each view (Cloudflare already compresses it).

## Design

### Assessment of the current look

- A neon esports style (glow gradients, animated background, scanlines, gaming font)
  that competes with the data and lowers contrast.
- Nearly every control is the same rounded pill, so the main action on a screen
  (Bid, Accept LTC) looks like Login or Export CSV.
- Inconsistent page headers; Free Agency has a separate theme and layout.
- Low density in places (FA rows ~114 px tall); on phones the nav takes three rows.

### Options (live, chosen per browser)

Visitors pick a look with the Style picker (bottom-right corner on desktop, a footer
line on phones) or `?theme=frontoffice|clubhouse|boxscore|current`; the choice is
remembered per browser. Until one is chosen, desktops and tablets get the current
neon look and phones get Front Office (dark). In Clubhouse or Front Office a
Dark/Light button at the end of the nav bar switches between the two.

- **Front Office**: professional dark; slate surfaces, one blue accent.
- **Clubhouse**: light; white cards, navy menu band (recommended).
- **Box Score**: newspaper sports page; paper, serif headings, ruled tables.

All three share: clear primary/secondary/danger buttons, a quiet nav, aligned
numbers, no animated background, and on phones a one-line "current page · Menu"
nav and filters two per row. Every page was checked at 1440–360 px with no
sideways scrolling in any theme.

Small fixes that apply to every look: FA row actions on one line with Bid as the
primary action (rows ~114 → ~74 px), dates no longer wrap, the Financials note no
longer shows a literal `{SEASON}`, and negative money prints as `-$1,509,258`.

### Later

Once the league settles on favourites, drop the unused looks (and possibly the
picker), and optionally move Free Agency onto the shared stylesheet so it gets the
shared nav.
