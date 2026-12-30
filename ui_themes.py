"""Optional visual themes for the BNSL interface (preview).

Each theme is scoped to html[data-theme="..."] and layered over the existing
skin. The default is the current (neon) look on desktop and Front Office (dark)
on phones. Visitors choose a look with
the Style picker (bottom-right corner on desktop, page footer on phones) or
?theme=<name>, remembered in the browser. In Clubhouse or Front Office the
Dark/Light button in the nav bar switches between those two.
Pages with their own stylesheet (free agency) include this too.
"""

THEMES = {
    "current": "Current (neon)",
    "clubhouse": "Clubhouse (light)",
    "frontoffice": "Front Office (dark)",
    "boxscore": "Box Score (paper)",
}

# Shared structure for every new theme: calm background, clear button
# hierarchy, compact controls, tabular numbers. Colours come from variables.
_BASE = r"""
html[data-theme]:not([data-theme="current"]) body{
  background: var(--t-bg) !important;
  color: var(--t-text) !important;
  font-family: var(--t-font) !important;
  font-size: 15px;
  -webkit-font-smoothing: antialiased;
}
html[data-theme]:not([data-theme="current"]) body::before,
html[data-theme]:not([data-theme="current"]) body::after{ display:none !important; animation:none !important; }
html[data-theme]:not([data-theme="current"]){
  --bg0: var(--t-bg); --bg1: var(--t-bg);
  --panel: var(--t-surface); --panel2: var(--t-surface2);
  --stroke: var(--t-border); --stroke2: var(--t-border);
  --text: var(--t-text); --muted: var(--t-muted);
  --accent: var(--t-accent); --accent2: var(--t-accent);
  --good: var(--t-good); --warn: var(--t-bad); --gold: var(--t-warn);
  --shadow: var(--t-shadow); --shadow2: var(--t-shadow);
  --r12: 8px; --r16: 10px; --r20: 12px;
  color-scheme: var(--t-scheme);
}

/* Headings and page header */
html[data-theme]:not([data-theme="current"]) h1,
html[data-theme]:not([data-theme="current"]) h2,
html[data-theme]:not([data-theme="current"]) .brand h1,
html[data-theme]:not([data-theme="current"]) .home-card strong,
html[data-theme]:not([data-theme="current"]) .hist-card strong,
html[data-theme]:not([data-theme="current"]) .cal-month{
  font-family: var(--t-head-font) !important;
  color: var(--t-heading);
  letter-spacing: var(--t-head-spacing);
  text-transform: none;
}
html[data-theme]:not([data-theme="current"]) .brand h1{ font-size: 26px; font-weight: 750; }
html[data-theme]:not([data-theme="current"]) h1{ font-size: 24px; }
html[data-theme]:not([data-theme="current"]) h2{ font-size: 18px; font-weight: 700; }
html[data-theme]:not([data-theme="current"]) .brand{ margin: 6px 0 14px; align-items:center; }
html[data-theme]:not([data-theme="current"]) .brand .sub,
html[data-theme]:not([data-theme="current"]) .muted,
html[data-theme]:not([data-theme="current"]) .subtle{ color: var(--t-muted) !important; opacity:1; }
html[data-theme]:not([data-theme="current"]) a{ color: var(--t-link); }

/* Surfaces */
html[data-theme]:not([data-theme="current"]) .panel,
html[data-theme]:not([data-theme="current"]) .panel-lite,
html[data-theme]:not([data-theme="current"]) .home-card,
html[data-theme]:not([data-theme="current"]) .hist-card,
html[data-theme]:not([data-theme="current"]) .cal-event,
html[data-theme]:not([data-theme="current"]) .card{
  background: var(--t-surface) !important;
  border: 1px solid var(--t-border) !important;
  border-radius: var(--t-radius) !important;
  box-shadow: var(--t-shadow) !important;
  backdrop-filter: none !important; -webkit-backdrop-filter: none !important;
  color: var(--t-text);
}
html[data-theme]:not([data-theme="current"]) .home-card:hover,
html[data-theme]:not([data-theme="current"]) .hist-card:hover{ border-color: var(--t-accent) !important; transform:none; }
html[data-theme]:not([data-theme="current"]) .home-card .go{ color: var(--t-link); }
html[data-theme]:not([data-theme="current"]) .home-card span,
html[data-theme]:not([data-theme="current"]) .hist-card span{ color: var(--t-muted); }
html[data-theme]:not([data-theme="current"]) .cal-event.next{ border-color: var(--t-accent) !important; box-shadow: inset 3px 0 0 var(--t-accent) !important; }
html[data-theme]:not([data-theme="current"]) .cal-note{ color: var(--t-warn); border-color: var(--t-border); background: var(--t-surface2); }

/* Labels / pills: quiet containers, not buttons */
html[data-theme]:not([data-theme="current"]) .pill{
  background: transparent !important;
  border: 1px solid var(--t-border) !important;
  box-shadow: none !important;
  border-radius: 8px;
  padding: 6px 10px;
  color: var(--t-text);
}
html[data-theme]:not([data-theme="current"]) .badge,
html[data-theme]:not([data-theme="current"]) .chip{
  background: var(--t-surface2) !important;
  border: 1px solid var(--t-border) !important;
  color: var(--t-muted) !important;
  border-radius: 6px; font-weight: 600; letter-spacing: .3px;
}

/* Buttons: one clear primary, quiet secondary, outlined danger */
html[data-theme]:not([data-theme="current"]) button,
html[data-theme]:not([data-theme="current"]) .btn,
html[data-theme]:not([data-theme="current"]) .tab,
html[data-theme]:not([data-theme="current"]) .subtab{
  background: var(--t-btn) !important;
  color: var(--t-btn-text) !important;
  border: 1px solid var(--t-btn-border) !important;
  border-radius: 8px !important;
  box-shadow: none !important;
  min-height: 34px; padding: 6px 12px; font-size: 14px; font-weight: 600;
  transform: none !important;
  font-family: var(--t-font) !important;
}
html[data-theme]:not([data-theme="current"]) button:hover,
html[data-theme]:not([data-theme="current"]) .btn:hover,
html[data-theme]:not([data-theme="current"]) .tab:hover,
html[data-theme]:not([data-theme="current"]) .subtab:hover{ border-color: var(--t-accent) !important; }
html[data-theme]:not([data-theme="current"]) .btn.primary,
html[data-theme]:not([data-theme="current"]) button.primary,
html[data-theme]:not([data-theme="current"]) .tab.active,
html[data-theme]:not([data-theme="current"]) .subtab.active,
html[data-theme]:not([data-theme="current"]) .tabrow a.active{
  background: var(--t-primary) !important;
  border-color: var(--t-primary) !important;
  color: var(--t-primary-text) !important;
}
html[data-theme]:not([data-theme="current"]) .btn.danger,
html[data-theme]:not([data-theme="current"]) button.danger,
html[data-theme]:not([data-theme="current"]) .btn.mini.danger{
  background: transparent !important;
  border-color: var(--t-bad) !important;
  color: var(--t-bad) !important;
}
html[data-theme]:not([data-theme="current"]) .btn.good,
html[data-theme]:not([data-theme="current"]) button.good{
  background: var(--t-good) !important; border-color: var(--t-good) !important; color: #fff !important;
}
html[data-theme]:not([data-theme="current"]) button[disabled],
html[data-theme]:not([data-theme="current"]) .btn[disabled]{ opacity: .45; }
html[data-theme]:not([data-theme="current"]) .btn.mini,
html[data-theme]:not([data-theme="current"]) .mini{ min-height: 28px; padding: 3px 10px; font-size: 12.5px; border-radius: 6px !important; }

/* Inputs */
html[data-theme]:not([data-theme="current"]) input[type="text"],
html[data-theme]:not([data-theme="current"]) input[type="search"],
html[data-theme]:not([data-theme="current"]) input[type="email"],
html[data-theme]:not([data-theme="current"]) input[type="number"],
html[data-theme]:not([data-theme="current"]) input[type="password"],
html[data-theme]:not([data-theme="current"]) input[type="date"],
html[data-theme]:not([data-theme="current"]) input[type="time"],
html[data-theme]:not([data-theme="current"]) input:not([type]),
html[data-theme]:not([data-theme="current"]) select,
html[data-theme]:not([data-theme="current"]) textarea{
  background: var(--t-input) !important;
  color: var(--t-text) !important;
  border: 1px solid var(--t-border-strong) !important;
  border-radius: 8px !important;
  box-shadow: none !important;
  min-height: 34px; padding: 6px 10px; font-size: 14px;
  font-family: var(--t-font) !important;
}
html[data-theme]:not([data-theme="current"]) input:focus,
html[data-theme]:not([data-theme="current"]) select:focus,
html[data-theme]:not([data-theme="current"]) textarea:focus{
  border-color: var(--t-accent) !important;
  box-shadow: 0 0 0 3px var(--t-focus) !important; outline:none;
}
html[data-theme]:not([data-theme="current"]) input::placeholder{ color: var(--t-muted); opacity:.8; }
html[data-theme]:not([data-theme="current"]) input[type="checkbox"]{ accent-color: var(--t-accent); }

/* Navigation: a quiet tab bar */
html[data-theme]:not([data-theme="current"]) .bnsl-global-nav{
  background: var(--t-nav-bg) !important;
  border: 1px solid var(--t-nav-border) !important;
  border-radius: var(--t-radius) !important;
  box-shadow: none !important;
  gap: 2px; padding: 4px;
}
html[data-theme]:not([data-theme="current"]) .bnsl-global-nav a{
  background: transparent !important;
  border: 1px solid transparent !important;
  color: var(--t-nav-text) !important;
  border-radius: 7px !important;
  min-height: 32px; padding: 5px 11px; font-size: 13.5px; font-weight: 600;
}
html[data-theme]:not([data-theme="current"]) .bnsl-global-nav a:hover{ background: var(--t-nav-hover) !important; }
html[data-theme]:not([data-theme="current"]) .bnsl-global-nav a.active{
  background: var(--t-nav-active-bg) !important;
  color: var(--t-nav-active-text) !important;
}

/* Tables */
html[data-theme]:not([data-theme="current"]) .table-wrap{
  background: var(--t-surface) !important;
  border: 1px solid var(--t-border) !important;
  border-radius: var(--t-radius) !important;
  box-shadow: none !important;
}
html[data-theme]:not([data-theme="current"]) table{ font-variant-numeric: tabular-nums; font-feature-settings: "tnum" 1, "calt" 0; }
html[data-theme]:not([data-theme="current"]) thead th,
html[data-theme]:not([data-theme="current"]) th{
  background: var(--t-th-bg) !important;
  color: var(--t-th-text) !important;
  border-bottom: var(--t-th-rule) !important;
  font-size: 11.5px; font-weight: 700; letter-spacing: .5px;
  padding: 9px 10px;
  font-family: var(--t-th-font) !important;
}
html[data-theme]:not([data-theme="current"]) tbody td,
html[data-theme]:not([data-theme="current"]) td{
  border-bottom: 1px solid var(--t-row-rule) !important;
  padding: 9px 10px;
  color: var(--t-text);
}
html[data-theme]:not([data-theme="current"]) tbody tr,
html[data-theme]:not([data-theme="current"]) tr.row-hover{ background: transparent !important; }
html[data-theme]:not([data-theme="current"]) tbody tr:nth-child(even){ background: var(--t-zebra) !important; }
html[data-theme]:not([data-theme="current"]) tbody tr:hover{ background: var(--t-row-hover) !important; }
html[data-theme]:not([data-theme="current"]) table.bnsl-stacked tr{
  background: var(--t-surface) !important;
  border: 1px solid var(--t-border) !important;
  border-radius: 10px;
}
html[data-theme]:not([data-theme="current"]) .positive{ color: var(--t-good) !important; }
html[data-theme]:not([data-theme="current"]) .negative{ color: var(--t-bad) !important; }
html[data-theme]:not([data-theme="current"]) .decision{ color: var(--t-warn) !important; }
html[data-theme]:not([data-theme="current"]) .danger:not(button):not(.btn){ color: var(--t-bad) !important; }
html[data-theme]:not([data-theme="current"]) .green{ color: var(--t-good) !important; }
html[data-theme]:not([data-theme="current"]) .pimg{ box-shadow:none !important; border-color: var(--t-border) !important; border-radius: 50% !important; background: var(--t-surface2); }
html[data-theme]:not([data-theme="current"]) hr.sep{ border-top-color: var(--t-border); }

/* Phones: a one-line nav (current page + Menu) and two filters per row */
.bnsl-nav-toggle{ display:none; }  /* only the new themes show it, on phones */

/* Style picker: bottom-right corner on desktop, a footer line on phones */
#bnsl-theme-picker{
  position:fixed; right:12px; bottom:12px; z-index:50;
  display:flex; gap:6px; align-items:center;
  font:600 12px Inter, system-ui, sans-serif; color:#fff;
  background:rgba(20,24,32,.88); padding:6px 8px; border-radius:8px;
  box-shadow:0 4px 14px rgba(0,0,0,.25);
}
#bnsl-theme-picker select{
  font:600 12px Inter, system-ui, sans-serif; min-height:0 !important; width:auto !important;
  padding:2px 4px !important; border-radius:5px !important;
  background:#fff !important; color:#111 !important; border:0 !important; box-shadow:none !important;
}
body{ padding-bottom: 48px; }
@media (max-width: 700px){
  body{ padding-bottom: 0; }
  #bnsl-theme-picker{
    position:static; justify-content:center; margin:18px auto 14px; width:max-content; max-width:100%;
    box-shadow:none; font-size:14px;
  }
  #bnsl-theme-picker select{ font-size:16px; padding:4px 6px !important; } /* 16px: no zoom-on-tap on iPhone */
}

/* Light/dark switch at the end of the nav bar */
.bnsl-mode{ display:none; }
html[data-theme]:not([data-theme="current"]) .bnsl-global-nav .bnsl-mode{
  display:inline-flex; align-items:center; gap:6px; margin-left:auto;
  background: transparent !important; border: 1px solid var(--t-nav-hover) !important;
  color: var(--t-nav-text) !important; box-shadow:none !important;
  min-height: 32px; padding: 5px 10px; border-radius: 7px;
  font: 600 13px var(--t-font) !important; cursor: pointer; flex: 0 0 auto; width:auto !important;
}
html[data-theme]:not([data-theme="current"]) .bnsl-global-nav .bnsl-mode:hover{ background: var(--t-nav-hover) !important; }
html[data-theme]:not([data-theme="current"]) .bnsl-global-nav .bnsl-mode svg,
html[data-theme]:not([data-theme="current"]) .brand .bnsl-mode svg{ width:15px; height:15px; }
html[data-theme]:not([data-theme="current"]) .brand .bnsl-mode{
  display:inline-flex; align-items:center; gap:6px; margin-left:auto; align-self:center;
  background: var(--t-btn) !important; border: 1px solid var(--t-btn-border) !important;
  color: var(--t-btn-text) !important; box-shadow:none !important;
  min-height: 32px; padding: 5px 10px; border-radius: 7px;
  font: 600 13px var(--t-font) !important; cursor: pointer; flex: 0 0 auto; width:auto !important;
}
@media (max-width: 700px){
  html[data-theme]:not([data-theme="current"]) .bnsl-nav-toggle{
    display:flex; flex:1 1 0 !important; width:auto !important; min-width:0; justify-content:space-between; align-items:center;
    background: transparent !important; border: 0 !important; color: var(--t-nav-text) !important;
    min-height: 36px; padding: 4px 8px; font-weight: 700;
  }
  html[data-theme]:not([data-theme="current"]) .bnsl-global-nav:not(.open) a{ display:none !important; }
  html[data-theme]:not([data-theme="current"]) .bnsl-global-nav.open a{ flex: 1 1 calc(33% - 4px) !important; }
  html[data-theme]:not([data-theme="current"]) .topbar > select,
  html[data-theme]:not([data-theme="current"]) .topbar > button,
  html[data-theme]:not([data-theme="current"]) .topbar > .btn,
  html[data-theme]:not([data-theme="current"]) .row > select,
  html[data-theme]:not([data-theme="current"]) .row > button,
  html[data-theme]:not([data-theme="current"]) .row > .btn,
  html[data-theme]:not([data-theme="current"]) .controls > select,
  html[data-theme]:not([data-theme="current"]) .controls > .btn{
    flex: 1 1 calc(50% - 6px) !important; width: auto !important; min-width: 0;
  }
  html[data-theme]:not([data-theme="current"]) .topbar > label,
  html[data-theme]:not([data-theme="current"]) .row > label{ flex: 1 1 calc(50% - 6px) !important; }
  html[data-theme]:not([data-theme="current"]) .brand h1{ font-size: 22px; }
  html[data-theme]:not([data-theme="current"]) .pagination-bar > .btn,
  html[data-theme]:not([data-theme="current"]) .pagination-bar > button{ width:auto !important; flex: 1 1 calc(50% - 6px) !important; }
  html[data-theme]:not([data-theme="current"]) .pagination-bar > .pill,
  html[data-theme]:not([data-theme="current"]) .pagination-bar > .page-summary{ flex: 1 1 100% !important; }
}
html[data-theme]:not([data-theme="current"]) table.bnsl-stacked td{ border-bottom: 0 !important; padding: 3px 0 !important; }

/* Dialogs (free-agency bid window) */
html[data-theme]:not([data-theme="current"]) dialog{
  background: var(--t-surface) !important; color: var(--t-text) !important;
  border: 1px solid var(--t-border) !important; border-radius: var(--t-radius) !important;
  box-shadow: 0 20px 50px rgba(0,0,0,.25) !important;
}
html[data-theme]:not([data-theme="current"]) dialog::backdrop{ background: rgba(10,14,20,.45); backdrop-filter:none; }
html[data-theme]:not([data-theme="current"]) .modal-head,
html[data-theme]:not([data-theme="current"]) .modal-foot{ background: var(--t-surface2) !important; border-color: var(--t-border) !important; color: var(--t-text) !important; }
html[data-theme]:not([data-theme="current"]) .kv,
html[data-theme]:not([data-theme="current"]) .field{ background: var(--t-surface2) !important; border-color: var(--t-border) !important; color: var(--t-text) !important; }
"""

_PALETTES = {
    "frontoffice": r"""
html[data-theme="frontoffice"]{
  --t-scheme: dark;
  --t-bg: #0d1117; --t-surface: #151b23; --t-surface2: #1c232d; --t-input: #0d1117;
  --t-border: #262f3b; --t-border-strong: #333e4c;
  --t-text: #e6edf3; --t-heading: #f0f6fc; --t-muted: #8d99a8; --t-link: #6ea8ff;
  --t-accent: #4c8dff; --t-focus: rgba(76,141,255,.25);
  --t-primary: #2f6fe4; --t-primary-text: #ffffff;
  --t-btn: #1f2732; --t-btn-text: #e6edf3; --t-btn-border: #333e4c;
  --t-good: #3fb950; --t-bad: #f26d6d; --t-warn: #e3b341;
  --t-shadow: none; --t-radius: 10px;
  --t-font: Inter, system-ui, -apple-system, "Segoe UI", Roboto, sans-serif;
  --t-head-font: Inter, system-ui, sans-serif; --t-head-spacing: -0.2px;
  --t-nav-bg: #151b23; --t-nav-border: #262f3b; --t-nav-text: #aeb9c6; --t-nav-hover: #1f2732;
  --t-nav-active-bg: #263248; --t-nav-active-text: #ffffff;
  --t-th-bg: #1a212b; --t-th-text: #8d99a8; --t-th-rule: 1px solid #333e4c; --t-th-font: Inter, sans-serif;
  --t-row-rule: #212a35; --t-zebra: rgba(255,255,255,.015); --t-row-hover: #1b2430;
}
""",
    "clubhouse": r"""
html[data-theme="clubhouse"]{
  --t-scheme: light;
  --t-bg: #eef1f5; --t-surface: #ffffff; --t-surface2: #f5f7fa; --t-input: #ffffff;
  --t-border: #dbe1e8; --t-border-strong: #c3ccd7;
  --t-text: #17212f; --t-heading: #0b2545; --t-muted: #5a687a; --t-link: #0b4f9c;
  --t-accent: #0b4f9c; --t-focus: rgba(11,79,156,.18);
  --t-primary: #0b4f9c; --t-primary-text: #ffffff;
  --t-btn: #ffffff; --t-btn-text: #0b2545; --t-btn-border: #c3ccd7;
  --t-good: #16794a; --t-bad: #c8102e; --t-warn: #a15c00;
  --t-shadow: 0 1px 2px rgba(16,24,40,.06), 0 1px 3px rgba(16,24,40,.06); --t-radius: 10px;
  --t-font: Inter, system-ui, -apple-system, "Segoe UI", Roboto, sans-serif;
  --t-head-font: Inter, system-ui, sans-serif; --t-head-spacing: -0.3px;
  --t-nav-bg: #0b2545; --t-nav-border: #0b2545; --t-nav-text: #c9d6e8; --t-nav-hover: rgba(255,255,255,.08);
  --t-nav-active-bg: #ffffff; --t-nav-active-text: #0b2545;
  --t-th-bg: #f5f7fa; --t-th-text: #4a5a6d; --t-th-rule: 1px solid #c3ccd7; --t-th-font: Inter, sans-serif;
  --t-row-rule: #e7ebf0; --t-zebra: #fafbfc; --t-row-hover: #eef4fb;
}
html[data-theme="clubhouse"] .brand h1{ color: #0b2545; }
""",
    "boxscore": r"""
html[data-theme="boxscore"]{
  --t-scheme: light;
  --t-bg: #f4f0e6; --t-surface: #fffcf5; --t-surface2: #f4f0e6; --t-input: #fffcf5;
  --t-border: #d6cdb9; --t-border-strong: #b9ad94;
  --t-text: #1f1c16; --t-heading: #14120d; --t-muted: #6a6253; --t-link: #1d5f3b;
  --t-accent: #1d5f3b; --t-focus: rgba(29,95,59,.18);
  --t-primary: #1d5f3b; --t-primary-text: #fffcf5;
  --t-btn: #fffcf5; --t-btn-text: #1f1c16; --t-btn-border: #b9ad94;
  --t-good: #1d6b3c; --t-bad: #a8261c; --t-warn: #8a5a00;
  --t-shadow: none; --t-radius: 4px;
  --t-font: Inter, system-ui, -apple-system, "Segoe UI", Roboto, sans-serif;
  --t-head-font: Georgia, "Iowan Old Style", "Times New Roman", serif; --t-head-spacing: 0;
  --t-nav-bg: transparent; --t-nav-border: transparent; --t-nav-text: #3d382d; --t-nav-hover: #ebe4d4;
  --t-nav-active-bg: #1f1c16; --t-nav-active-text: #fffcf5;
  --t-th-bg: #fffcf5; --t-th-text: #1f1c16; --t-th-rule: 2px solid #1f1c16; --t-th-font: Georgia, serif;
  --t-row-rule: #e4dccb; --t-zebra: transparent; --t-row-hover: #f6f0e1;
}
html[data-theme="boxscore"] .brand{ border-bottom: 3px double #1f1c16; padding-bottom: 8px; }
html[data-theme="boxscore"] .brand h1{ font-weight: 700; font-size: 30px; letter-spacing: .5px; text-transform: uppercase !important; }
html[data-theme="boxscore"] .bnsl-global-nav{ border-bottom: 1px solid #1f1c16 !important; border-radius: 0 !important; padding: 2px 0 6px !important; }
html[data-theme="boxscore"] thead th, html[data-theme="boxscore"] th{ text-transform: none !important; font-size: 13px !important; letter-spacing: 0 !important; font-style: italic; }
html[data-theme="boxscore"] .table-wrap{ border-left: none !important; border-right: none !important; border-radius: 0 !important; }
""",
}

_SCRIPT = r"""
<script>
(function () {
  var themes = %(names)s;
  var LIGHT = "clubhouse", DARK = "frontoffice";
  var q = new URLSearchParams(location.search).get("theme");
  var t = null;
  try {
    if (q && themes[q]) localStorage.setItem("bnslTheme", q);
    t = localStorage.getItem("bnslTheme");
  } catch (e) { t = q; }
  if (!t || !themes[t]) {
    // No choice made yet: dark on phones (touch + short side under 768px, either orientation), neon elsewhere.
    var phone = false;
    try { phone = matchMedia("(pointer: coarse)").matches && Math.min(screen.width, screen.height) < 768; } catch (e) {}
    t = phone ? DARK : "current";
  }
  var listeners = [];
  function apply(name) {
    t = name;
    if (name === "current") document.documentElement.removeAttribute("data-theme");
    else document.documentElement.setAttribute("data-theme", name);
  }
  function choose(name) {
    try { localStorage.setItem("bnslTheme", name); } catch (e) {}
    apply(name);
    listeners.forEach(function (f) { f(); });
    window.dispatchEvent(new Event("resize"));
  }
  apply(t);
  // Preview picker, bottom-right corner.
  function picker() {
    if (document.getElementById("bnsl-theme-picker")) return;
    var box = document.createElement("label");
    box.id = "bnsl-theme-picker";
    box.textContent = "Style ";
    var sel = document.createElement("select");
    sel.setAttribute("aria-label", "Site style");
    Object.keys(themes).forEach(function (k) {
      var o = document.createElement("option"); o.value = k; o.textContent = themes[k];
      if (t === k) o.selected = true; sel.appendChild(o);
    });
    sel.onchange = function () { choose(sel.value); };
    listeners.push(function () { sel.value = t; });
    box.appendChild(sel); document.body.appendChild(box);
  }
  // Phones: collapse the section nav to "current page + Menu" (only styled by the new themes).
  function navToggle() {
    var nav = document.querySelector("[data-bnsl-nav]");
    if (!nav || nav.querySelector(".bnsl-nav-toggle")) return;
    var active = nav.querySelector("a.active");
    var btn = document.createElement("button");
    btn.type = "button"; btn.className = "bnsl-nav-toggle";
    btn.setAttribute("aria-expanded", "false");
    btn.innerHTML = "<span>" + (active ? active.textContent : "BNSL") + "</span><span>Menu &#9662;</span>";
    btn.onclick = function () {
      var open = nav.classList.toggle("open");
      btn.setAttribute("aria-expanded", open ? "true" : "false");
    };
    nav.insertBefore(btn, nav.firstChild);
  }
  // Light/dark switch at the end of the nav bar.
  var MOON = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M21 12.8A9 9 0 1 1 11.2 3a7 7 0 0 0 9.8 9.8z"/></svg>';
  var SUN = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" aria-hidden="true"><circle cx="12" cy="12" r="4.5"/><path d="M12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4"/></svg>';
  function modeButton() {
    // Pages without the shared nav (free agency) get it in the page header.
    var nav = document.querySelector("[data-bnsl-nav]") || document.querySelector(".brand");
    if (!nav || nav.querySelector(".bnsl-mode")) return;
    var b = document.createElement("button");
    b.type = "button"; b.className = "bnsl-mode";
    function label() {
      var dark = t === DARK;
      b.innerHTML = (dark ? SUN : MOON) + "<span>" + (dark ? "Light" : "Dark") + "</span>";
      b.title = dark ? "Switch to light mode" : "Switch to dark mode";
      b.setAttribute("aria-label", b.title);
    }
    b.onclick = function () { choose(t === DARK ? LIGHT : DARK); };
    listeners.push(label); label();
    nav.appendChild(b);
  }
  function ready() { picker(); navToggle(); modeButton(); }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", ready); else ready();
})();
</script>
"""

import json as _json

BNSL_THEMES = (
    "<style>\n" + _BASE + "".join(_PALETTES.values()) + "</style>\n"
    + _SCRIPT % {"names": _json.dumps(THEMES)}
)
