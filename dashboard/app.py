import html
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

# Streamlit adds the script directory (dashboard/) to sys.path, not the project
# root. Insert the root explicitly so processing.* and serving.* are importable.
_project_root = str(Path(__file__).resolve().parent.parent)
if _project_root not in sys.path:
    sys.path.insert(0, _project_root)

import altair as alt
import pandas as pd
import pydeck
import requests
import streamlit as st
from streamlit_autorefresh import st_autorefresh

from processing.config import BRIDGE_PARQUET
from processing.transforms import next_hour_slot, spark_day_of_week

API_URL = os.environ.get("SUBWAY_PULSE_API_URL", "http://localhost:8000")
_NYC = ZoneInfo("America/New_York")

# ---------------------------------------------------------------------------
# Design tokens
# ---------------------------------------------------------------------------

ACCENT = "#4C8DFF"
SURFACE = "#131822"
BORDER = "#232B3A"
TEXT = "#E8ECF3"
MUTED = "#8B95A9"

# Official MTA line colors (used only for the line badges)
MTA_LINE_COLORS = {
    "A": "#0039A6", "C": "#0039A6", "E": "#0039A6",
    "B": "#FF6319", "D": "#FF6319", "F": "#FF6319", "M": "#FF6319",
    "G": "#6CBE45",
    "J": "#996633", "Z": "#996633",
    "L": "#A7A9AC",
    "N": "#FCCC0A", "Q": "#FCCC0A", "R": "#FCCC0A", "W": "#FCCC0A",
    "1": "#EE352E", "2": "#EE352E", "3": "#EE352E",
    "4": "#00933C", "5": "#00933C", "6": "#00933C",
    "7": "#B933AD",
    "S": "#808183",
}
# Lines with light backgrounds that need dark text
_LIGHT_BG_LINES = {"N", "Q", "R", "W", "L", "S"}

# Alert levels: display label, UI color, map RGBA, sort order
_LEVELS = {
    "SEVERE":      {"label": "Severe",      "color": "#EF4444", "rgba": [239, 68, 68, 235],   "order": 0},
    "MODERATE":    {"label": "Moderate",    "color": "#F59E0B", "rgba": [245, 158, 11, 220],  "order": 1},
    "NORMAL":      {"label": "Normal",      "color": "#2FB574", "rgba": [47, 181, 116, 190],  "order": 2},
    "NO_BASELINE": {"label": "No baseline", "color": "#7C8599", "rgba": [124, 133, 153, 150], "order": 3},
    "N/A":         {"label": "No data",     "color": "#4B5263", "rgba": [75, 82, 99, 110],    "order": 4},
}
_STATUS_FILTER_LABELS = {
    "Severe": "SEVERE", "Moderate": "MODERATE", "Normal": "NORMAL", "No baseline": "NO_BASELINE",
}
_VIEWS = ["Overview", "Stations", "Station detail"]

LOGO_SVG = (
    '<svg viewBox="0 0 64 64" width="30" height="30" xmlns="http://www.w3.org/2000/svg" aria-hidden="true">'
    '<defs><linearGradient id="spbg" x1="0" y1="0" x2="1" y2="1">'
    '<stop offset="0" stop-color="#2F6BFF"/><stop offset="1" stop-color="#0039A6"/></linearGradient></defs>'
    '<rect width="64" height="64" rx="15" fill="url(#spbg)"/>'
    '<rect x="15" y="9" width="34" height="39" rx="10" fill="#fff"/>'
    '<rect x="20" y="15" width="24" height="17" rx="5" fill="#0A2E7A"/>'
    '<path d="M22 24 H27 L30 18.5 L34 29 L36.5 24 H42" fill="none" stroke="#fff" stroke-width="2.4" '
    'stroke-linecap="round" stroke-linejoin="round"/>'
    '<circle cx="24.5" cy="40" r="3" fill="#FCCC0A"/><circle cx="39.5" cy="40" r="3" fill="#FCCC0A"/>'
    '<path d="M19 55 L24 48 M45 55 L40 48 M16 55 H48" stroke="#fff" stroke-opacity="0.75" '
    'stroke-width="2.4" stroke-linecap="round" fill="none"/></svg>'
)

def _page_icon():
    """Train and pulse icon for the browser tab; falls back to a built-in icon if the file is missing."""
    try:
        from PIL import Image
        return Image.open(Path(__file__).parent / "favicon.png")
    except Exception:
        return ":material/monitoring:"


st.set_page_config(
    page_title="Subway Pulse",
    page_icon=_page_icon(),
    layout="wide",
    initial_sidebar_state="collapsed",
)
st_autorefresh(interval=30_000, key="autorefresh")

st.markdown(
    f"""
<style>
:root {{
  --sp-surface: {SURFACE};
  --sp-border: {BORDER};
  --sp-text: {TEXT};
  --sp-muted: {MUTED};
  --sp-accent: {ACCENT};
  --sp-pad: 24px;
}}
html {{ font-size: 14.5px; }}
@media (max-width: 900px) {{ :root {{ --sp-pad: 14px; }} }}
[data-testid="stSidebar"], [data-testid="stSidebarCollapsedControl"],
[data-testid="stToolbar"], [data-testid="stDecoration"], header[data-testid="stHeader"] {{
  display: none !important;
}}
.stApp {{ background: #0B0E14; }}
.block-container, [data-testid="stMainBlockContainer"] {{
  max-width: 1680px; padding: 0 var(--sp-pad) 6px var(--sp-pad) !important;
}}
[data-testid="stAppViewContainer"] > .stMain {{ padding-top: 0 !important; }}

/* Take the style block and the autorefresh helper out of the layout flow so the top bar sits flush */
[data-testid="stElementContainer"]:has(style), [data-testid="stElementContainer"]:has(iframe[title*="autorefresh"]) {{
  position: absolute; width: 0; height: 0; overflow: hidden;
}}
/* Sticky top bar (the wrapper must stick, not the inner block, or it cannot leave its own box) */
[data-testid="stLayoutWrapper"]:has(> .st-key-topbar) {{
  position: sticky; top: 0; z-index: 990;
  margin: 0 calc(-1 * var(--sp-pad)) 14px calc(-1 * var(--sp-pad)); width: calc(100% + 2 * var(--sp-pad)) !important; max-width: none !important;
}}
.st-key-topbar {{
  background: rgba(11, 14, 20, 0.94);
  backdrop-filter: blur(10px);
  border-bottom: 1px solid var(--sp-border);
  padding: 7px var(--sp-pad);
}}
.st-key-topbar [data-testid="stHorizontalBlock"] {{ align-items: center; gap: 0.75rem; }}
.st-key-topbar [data-testid="stMarkdownContainer"], .st-key-topbar [data-testid="stMarkdownContainer"] p {{ margin: 0 !important; padding: 0 !important; }}
.st-key-topbar [data-testid="stElementContainer"] {{ display: flex; align-items: center; }}
.st-key-topbar [data-testid="stElementContainer"], .st-key-topbar [data-testid="stMarkdown"], .st-key-topbar [data-testid="stMarkdownContainer"] {{ width: 100%; }}
.sp-brand {{ display: flex; align-items: center; gap: 11px; white-space: nowrap; }}
.sp-brand-name {{ font-size: 15px; font-weight: 700; letter-spacing: -0.2px; color: var(--sp-text); line-height: 1.1; }}
.sp-brand-sub {{ font-size: 10.5px; color: var(--sp-muted); letter-spacing: 0.2px; }}

/* Top bar widgets */
.st-key-topbar [data-baseweb="input"], .st-key-topbar [data-baseweb="base-input"] {{
  background: #10141D !important; border-radius: 8px;
}}
.st-key-topbar button[kind="secondary"], .st-key-topbar [data-testid="stPopover"] > button,
.st-key-topbar [data-testid="stBaseButton-secondary"] {{
  background: #10141D; border: 1px solid var(--sp-border); border-radius: 8px;
  color: var(--sp-text); font-size: 12.5px; min-height: 32px; padding-top: 0; padding-bottom: 0;
}}
.st-key-topbar [data-testid="stPopover"] button p {{ white-space: nowrap; }}
.st-key-topbar button:hover {{ border-color: var(--sp-accent); color: #fff; }}
.st-key-topbar [data-testid="stButtonGroup"] button {{ min-height: 30px; font-size: 12.5px; padding: 0 10px; }}
.st-key-topbar [data-baseweb="input"] input {{ font-size: 12.5px; padding-top: 4px; padding-bottom: 4px; }}

/* Cards */
[data-testid="stVerticalBlockBorderWrapper"] {{ border-radius: 14px; }}
[data-testid="stVerticalBlockBorderWrapper"]:has(> div > [data-testid="stVerticalBlock"]) {{
  border-color: var(--sp-border);
}}
.sp-card-title {{
  font-size: 12px; font-weight: 600; color: var(--sp-muted);
  text-transform: uppercase; letter-spacing: 0.9px; margin: 2px 0 10px 0;
  display: flex; justify-content: space-between; align-items: center;
}}
.sp-card-title span.sp-sub {{ text-transform: none; letter-spacing: 0; font-weight: 400; font-size: 12px; }}
.sp-kpi {{
  background: var(--sp-surface); border: 1px solid var(--sp-border); border-radius: 14px;
  padding: 12px 15px;
}}
.sp-kpi-label {{
  display: flex; align-items: center; gap: 8px; font-size: 10.5px; font-weight: 600;
  color: var(--sp-muted); text-transform: uppercase; letter-spacing: 0.8px;
}}
.sp-dot {{ width: 8px; height: 8px; border-radius: 50%; display: inline-block; }}
.sp-kpi-value {{ font-size: 27px; font-weight: 700; color: var(--sp-text); margin-top: 6px; letter-spacing: -0.5px; line-height: 1.15; }}
.sp-kpi-sub {{ font-size: 12px; color: var(--sp-muted); margin-top: 2px; }}

/* Pills */
.sp-pill {{
  display: inline-flex; align-items: center; gap: 6px; padding: 3px 10px; border-radius: 999px;
  font-size: 12px; font-weight: 600; white-space: nowrap;
}}
.sp-live {{
  display: flex; justify-content: center; box-sizing: border-box; width: 100%; min-height: 32px;
  align-items: center; gap: 7px; padding: 0 12px; border-radius: 999px;
  font-size: 12px; font-weight: 600; white-space: nowrap; border: 1px solid;
}}
@keyframes sp-pulse {{ 0% {{ box-shadow: 0 0 0 0 rgba(47,181,116,.55); }} 70% {{ box-shadow: 0 0 0 7px rgba(47,181,116,0); }} 100% {{ box-shadow: 0 0 0 0 rgba(47,181,116,0); }} }}
.sp-live .sp-dot.pulse {{ animation: sp-pulse 2s infinite; }}

/* Alert banner */
.sp-banner {{
  display: flex; align-items: center; gap: 12px; padding: 12px 16px; margin-bottom: 16px;
  border-radius: 12px; border: 1px solid rgba(239,68,68,.45); background: rgba(239,68,68,.10);
  font-size: 14px; color: var(--sp-text);
}}
.sp-banner.warn {{ border-color: rgba(245,158,11,.45); background: rgba(245,158,11,.10); }}

/* Ranking list */
.sp-rank-row {{
  display: flex; align-items: center; gap: 12px; padding: 7px 2px;
  border-bottom: 1px solid var(--sp-border);
}}
.sp-rank-row:last-child {{ border-bottom: none; }}
.sp-rank-n {{ width: 18px; font-size: 12px; color: var(--sp-muted); font-variant-numeric: tabular-nums; }}
.sp-rank-main {{ flex: 1; min-width: 0; }}
.sp-rank-name {{ font-size: 13px; font-weight: 600; color: var(--sp-text); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }}
.sp-rank-lines {{ margin-top: 3px; }}
.sp-rank-score {{ text-align: right; min-width: 76px; }}
.sp-rank-score b {{ font-size: 14px; color: var(--sp-text); font-variant-numeric: tabular-nums; }}
.sp-bar {{ height: 4px; border-radius: 2px; background: #1E2533; margin-top: 5px; overflow: hidden; }}
.sp-bar > div {{ height: 100%; border-radius: 2px; }}
.sp-empty {{ color: var(--sp-muted); font-size: 13px; padding: 24px 0; text-align: center; }}
.sp-legend {{ display: flex; flex-wrap: wrap; gap: 18px; font-size: 12px; color: var(--sp-muted); margin-top: 8px; }}
.sp-legend span {{ display: inline-flex; align-items: center; gap: 6px; }}
.sp-detail-head {{
  display: flex; align-items: center; gap: 14px; flex-wrap: wrap; margin-bottom: 4px;
}}
.sp-detail-name {{ font-size: 22px; font-weight: 700; color: var(--sp-text); letter-spacing: -0.3px; }}
.sp-footer {{ color: var(--sp-muted); font-size: 11.5px; text-align: center; margin: 4px 0 0 0; padding: 0; line-height: 1.2; }}

/* KPI grid wraps to however many tiles fit */
.sp-grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(170px, 1fr)); gap: 14px; }}

/* Map fills the space left under the tiles, within sensible bounds */
:root {{ --sp-map-h: clamp(340px, calc(100vh - var(--sp-map-offset, 336px)), 840px); --sp-card-extra: 88px; }}
[data-testid="stDeckGlJsonChart"], [data-testid="stDeckGlJsonChart"] > div {{
  height: var(--sp-map-h) !important;
}}
/* The ranking card is always exactly as tall as the map card; its list scrolls if it needs more room */
.st-key-map_card, .st-key-rank_card {{ flex: 0 0 auto !important; height: calc(var(--sp-map-h) + var(--sp-card-extra)) !important; box-sizing: border-box; overflow: hidden; }}
.sp-rank-scroll {{ overflow-y: auto; max-height: calc(var(--sp-map-h) + var(--sp-card-extra) - 64px); padding-right: 4px; scrollbar-width: thin; scrollbar-color: #2A3345 transparent; }}

/* Narrower windows: let the top bar and the map/ranking row wrap instead of squeezing */
@media (max-width: 1200px) {{
  .st-key-topbar [data-testid="stHorizontalBlock"] {{ flex-wrap: wrap; row-gap: 8px; }}
  .st-key-topbar [data-testid="stColumn"] {{ min-width: 150px; flex: 1 1 auto; width: auto !important; }}
  .st-key-overview_row [data-testid="stHorizontalBlock"] {{ flex-wrap: wrap; }}
  .st-key-overview_row [data-testid="stColumn"] {{ min-width: 100% !important; flex: 1 1 100% !important; }}
}}
@media (max-width: 700px) {{
  .sp-brand-sub {{ display: none; }}
  .sp-kpi-value {{ font-size: 26px; }}
  [data-testid="stDeckGlJsonChart"], [data-testid="stDeckGlJsonChart"] > div {{ height: 380px !important; }}
}}

/* Tabs and metrics */
[data-testid="stTabs"] [role="tab"] {{ font-size: 13.5px; }}
[data-testid="stMetric"] {{
  background: var(--sp-surface); border: 1px solid var(--sp-border); border-radius: 12px; padding: 12px 16px;
}}
</style>
""",
    unsafe_allow_html=True,
)


# ---------------------------------------------------------------------------
# Rendering helpers
# ---------------------------------------------------------------------------

def _level_info(level) -> dict:
    return _LEVELS.get(level, _LEVELS["N/A"])


def _line_badge(line: str, size: int = 20) -> str:
    color = MTA_LINE_COLORS.get(line, "#555555")
    text_color = "#000000" if line in _LIGHT_BG_LINES else "#ffffff"
    return (
        f'<span style="display:inline-block;width:{size}px;height:{size}px;border-radius:50%;'
        f'background:{color};color:{text_color};text-align:center;line-height:{size}px;'
        f'font-size:{max(size - 9, 9)}px;font-weight:700;margin-right:3px;">{html.escape(line)}</span>'
    )


def _lines_html(routes_str) -> str:
    if pd.isna(routes_str):
        return "—"
    return "".join(_line_badge(r) for r in str(routes_str).split())


def _pill(level: str) -> str:
    info = _level_info(level)
    c = info["color"]
    return (
        f'<span class="sp-pill" style="color:{c};background:{c}1F;border:1px solid {c}55;">'
        f'<span class="sp-dot" style="background:{c};"></span>{info["label"]}</span>'
    )


def _kpi_card(label: str, value, color: str, sub: str = "") -> str:
    sub_html = f'<div class="sp-kpi-sub">{sub}</div>' if sub else ""
    return (
        f'<div class="sp-kpi"><div class="sp-kpi-label">'
        f'<span class="sp-dot" style="background:{color};"></span>{label}</div>'
        f'<div class="sp-kpi-value">{value}</div>{sub_html}</div>'
    )


def _card_title(title: str, sub: str = "") -> str:
    sub_html = f'<span class="sp-sub">{sub}</span>' if sub else ""
    return f'<div class="sp-card-title">{title}{sub_html}</div>'


def _relative_time(ts_str) -> str:
    if pd.isna(ts_str):
        return "—"
    try:
        ts = pd.to_datetime(ts_str, utc=True)
        delta = int((datetime.now(timezone.utc) - ts).total_seconds())
        if delta < 60:
            return f"{delta}s ago"
        if delta < 3600:
            return f"{delta // 60}m ago"
        return f"{delta // 3600}h ago"
    except Exception:
        return "—"


def _freshness_str(statuses_df: pd.DataFrame) -> tuple[str, bool]:
    """Returns (display_str, is_stale). Stale = last update > 90s ago."""
    if statuses_df.empty or "inserted_at" not in statuses_df.columns:
        return "—", True
    latest = pd.to_datetime(statuses_df["inserted_at"], utc=True).max()
    if pd.isna(latest):
        return "—", True
    delta = max(int((datetime.now(timezone.utc) - latest).total_seconds()), 0)
    is_stale = delta > 90
    if delta < 60:
        label = f"{delta}s ago"
    else:
        label = f"{delta // 60}m {delta % 60}s ago"
    return label, is_stale


def _crowding_label(score) -> str:
    """Translate the internal congestion score into a rider-friendly label."""
    if pd.isna(score):
        return "—"
    if score >= 0.50:
        return "Very Busy"
    if score >= 0.20:
        return "Busy"
    if score >= 0.05:
        return "Moderate"
    return "Quiet"


def _delay_label(secs) -> str:
    """Format delay seconds into a short human-readable string."""
    if secs is None or pd.isna(secs):
        return "—"
    s = float(secs)
    if s <= 30:
        return "On time"
    if s < 60:
        return "<1 min"
    m = s / 60
    if m < 10:
        return f"~{m:.0f} min"
    return f"{m:.0f} min"


# ---------------------------------------------------------------------------
# Cached loaders
# ---------------------------------------------------------------------------

def _merge_routes(series) -> str | None:
    tokens: set[str] = set()
    for val in series.dropna():
        tokens.update(str(val).split())
    return " ".join(sorted(tokens)) if tokens else None


@st.cache_data(ttl=3600)
def load_stations() -> pd.DataFrame:
    df = pd.read_parquet(
        BRIDGE_PARQUET,
        columns=["station_complex_id", "complex_name", "lat", "lon", "daytime_routes"],
    )
    # Aggregate all route tokens across every stop that shares a complex ID.
    # drop_duplicates would silently discard routes that only appear on some stops
    # (e.g. Atlantic Av-Barclays Ctr serves A/C/2/3/4/5/B/D/N/Q/R across many rows).
    agg = df.groupby("station_complex_id", as_index=False).agg(
        complex_name=("complex_name", "first"),
        lat=("lat", "mean"),
        lon=("lon", "mean"),
        daytime_routes=("daytime_routes", _merge_routes),
    )
    return agg.rename(columns={"complex_name": "name"})


@st.cache_data
def get_all_lines(stations_df: pd.DataFrame) -> list[str]:
    lines: set[str] = set()
    for val in stations_df["daytime_routes"].dropna():
        lines.update(str(val).split())
    return sorted(lines)


@st.cache_data(ttl=3600)
def load_station_baseline(station_id: str, day_of_week: int) -> pd.DataFrame:
    """Fetch the 24-hour baseline for one day of week (Spark numbering, Sunday=1) via the serving layer."""
    try:
        resp = requests.get(
            f"{API_URL}/api/v1/station/{station_id}/baseline",
            params={"day_of_week": day_of_week},
            timeout=5,
        )
        if resp.status_code == 404:
            return pd.DataFrame()
        resp.raise_for_status()
        rows = resp.json()
    except Exception:
        return pd.DataFrame()
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    return df.sort_values("hour_of_day")


@st.cache_data(ttl=25)
def load_station_history(station_id: str) -> list | None:
    """Last 24h of scores for one station, or None when the API call failed."""
    try:
        resp = requests.get(f"{API_URL}/api/v1/station/{station_id}/history", timeout=5)
        resp.raise_for_status()
        return resp.json()
    except Exception:
        return None


@st.cache_data(ttl=15)
def load_health() -> dict | None:
    try:
        resp = requests.get(f"{API_URL}/health", timeout=3)
        data = resp.json()
        data["_http_ok"] = resp.status_code == 200
        return data
    except Exception:
        return None


# ---------------------------------------------------------------------------
# Live data
# ---------------------------------------------------------------------------

def load_station_statuses() -> pd.DataFrame:
    try:
        resp = requests.get(f"{API_URL}/api/v1/stations/all", timeout=5)
        resp.raise_for_status()
        docs = resp.json()
        df = pd.DataFrame(docs) if docs else pd.DataFrame()
        if not df.empty:
            for col in ("congestion_score", "avg_arrival_delay_secs"):
                df[col] = pd.to_numeric(df[col], errors="coerce") if col in df.columns else float("nan")
            st.session_state["last_fetch_ok"] = datetime.now(timezone.utc)
            # Toast stations that newly escalate to SEVERE. Skipped on the first load of a
            # session (everything would look "new") and capped so a burst cannot flood the page.
            prev = st.session_state.get("prev_alerts")
            curr = dict(zip(df["station_complex_id"], df["alert_level"]))
            if prev is not None:
                newly = [sid for sid, level in curr.items() if level == "SEVERE" and prev.get(sid) != "SEVERE"]
                names = dict(zip(df["station_complex_id"], df["complex_name"]))
                for sid in newly[:3]:
                    st.toast(f"{names.get(sid, sid)} escalated to Severe", icon=":material/warning:")
                if len(newly) > 3:
                    st.toast(f"{len(newly) - 3} more stations escalated to Severe", icon=":material/warning:")
            st.session_state["prev_alerts"] = curr
        return df
    except Exception as exc:
        st.session_state["last_api_error"] = str(exc)
        return pd.DataFrame()


# ---------------------------------------------------------------------------
# Data shaping
# ---------------------------------------------------------------------------

def build_map_data(stations_df: pd.DataFrame, statuses_df: pd.DataFrame) -> pd.DataFrame:
    if statuses_df.empty:
        df = stations_df.copy()
        df["alert_level"] = "N/A"
        df["congestion_score"] = float("nan")
        df["avg_arrival_delay_secs"] = float("nan")
    else:
        df = stations_df.merge(
            statuses_df[["station_complex_id", "alert_level", "congestion_score",
                         "avg_arrival_delay_secs"]],
            on="station_complex_id",
            how="left",
        )
        df["alert_level"] = df["alert_level"].fillna("N/A")
    df["color"] = df["alert_level"].map(lambda lvl: _level_info(lvl)["rgba"])
    # Stations without a score (no baseline / no data) get the smallest marker.
    df["radius"] = (100 + df["congestion_score"].fillna(0.0) * 300).clip(100, 400)

    # Human-readable labels for tooltip
    df["status_label"] = df["alert_level"].map(lambda lvl: _level_info(lvl)["label"])
    df["crowding"] = df["congestion_score"].apply(_crowding_label)
    df["delay"] = df["avg_arrival_delay_secs"].apply(_delay_label)

    # Pre-render MTA line badges for HTML tooltip
    df["lines_html"] = df["daytime_routes"].apply(_lines_html)
    return df


def build_board(stations_df: pd.DataFrame, statuses_df: pd.DataFrame) -> pd.DataFrame:
    """Live statuses joined with each station's lines, one row per reporting station."""
    if statuses_df.empty:
        return pd.DataFrame()
    board = statuses_df.merge(
        stations_df[["station_complex_id", "daytime_routes"]],
        on="station_complex_id",
        how="left",
    )
    board["name"] = board["complex_name"]
    return board


def filter_by_lines(df: pd.DataFrame, selected_lines: list[str]) -> pd.DataFrame:
    if not selected_lines or df.empty:
        return df
    selected_set = set(selected_lines)
    mask = df["daytime_routes"].apply(
        lambda r: bool(set(str(r).split()) & selected_set) if pd.notna(r) else False
    )
    return df[mask]


def apply_filters(df: pd.DataFrame, lines: list[str], levels: list[str], query: str) -> pd.DataFrame:
    if df.empty:
        return df
    out = filter_by_lines(df, lines)
    if levels:
        out = out[out["alert_level"].isin(levels)]
    if query.strip():
        out = out[out["name"].str.contains(query.strip(), case=False, na=False, regex=False)]
    return out


# ---------------------------------------------------------------------------
# Charts
# ---------------------------------------------------------------------------

def _style_chart(chart: alt.Chart, height: int) -> alt.Chart:
    return (
        chart.properties(height=height, background="transparent")
        .configure_view(stroke=None)
        .configure_axis(
            gridColor="#1D2432", domainColor=BORDER, tickColor=BORDER,
            labelColor=MUTED, titleColor=MUTED, labelFontSize=11, titleFontSize=11,
            titleFontWeight="normal",
        )
    )


def _history_altair(hist_df: pd.DataFrame):
    data = hist_df.reset_index()
    x_max = data["event_timestamp"].max()
    base = alt.Chart(data).encode(
        x=alt.X("event_timestamp:T", title=None),
        y=alt.Y("congestion_score:Q", title="Congestion score", scale=alt.Scale(domain=[0, 1])),
    )
    area = base.mark_area(
        interpolate="monotone",
        line={"color": ACCENT, "strokeWidth": 2},
        color=alt.Gradient(
            gradient="linear", x1=1, x2=1, y1=1, y2=0,
            stops=[alt.GradientStop(color="rgba(76,141,255,0.0)", offset=0),
                   alt.GradientStop(color="rgba(76,141,255,0.30)", offset=1)],
        ),
    ).encode(
        tooltip=[
            alt.Tooltip("event_timestamp:T", title="Time"),
            alt.Tooltip("congestion_score:Q", title="Score", format=".3f"),
        ],
    )
    thresholds = pd.DataFrame({
        "y": [0.20, 0.50], "label": ["Moderate 0.20", "Severe 0.50"],
        "color": [_LEVELS["MODERATE"]["color"], _LEVELS["SEVERE"]["color"]],
        "x": [x_max, x_max],
    })
    rules = alt.Chart(thresholds).mark_rule(strokeDash=[5, 4], strokeWidth=1.2).encode(
        y="y:Q", color=alt.Color("color:N", scale=None),
    )
    labels = alt.Chart(thresholds).mark_text(align="right", dy=-6, fontSize=11).encode(
        x="x:T", y="y:Q", text="label:N", color=alt.Color("color:N", scale=None),
    )
    return _style_chart(area + rules + labels, 300)


def _forecast_altair(baseline_df: pd.DataFrame, current_hour: int):
    data = baseline_df[["hour_of_day", "avg_entries"]].copy()
    data["is_now"] = data["hour_of_day"] == current_hour
    area = alt.Chart(data).mark_area(
        interpolate="monotone",
        line={"color": ACCENT, "strokeWidth": 2},
        color=alt.Gradient(
            gradient="linear", x1=1, x2=1, y1=1, y2=0,
            stops=[alt.GradientStop(color="rgba(76,141,255,0.0)", offset=0),
                   alt.GradientStop(color="rgba(76,141,255,0.28)", offset=1)],
        ),
    ).encode(
        x=alt.X("hour_of_day:Q", title="Hour of day (NYC)", scale=alt.Scale(domain=[0, 23]),
                axis=alt.Axis(values=list(range(0, 24, 3)))),
        y=alt.Y("avg_entries:Q", title="Avg entries"),
        tooltip=[alt.Tooltip("hour_of_day:Q", title="Hour"),
                 alt.Tooltip("avg_entries:Q", title="Avg entries", format=",.0f")],
    )
    now_rule = alt.Chart(pd.DataFrame({"x": [current_hour]})).mark_rule(
        color="#FCCC0A", strokeDash=[4, 4], strokeWidth=1.2
    ).encode(x="x:Q")
    return _style_chart(area + now_rule, 260)


# ---------------------------------------------------------------------------
# Fetch live data
# ---------------------------------------------------------------------------

stations = load_stations()
statuses = load_station_statuses()
map_df = build_map_data(stations, statuses)
board_df = build_board(stations, statuses)
freshness_label, is_stale = _freshness_str(statuses)
health = load_health()

# ---------------------------------------------------------------------------
# Top bar
# ---------------------------------------------------------------------------

def _live_pill() -> str:
    if statuses.empty:
        last_ok = st.session_state.get("last_fetch_ok")
        if last_ok:
            delta = int((datetime.now(timezone.utc) - last_ok).total_seconds())
            ago = f"{delta}s ago" if delta < 60 else f"{delta // 60}m ago"
            return _live_html("Offline", ago.replace(" ago", ""), "#EF4444", pulse=False)
        return _live_html("Waiting", "", "#F59E0B", pulse=False)
    if is_stale:
        return _live_html("Stale", freshness_label.replace(" ago", ""), "#F59E0B", pulse=False)
    return _live_html("Live", freshness_label.replace(" ago", ""), "#2FB574", pulse=True)


def _live_html(state: str, detail: str, color: str, pulse: bool) -> str:
    detail_html = f'<span style="font-weight:400;color:{MUTED};">· {detail}</span>' if detail else ""
    return (
        f'<div style="width:100%;"><span class="sp-live" style="color:{color};'
        f'background:{color}14;border-color:{color}55;">'
        f'<span class="sp-dot{" pulse" if pulse else ""}" style="background:{color};"></span>'
        f'{state} {detail_html}</span></div>'
    )


all_lines = get_all_lines(stations)
_active_filters = len(st.session_state.get("f_lines", [])) + len(st.session_state.get("f_levels", []))

with st.container(key="topbar"):
    c_brand, c_nav, c_search, c_filter, c_sys, c_refresh, c_live = st.columns(
        [1.8, 2.8, 2.0, 1.3, 1.3, 1.3, 1.3], vertical_alignment="center"
    )
    with c_brand:
        st.markdown(
            f'<div class="sp-brand">{LOGO_SVG}<div><div class="sp-brand-name">Subway Pulse</div>'
            f'<div class="sp-brand-sub">Real-time congestion · NYC</div></div></div>',
            unsafe_allow_html=True,
        )
    with c_nav:
        view = st.segmented_control(
            "View", _VIEWS, default="Overview", key="view", label_visibility="collapsed",
        ) or "Overview"
    with c_search:
        query = st.text_input(
            "Search stations", key="f_query", placeholder="Search stations",
            label_visibility="collapsed", icon=":material/search:",
        )
    with c_filter:
        with st.popover(
            f"Filters ({_active_filters})" if _active_filters else "Filters",
            icon=":material/tune:", width="stretch",
        ):
            selected_lines = st.multiselect("Subway lines", all_lines, key="f_lines")
            selected_status_labels = st.multiselect(
                "Status", list(_STATUS_FILTER_LABELS), key="f_levels"
            )
    with c_sys:
        with st.popover("System", icon=":material/dns:", width="stretch"):
            if health is None:
                st.markdown("**API offline**")
                st.caption(f"Cannot reach {API_URL}")
                err = st.session_state.get("last_api_error", "")
                if err:
                    st.caption(f"Last error: {err[:140]}")
            else:
                for label, ok in (
                    ("API", health.get("_http_ok")),
                    ("MongoDB (speed layer)", health.get("mongo") == "ok"),
                    ("Cassandra (batch layer)", health.get("cassandra") == "ok"),
                ):
                    color = "#2FB574" if ok else "#EF4444"
                    st.markdown(
                        f'<span class="sp-dot" style="background:{color};margin-right:8px;"></span>'
                        f'{label}: **{"healthy" if ok else "unreachable"}**',
                        unsafe_allow_html=True,
                    )
                st.caption(f"Endpoint: {API_URL}")
            st.caption("Dashboard refreshes every 30 seconds.")
    with c_refresh:
        if st.button("", icon=":material/refresh:", help="Refresh now", key="btn_refresh", width="stretch"):
            st.cache_data.clear()
            st.rerun()
    with c_live:
        st.markdown(_live_pill(), unsafe_allow_html=True)

selected_levels = [_STATUS_FILTER_LABELS[s] for s in selected_status_labels]
filtered_map_df = apply_filters(map_df, selected_lines, selected_levels, query)
filtered_board = apply_filters(board_df, selected_lines, selected_levels, query)

# ---------------------------------------------------------------------------
# Overview
# ---------------------------------------------------------------------------

def _render_kpis():
    if statuses.empty:
        tiles = [("Stations monitored", "—", ACCENT, ""),
                 ("Severe", "—", _LEVELS["SEVERE"]["color"], ""),
                 ("Moderate", "—", _LEVELS["MODERATE"]["color"], ""),
                 ("Normal", "—", _LEVELS["NORMAL"]["color"], ""),
                 ("No baseline", "—", _LEVELS["NO_BASELINE"]["color"], ""),
                 ("Last update", "—", MUTED, "")]
    else:
        counts = statuses["alert_level"].value_counts()
        scored = statuses["congestion_score"].dropna()
        tiles = [
            ("Stations monitored", len(statuses), ACCENT,
             f"of {len(stations)} in the network"),
            ("Severe", int(counts.get("SEVERE", 0)), _LEVELS["SEVERE"]["color"], "score ≥ 0.50"),
            ("Moderate", int(counts.get("MODERATE", 0)), _LEVELS["MODERATE"]["color"], "score 0.20 – 0.50"),
            ("Normal", int(counts.get("NORMAL", 0)), _LEVELS["NORMAL"]["color"], "score < 0.20"),
            ("No baseline", int(counts.get("NO_BASELINE", 0)), _LEVELS["NO_BASELINE"]["color"],
             "no ridership history"),
            ("Last update", freshness_label, "#F59E0B" if is_stale else "#2FB574",
             f"network avg score {scored.mean():.3f}" if len(scored) else ""),
        ]
    st.markdown(
        '<div class="sp-grid">' + "".join(_kpi_card(*t) for t in tiles) + "</div>",
        unsafe_allow_html=True,
    )


def _ranking_html(df: pd.DataFrame, limit: int = 25) -> str:
    ranked = df[df["congestion_score"].notna()].sort_values("congestion_score", ascending=False).head(limit)
    if ranked.empty:
        return '<div class="sp-empty">No scored stations match the current filters.</div>'
    rows = []
    for i, (_, r) in enumerate(ranked.iterrows(), start=1):
        info = _level_info(r["alert_level"])
        score = float(r["congestion_score"])
        width = max(min(score, 1.0) * 100, 2)
        rows.append(
            f'<div class="sp-rank-row"><div class="sp-rank-n">{i}</div>'
            f'<div class="sp-rank-main"><div class="sp-rank-name">{html.escape(str(r["name"]))}</div>'
            f'<div class="sp-rank-lines">{_lines_html(r["daytime_routes"])}</div></div>'
            f'<div class="sp-rank-score"><b>{score:.3f}</b>'
            f'<div class="sp-bar"><div style="width:{width:.0f}%;background:{info["color"]};"></div></div></div></div>'
        )
    return "".join(rows)


def _map_tooltip() -> dict:
    return {
        "html": (
            '<div style="font-family:-apple-system,BlinkMacSystemFont,Segoe UI,sans-serif;padding:10px 14px;min-width:210px;">'
            '<div style="font-size:15px;font-weight:700;margin-bottom:3px;">{name}</div>'
            '<div style="margin-bottom:8px;">{lines_html}</div>'
            '<div style="display:flex;justify-content:space-between;margin-bottom:3px;">'
            '<span style="font-size:12px;color:#8B95A9;">Status</span>'
            '<span style="font-size:13px;font-weight:600;">{status_label}</span></div>'
            '<div style="display:flex;justify-content:space-between;margin-bottom:3px;">'
            '<span style="font-size:12px;color:#8B95A9;">Crowding</span>'
            '<span style="font-size:13px;font-weight:600;">{crowding}</span></div>'
            '<div style="display:flex;justify-content:space-between;">'
            '<span style="font-size:12px;color:#8B95A9;">Delay</span>'
            '<span style="font-size:13px;font-weight:600;">{delay}</span></div></div>'
        ),
        "style": {
            "backgroundColor": "#131822", "color": "#E8ECF3",
            "border": "1px solid #2A3345", "borderRadius": "10px",
        },
    }


def render_overview():
    if not statuses.empty:
        severe_n = int((statuses["alert_level"] == "SEVERE").sum())
        if severe_n:
            # The banner takes vertical space, so the map gives that much back to stay on screen.
            st.markdown("<style>:root { --sp-map-offset: 400px; }</style>", unsafe_allow_html=True)
            st.markdown(
                f'<div class="sp-banner"><span class="sp-dot" style="background:#EF4444;"></span>'
                f'<span><b>Severe congestion</b> at {severe_n} station{"s" if severe_n != 1 else ""}. '
                f'Highlighted in red on the map and at the top of the ranking.</span></div>',
                unsafe_allow_html=True,
            )
    _render_kpis()
    st.markdown("<div style='height:16px'></div>", unsafe_allow_html=True)

    row = st.container(key="overview_row")
    col_map, col_rank = row.columns([2.5, 1], gap="medium")
    with col_map:
        with st.container(border=True, key="map_card"):
            st.markdown(
                _card_title("Live network map", f"{len(filtered_map_df)} stations shown"),
                unsafe_allow_html=True,
            )
            layer = pydeck.Layer(
                "ScatterplotLayer",
                data=filtered_map_df,
                get_position="[lon, lat]",
                get_fill_color="color",
                get_radius="radius",
                radius_min_pixels=4,
                radius_max_pixels=20,
                pickable=True,
            )
            st.pydeck_chart(
                pydeck.Deck(
                    layers=[layer],
                    initial_view_state=pydeck.ViewState(
                        latitude=40.70, longitude=-73.95, zoom=9.5, pitch=0
                    ),
                    map_style="https://basemaps.cartocdn.com/gl/dark-matter-gl-style/style.json",
                    tooltip=_map_tooltip(),
                ),
                width="stretch",
                height="stretch",
            )
            legend = "".join(
                f'<span><span class="sp-dot" style="background:{_LEVELS[k]["color"]};"></span>{_LEVELS[k]["label"]}</span>'
                for k in ("SEVERE", "MODERATE", "NORMAL", "NO_BASELINE", "N/A")
            )
            st.markdown(
                f'<div class="sp-legend">{legend}<span style="margin-left:auto;">Marker size scales with congestion score</span></div>',
                unsafe_allow_html=True,
            )
    with col_rank:
        with st.container(border=True, key="rank_card"):
            st.markdown(_card_title("Most congested", "by score"), unsafe_allow_html=True)
            if statuses.empty:
                st.markdown(
                    '<div class="sp-empty">No live data yet. The feed fills in automatically once the pipeline is running.</div>',
                    unsafe_allow_html=True,
                )
            else:
                st.markdown('<div class="sp-rank-scroll">' + _ranking_html(filtered_board) + '</div>', unsafe_allow_html=True)


# ---------------------------------------------------------------------------
# Stations table
# ---------------------------------------------------------------------------

def render_methodology():
    with st.expander("How scores are calculated"):
        st.markdown("""
| Field | Meaning |
|---|---|
| **Congestion score** | `service_deficit × demand_intensity`, a 0 to 1 index combining train reliability and passenger load |
| **Service deficit** | How late trains are, normalised: `0` = on time (60 s of delay or less), `1` = fully saturated (300 s or more) |
| **Demand intensity** | Station entries relative to its historical peak: `average entries ÷ max hourly entries` |
| **Avg arrival delay** | Mean seconds trains sat at this station beyond their scheduled arrival in the last window |
| **Crowding** | Quiet < 0.05 · Moderate 0.05 to 0.20 · Busy 0.20 to 0.50 · Very Busy ≥ 0.50 |
| **Status** | Normal < 0.20 · Moderate 0.20 to 0.50 · Severe ≥ 0.50 |
| **No baseline** | The station has no ridership history (for example the Staten Island Railway), so no score is computed |
""")


def render_stations():
    if statuses.empty:
        st.info("No live data yet. The feed populates automatically once the pipeline is running.")
        return
    with st.container(border=True):
        st.markdown(
            _card_title("Station congestion",
                        f"{len(filtered_board)} of {len(board_df)} stations"),
            unsafe_allow_html=True,
        )
        display = filtered_board.copy()
        display["_sort"] = display["alert_level"].map(lambda s: _level_info(s)["order"])
        display = display.sort_values(["_sort", "congestion_score"], ascending=[True, False])
        out = pd.DataFrame({
            "Station": display["name"],
            "Lines": display["daytime_routes"].fillna("—"),
            "Status": display["alert_level"].map(lambda s: _level_info(s)["label"]),
            "Score": display["congestion_score"],
            "Crowding": display["congestion_score"].apply(_crowding_label),
            "Delay": display["avg_arrival_delay_secs"].apply(_delay_label),
            "Weather": display["weather_bucket"] if "weather_bucket" in display else "—",
            "Updated": display["event_timestamp"].apply(_relative_time),
        })
        st.dataframe(
            out,
            hide_index=True,
            width="stretch",
            height=620,
            column_config={
                "Score": st.column_config.ProgressColumn(
                    "Score", min_value=0.0, max_value=1.0, format="%.3f",
                ),
            },
        )
    render_methodology()


# ---------------------------------------------------------------------------
# Station detail
# ---------------------------------------------------------------------------

def render_detail():
    names = stations["name"].sort_values().tolist()
    pick_col, _ = st.columns([1.4, 3])
    with pick_col:
        selected_name = st.selectbox("Station", names, key="detail_station")
    row = stations.loc[stations["name"] == selected_name].iloc[0]
    station_id = row["station_complex_id"]
    live = statuses[statuses["station_complex_id"] == station_id] if not statuses.empty else pd.DataFrame()

    level = live["alert_level"].iloc[0] if len(live) else "N/A"
    score = live["congestion_score"].iloc[0] if len(live) else float("nan")
    delay = live["avg_arrival_delay_secs"].iloc[0] if len(live) else float("nan")
    weather = live["weather_bucket"].iloc[0] if len(live) and "weather_bucket" in live else None
    updated = _relative_time(live["event_timestamp"].iloc[0]) if len(live) else "—"

    st.markdown(
        f'<div class="sp-detail-head"><span class="sp-detail-name">{html.escape(selected_name)}</span>'
        f'<span>{_lines_html(row["daytime_routes"])}</span>{_pill(level)}</div>',
        unsafe_allow_html=True,
    )
    detail_tiles = [
        ("Congestion score", "—" if pd.isna(score) else f"{score:.3f}", _level_info(level)["color"], ""),
        ("Crowding", _crowding_label(score), ACCENT, ""),
        ("Avg delay", _delay_label(delay), ACCENT, ""),
        ("Weather", str(weather).title() if weather else "—", ACCENT, ""),
        ("Updated", updated, ACCENT, ""),
    ]
    st.markdown(
        '<div class="sp-grid">' + "".join(_kpi_card(*t) for t in detail_tiles) + "</div>",
        unsafe_allow_html=True,
    )
    if level == "NO_BASELINE":
        st.markdown(
            '<div class="sp-banner warn" style="margin-top:14px;margin-bottom:0;">'
            'This station has no ridership history, so a congestion score cannot be computed. '
            'Train delays are still tracked.</div>',
            unsafe_allow_html=True,
        )
    st.markdown("<div style='height:16px'></div>", unsafe_allow_html=True)

    tab_hist, tab_forecast = st.tabs(["24h history", "Next-hour forecast"])

    with tab_hist:
        with st.spinner("Loading history…"):
            hist_docs = load_station_history(station_id)
        if hist_docs is None:
            st.warning("Could not load history. Check that the API server is running.")
        elif not hist_docs:
            st.info("No history yet for this station. Data accumulates as the pipeline runs.")
        else:
            hist_df = pd.DataFrame(hist_docs)
            hist_df["congestion_score"] = pd.to_numeric(hist_df["congestion_score"], errors="coerce")
            hist_df = hist_df.dropna(subset=["congestion_score"])
            if hist_df.empty:
                st.info("History exists but has no scored points (station has no baseline).")
            else:
                # Parse as UTC so Vega-Lite converts to browser local time for display
                hist_df["event_timestamp"] = pd.to_datetime(hist_df["event_timestamp"], utc=True)
                hist_df = hist_df.set_index("event_timestamp").sort_index()
                st.altair_chart(_history_altair(hist_df), width="stretch")
                st.caption("Dashed lines mark the Moderate (0.20) and Severe (0.50) thresholds. Times are in your local timezone.")

    with tab_forecast:
        now_local = datetime.now(_NYC)  # NYC local time, same clock the baseline hour_of_day uses
        today_dow = spark_day_of_week(now_local)
        next_hour, next_dow = next_hour_slot(now_local)  # rolls to the next day after 23:00
        st.caption(
            "Expected ridership for this day of the week from the historical baseline (clear weather). "
            f"Current hour {now_local.hour:02d}:00, next hour {next_hour:02d}:00 (NYC time)."
        )
        with st.spinner("Loading baseline…"):
            baseline_df = load_station_baseline(station_id, today_dow)
            next_baseline_df = baseline_df if next_dow == today_dow else load_station_baseline(station_id, next_dow)

        if baseline_df.empty:
            st.info("No baseline for this station. Stations without ridership history have no forecast.")
        else:
            cur_row = baseline_df[baseline_df["hour_of_day"] == now_local.hour]["avg_entries"].values
            next_row = next_baseline_df[next_baseline_df["hour_of_day"] == next_hour]["avg_entries"].values
            cur_val = int(cur_row[0]) if len(cur_row) and pd.notna(cur_row[0]) else None
            next_val = int(next_row[0]) if len(next_row) and pd.notna(next_row[0]) else None

            m1, m2, m3 = st.columns([1, 1, 2.6])
            m1.metric(f"Now ({now_local.hour:02d}:00)", f"{cur_val:,}" if cur_val is not None else "—")
            m2.metric(
                f"Next ({next_hour:02d}:00)",
                f"{next_val:,}" if next_val is not None else "—",
                delta=f"{next_val - cur_val:+,}" if cur_val is not None and next_val is not None else None,
            )
            with m3:
                st.altair_chart(_forecast_altair(baseline_df, now_local.hour), width="stretch")


# ---------------------------------------------------------------------------
# Router + footer
# ---------------------------------------------------------------------------

if view == "Stations":
    render_stations()
elif view == "Station detail":
    render_detail()
else:
    render_overview()

with st.container(key="footer"):
    st.markdown(
        '<div class="sp-footer">Subway Pulse · MTA GTFS-Realtime, ridership and weather data · '
        'Lambda architecture: Cassandra batch baseline + MongoDB speed layer</div>',
        unsafe_allow_html=True,
    )
