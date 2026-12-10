"""Pure helpers for the dashboard (no Streamlit, no Snowflake) so they can be unit-tested."""

from __future__ import annotations

import json
import re
from typing import Any, Iterable

import pandas as pd

# --- Colour --------------------------------------------------------------------------
# Validated categorical palette (dataviz reference instance), fixed slot order.
# Light and dark are the same hues stepped for each surface; never cycle past 8.
CATEGORICAL = {
    "light": ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4", "#008300", "#6250d6", "#e34948"],
    "dark":  ["#3987e5", "#d95926", "#199e70", "#c98500", "#d55181", "#0ca30c", "#9085e9", "#e66767"],
}
MUTED = "#898781"          # "Market (industry)" and folded "Other": recessive, not a series hue
OTHER = "Other"
# Diverging blue <-> red with a neutral grey midpoint (sentiment -1..1).
DIVERGING = {
    "light": ["#e34948", "#f0efec", "#2a78d6"],
    "dark":  ["#e66767", "#383835", "#3987e5"],
}
# Sequential single hue (blue), light -> dark.
SEQUENTIAL = {"light": ["#cde2fb", "#104281"], "dark": ["#184f95", "#cde2fb"]}
# Status: reserved, always shown with an icon + label.
STATUS = {
    "PASS":  ("✅", "Pass"),
    "WARN":  ("⚠️", "Warning"),
    "FAIL":  ("❌", "Fail"),
    "ERROR": ("⛔", "Error"),
}

SENTIMENT_SCORE = {"positive": 1, "negative": -1, "neutral": 0, "mixed": 0}


def competitor_colors(ordered_names: list[str], mode: str = "light") -> dict[str, str]:
    """Fixed colour per competitor by configured order (colour follows the entity).

    The first 8 get the categorical slots in order; the market pseudo-competitor and
    anything past 8 get the muted grey, so no hue is ever generated or cycled.
    """
    palette = CATEGORICAL["dark" if mode == "dark" else "light"]
    colors, slot = {}, 0
    for name in ordered_names:
        if name.lower().startswith("market") or slot >= len(palette):
            colors[name] = MUTED
        else:
            colors[name] = palette[slot]
            slot += 1
    return colors


# --- Data shaping --------------------------------------------------------------------
def as_list(value: Any) -> list:
    """Snowflake ARRAY/VARIANT arrive as JSON text (or lists); return a Python list."""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return []
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except ValueError:
            return [value]
        return parsed if isinstance(parsed, list) else [parsed]
    return [value]


def pretty_id(competitor_id: str) -> str:
    """Fallback display name for ids not in RAW.COMPETITORS (e.g. 'dd_free_dish')."""
    return " ".join(w.upper() if len(w) <= 3 else w.capitalize() for w in competitor_id.split("_"))


def competitor_order(dim: pd.DataFrame, seen_ids: Iterable[str]) -> tuple[dict[str, str], list[str]]:
    """Return ({competitor_id: display name}, [names in fixed colour order]).

    Configured competitors come first in config order, then ids that only appear in the
    data (e.g. historical brands), alphabetically; 'market' always last.
    """
    names: dict[str, str] = {}
    order: list[str] = []
    configured = dim.sort_values("sort_order") if len(dim) else dim
    for row in configured.itertuples():
        if row.competitor_id != "market":
            names[row.competitor_id] = row.name
            order.append(row.name)
    for cid in sorted(set(seen_ids) - set(names) - {"market"}):
        names[cid] = pretty_id(cid)
        order.append(names[cid])
    market = dim.loc[dim.competitor_id == "market", "name"] if len(dim) else pd.Series(dtype=str)
    names["market"] = market.iloc[0] if len(market) else "Market (industry)"
    order.append(names["market"])
    return names, order


_PERIOD_SUFFIX = re.compile(
    r"\s*[-(]?\s*\b\d+\s*(month|months|mon|year|years|yr|day|days)\b\s*(plan|pack)?\s*\)?\s*$",
    re.I,
)


def plan_base_name(plan_name: str) -> str:
    """'Hindi Mega HD 6 Month Plan' -> 'Hindi Mega HD' (same plan, different billing period)."""
    name = _PERIOD_SUFFIX.sub("", plan_name or "").strip()
    # "... Plan" is billing wording, but "Pack" is usually part of the product name.
    name = re.sub(r"\s+plan$", "", name, flags=re.I).strip()
    return name or (plan_name or "")


def value_flags(prices: pd.DataFrame) -> pd.DataFrame:
    """Longer-period plans that cost MORE per month than the same plan billed monthly.

    Input columns: competitor, plan_name, price, period_months, price_per_month.
    Output: one row per flagged plan with the monthly comparison and premium %.
    """
    cols = ["competitor", "base_plan", "plan_name", "period_months", "price",
            "price_per_month", "monthly_price", "premium_pct"]
    if prices.empty:
        return pd.DataFrame(columns=cols)
    df = prices.copy()
    df["base_plan"] = df["plan_name"].map(plan_base_name)
    monthly = (df[df["period_months"] == 1]
               .groupby(["competitor", "base_plan"], as_index=False)["price"].min()
               .rename(columns={"price": "monthly_price"}))
    longer = df[df["period_months"] > 1].merge(monthly, on=["competitor", "base_plan"])
    longer["premium_pct"] = (longer["price_per_month"] / longer["monthly_price"] - 1) * 100
    flagged = longer[longer["premium_pct"] > 0.5].sort_values("premium_pct", ascending=False)
    return flagged[cols].reset_index(drop=True)


def week_window(weeks: int | None, now: pd.Timestamp | None = None) -> pd.Timestamp | None:
    """Start of the reporting window (UTC), or None for 'all time'."""
    if not weeks:
        return None
    now = now or pd.Timestamp.now(tz="UTC")
    # An explicit unit: pd.Timedelta(weeks=...) goes through NumPy's generic timedelta unit,
    # which NumPy 2.5 deprecates.
    return (now - pd.Timedelta(weeks, unit="W")).normalize()


def to_utc(series: pd.Series) -> pd.Series:
    """Coerce a datetime-like column to tz-aware UTC (connector and Snowpark differ)."""
    s = pd.to_datetime(series, errors="coerce", utc=True)
    return s


# --- Market tab ----------------------------------------------------------------------
POSITION_METRICS = ["share_of_voice", "share_of_search", "cx_index", "price_index",
                    "install_growth_pct", "moves", "news_articles", "avg_rating", "pct_negative"]


def position_with_deltas(position: pd.DataFrame) -> pd.DataFrame:
    """One row per competitor: current-period metrics plus '<metric>_prev' and '<metric>_delta'.

    Input is MART.COMPETITOR_POSITION (PERIOD in {'current', 'previous'}). Shares stay as
    fractions here; the UI formats them as percentages / percentage points.
    """
    if position.empty:
        return position
    cur = position[position["period"] == "current"].set_index("competitor")
    prev = position[position["period"] == "previous"].set_index("competitor")
    out = cur.copy()
    for m in POSITION_METRICS:
        if m not in cur.columns:
            continue
        out[f"{m}_prev"] = prev[m].reindex(cur.index) if m in prev.columns else None
        out[f"{m}_delta"] = pd.to_numeric(out[m], errors="coerce") - pd.to_numeric(out[f"{m}_prev"], errors="coerce")
    return out.reset_index()


def market_leader(df: pd.DataFrame, metric: str, name_col: str = "competitor_name"):
    """(name, value) of the competitor with the highest metric, or (None, None)."""
    s = pd.to_numeric(df.get(metric), errors="coerce") if metric in df else pd.Series(dtype=float)
    if s.dropna().empty:
        return None, None
    i = s.idxmax()
    return df.loc[i, name_col], s.loc[i]


_CURRENCY_SYMBOLS = {"INR": "₹", "USD": "$", "EUR": "€", "GBP": "£"}


def currency_symbol(currencies: Iterable[str]) -> str:
    """Display symbol/prefix for a client's prices (empty if mixed/unknown)."""
    cleaned = {str(c).strip().upper() for c in currencies if c is not None and str(c).strip()}
    if len(cleaned) != 1:
        return ""
    code = next(iter(cleaned))
    return _CURRENCY_SYMBOLS.get(code, f"{code} ")
