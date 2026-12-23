"""Competitive-intelligence dashboard - Streamlit in Snowflake.

In Snowflake (Snowsight) it uses the viewer's session and role. Locally it falls back to
the project's key-pair connection from .env:

    .venv\\Scripts\\streamlit run apps/ci_dashboard/streamlit_app.py

Reads only views: ENRICHED.* (AI-enriched), CORE.* (typed history), RAW.* (ops metadata).
"""

from __future__ import annotations

import json
import re
import sys
from decimal import Decimal
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent))  # sibling module, in Snowflake and locally
from ci_logic import (DIVERGING, MUTED, SEQUENTIAL, STATUS, as_list, competitor_colors,
                      competitor_order, currency_symbol, market_leader, position_with_deltas,
                      to_utc, value_flags, week_window)

st.set_page_config(page_title="Competitive Intelligence", page_icon="📡", layout="wide")

MIN_STREAMLIT = (1, 50)
if tuple(int(x) for x in st.__version__.split(".")[:2]) < MIN_STREAMLIT:
    st.error(
        f"This dashboard needs Streamlit ≥ {'.'.join(map(str, MIN_STREAMLIT))}, but this app is "
        f"running Streamlit {st.__version__}. Redeploy with `ci-scraper sf-deploy-app`, which uses "
        "the warehouse runtime and pins Streamlit in environment.yml."
    )
    st.stop()


# =====================================================================================
# Data access
# =====================================================================================
def _in_snowflake() -> bool:
    import os
    # Set in Streamlit-in-Snowflake runtimes (container: SNOWFLAKE_HOST/…; warehouse: snowpark ctx).
    return bool(os.environ.get("SNOWFLAKE_HOST") and os.environ.get("SNOWFLAKE_ACCOUNT")
                and not os.environ.get("SNOWFLAKE_PRIVATE_KEY_PATH"))


@st.cache_resource(show_spinner=False)
def _snowpark_session():
    """The viewer's Snowflake session when running inside Snowflake, else None (local dev)."""
    try:  # warehouse runtime (and container runtime, where supported)
        from snowflake.snowpark.context import get_active_session
        return get_active_session()
    except Exception:  # noqa: BLE001
        pass
    if _in_snowflake():
        try:  # container runtime
            return st.connection("snowflake").session()
        except Exception:  # noqa: BLE001
            pass
    return None


@st.cache_resource(show_spinner=False)
def _local_connection():
    import os
    import sys
    from pathlib import Path

    root = Path(__file__).resolve().parents[2]
    sys.path.insert(0, str(root / "src"))
    from dotenv import load_dotenv

    load_dotenv(root / ".env")
    key = os.environ.get("SNOWFLAKE_PRIVATE_KEY_PATH")
    if key and not Path(key).is_absolute():
        os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"] = str(root / key)
    from ci_scraper.snowflake_conn import connect

    return connect()


def query(sql: str) -> pd.DataFrame:
    session = _snowpark_session()
    if session is not None:
        df = session.sql(sql).to_pandas()
    else:
        cur = _local_connection().cursor()
        try:
            cur.execute(sql)
            df = pd.DataFrame(cur.fetchall(), columns=[d[0] for d in cur.description])
        finally:
            cur.close()
    df.columns = [c.lower() for c in df.columns]
    for c in df.columns:  # the plain connector returns NUMBER as Decimal
        if df[c].dtype == object and df[c].map(lambda v: isinstance(v, Decimal)).any():
            df[c] = pd.to_numeric(df[c], errors="coerce")
    return df


SQL = {
    "competitors": "SELECT competitor_id, name, competitor_group, is_client, sort_order "
                   "FROM RAW.COMPETITORS WHERE client_id = '{c}'",
    "reviews": "SELECT competitor, store, review_id, rating, title, review_text, reviewed_at, "
               "sentiment, sentiment_score, topics, has_reply, reply_hours, is_enriched "
               "FROM ENRICHED.REVIEWS WHERE client_id = '{c}'",
    "aspects": "SELECT competitor, store, reviewed_at, aspect, aspect_score "
               "FROM ENRICHED.REVIEW_ASPECTS WHERE client_id = '{c}'",
    "news": "SELECT competitor, article_url, title, summary, publisher, published_at, "
            "is_relevant, topics, sentiment, is_enriched FROM ENRICHED.NEWS WHERE client_id = '{c}'",
    "weekly": "SELECT competitor, week_start, subject, item_count, summary "
              "FROM ENRICHED.WEEKLY_SUMMARY WHERE client_id = '{c}'",
    "prices": "SELECT competitor, page_url, plan_name, price, currency, period, period_months, "
              "price_per_month, details, valid_from FROM ENRICHED.PRICE_POINTS "
              "WHERE client_id = '{c}' AND is_current",
    "pages": "SELECT competitor, page_url, page_title, version_no, valid_from, is_current, "
             "change_summary, offers, key_messages, is_enriched FROM ENRICHED.WEB_PAGES "
             "WHERE client_id = '{c}'",
    "changes": "SELECT competitor, event_type, entity_type, entity_key, detected_at, old_value, "
               "new_value, details FROM CORE.CHANGE_LOG WHERE client_id = '{c}'",
    "apps": "SELECT competitor, store, app_id, snapshot_date, app_title, app_version, rating, "
            "ratings_count, installs FROM CORE.APP_STATS WHERE client_id = '{c}'",
    "freshness": "SELECT source_id, source_type, competitor, record_type, COUNT(*) AS records, "
                 "MAX(scraped_at) AS last_collected FROM RAW.RECORDS WHERE client_id = '{c}' "
                 "GROUP BY ALL",
    "runs": "SELECT run_id, started_at, finished_at, total_records, failed_sources "
            "FROM RAW.RUNS WHERE client_id = '{c}' ORDER BY started_at DESC LIMIT 20",
    "quality": "SELECT check_name, severity, status, violations, message, checked_at "
               "FROM RAW.QUALITY_RESULTS QUALIFY batch_id = "
               "FIRST_VALUE(batch_id) OVER (ORDER BY checked_at DESC)",
    "refresh": "SELECT step, rows_affected, logged_at FROM ENRICHED.REFRESH_LOG "
               "ORDER BY logged_at DESC LIMIT 30",
    # Market analysis (MART)
    "position": "SELECT * FROM MART.COMPETITOR_POSITION WHERE client_id = '{c}'",
    "mweekly": "SELECT competitor, week_start, news_articles, share_of_voice, search_interest, "
               "share_of_search, cx_index, reviews_scored FROM MART.COMPETITOR_WEEKLY WHERE client_id = '{c}'",
    "brief": "SELECT as_of, brief, model, generated_at FROM MART.LATEST_BRIEF WHERE client_id = '{c}'",
    "swot": "SELECT competitor, swot, model, generated_at FROM MART.LATEST_SWOT WHERE client_id = '{c}'",
}


@st.cache_data(ttl=600, show_spinner=False)
def load(name: str, client: str) -> pd.DataFrame:
    if not re.fullmatch(r"[a-z0-9_]+", client):
        raise ValueError(f"bad client id {client!r}")
    try:
        return query(SQL[name].format(c=client))
    except Exception as e:  # noqa: BLE001 - one missing object must not break the page
        st.warning(f"Could not load **{name}**: {str(e).splitlines()[0][:200]}")
        return pd.DataFrame()


@st.cache_data(ttl=600, show_spinner=False)
def clients() -> list[str]:
    return query("SELECT DISTINCT client_id FROM RAW.COMPETITORS ORDER BY 1")["client_id"].tolist()


def theme_mode() -> str:
    try:
        return "dark" if st.context.theme.type == "dark" else "light"
    except Exception:  # noqa: BLE001 - older Streamlit
        return "light"


# =====================================================================================
# Filters
# =====================================================================================
st.title("Competitive intelligence")

client_ids = clients()
if not client_ids:
    st.info("No data in RAW.RECORDS yet. Run the scraper and `ci-scraper sf-load`.")
    st.stop()

PERIODS = {"4 weeks": 4, "8 weeks": 8, "12 weeks": 12, "26 weeks": 26, "All time": None}
f1, f2, f3, f4 = st.columns([1, 1.2, 3, 1.2])
client = f1.selectbox("Client", client_ids, index=0)
period_label = f2.selectbox("Period", list(PERIODS), index=1)
since = week_window(PERIODS[period_label])

with st.spinner("Loading data…"):
    data = {name: load(name, client) for name in SQL if name not in ("refresh", "quality")}
    data["quality"] = load("quality", client)
    data["refresh"] = load("refresh", client)

seen = set()
for name in ("reviews", "news", "prices", "changes", "apps", "position"):
    if "competitor" in data[name]:
        seen |= set(data[name]["competitor"].dropna())
NAMES, ORDER = competitor_order(data["competitors"], seen)
MODE = theme_mode()
COLORS = competitor_colors(ORDER, MODE)


def name_of(cid: str) -> str:
    return NAMES.get(cid, cid)


def color_scale(present: list[str]) -> alt.Scale:
    """Keep each competitor's fixed colour whatever subset is shown."""
    dom = [n for n in ORDER if n in present]
    return alt.Scale(domain=dom, range=[COLORS[n] for n in dom])


all_named = [n for n in ORDER if not n.lower().startswith("market")]
picked = f3.multiselect("Competitors", all_named, default=all_named)
store_label = f4.selectbox("Store", ["All stores", "Google Play", "App Store"])
STORE = {"Google Play": "google_play", "App Store": "app_store"}.get(store_label)
picked_ids = {cid for cid, n in NAMES.items() if n in picked} | {"market"}

for df in data.values():
    if "competitor" in df:
        df["competitor_name"] = df["competitor"].map(name_of)


def in_window(df: pd.DataFrame, col: str) -> pd.DataFrame:
    if df.empty:
        return df
    df = df.copy()
    df[col] = to_utc(df[col])
    out = df[df["competitor"].isin(picked_ids)] if "competitor" in df else df
    return out[out[col] >= since] if since is not None else out


reviews = in_window(data["reviews"], "reviewed_at")
if STORE and not reviews.empty:
    reviews = reviews[reviews["store"] == STORE]
aspects = in_window(data["aspects"], "reviewed_at")
if STORE and not aspects.empty:
    aspects = aspects[aspects["store"] == STORE]
news = in_window(data["news"], "published_at")
changes = in_window(data["changes"], "detected_at")
prices = data["prices"][data["prices"]["competitor"].isin(picked_ids)] if not data["prices"].empty else data["prices"]
weekly = data["weekly"]
apps = data["apps"]

last = to_utc(data["freshness"]["last_collected"]).max() if not data["freshness"].empty else None
st.caption(
    f"Client **{client}** · {period_label.lower()} · "
    f"last collected {last:%d %b %Y %H:%M} UTC" if last is not None else f"Client **{client}**"
)

tab_market, tab_overview, tab_voice, tab_pricing, tab_news, tab_health = st.tabs(
    ["Market", "Overview", "Customer voice", "Pricing", "News & changes", "Data health"]
)

EVENT_LABELS = {
    "web_page_changed": "Web page changed",
    "new_pages_found": "New pages on website",
    "app_version_released": "New app version",
    "app_rating_changed": "Store rating moved",
    "review_reply_added": "Reply to review",
    "review_rating_changed": "Review rating edited",
    "review_text_edited": "Review text edited",
    "review_updated": "Review updated",
}


def jtext(v) -> str:
    """VARIANT scalars arrive JSON-encoded ('"4.1"'); show them plainly."""
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return ""
    try:
        parsed = json.loads(v) if isinstance(v, str) else v
    except ValueError:
        return str(v)
    return str(parsed)


# =====================================================================================
# Market
# =====================================================================================
with tab_market:
    pos_all = data["position"]
    if pos_all.empty:
        st.info("No market metrics yet. Apply `sql/05_mart.sql` (`ci-scraper sf-setup`) and run `sf-enrich`.")
    elif not pos_all["competitor"].isin(picked_ids).any():
        st.info("Pick at least one competitor with market metrics to see this tab.")
    else:
        pos = position_with_deltas(pos_all[pos_all["competitor"].isin(picked_ids)])
        pos["name"] = pos["competitor"].map(name_of)
        st.caption("Market position over the **last 4 weeks** (including this partial week), compared with "
                   "the 4 weeks before. Competitor filter applies; the period filter does not.")

        k1, k2, k3, k4 = st.columns(4)
        for col, metric, label, fmt in (
            (k1, "share_of_voice", "Most talked about", lambda v: f"{v:.0%} of news"),
            (k2, "share_of_search", "Most searched", lambda v: f"{v:.0%} of searches"),
            (k3, "cx_index", "Best customer experience", lambda v: f"CX {v:.0f}/100"),
            (k4, "moves", "Most active", lambda v: f"{v:.0f} moves"),
        ):
            who, val = market_leader(pos, metric, "name")
            col.metric(label, who or "–", fmt(val) if who else None, delta_color="off")

        brief = data["brief"]
        st.subheader("Market brief")
        if brief.empty:
            st.info("No AI market brief yet. Run `ci-scraper sf-enrich`.")
        else:
            b = brief.iloc[0]
            with st.container(border=True):
                st.markdown(b["brief"])
            st.caption(f"Written by Snowflake Cortex ({b['model']}) on {to_utc(pd.Series([b['generated_at']])).iloc[0]:%d %b %Y %H:%M} UTC "
                       "from the metrics, AI summaries and changes on this page. Regenerated only when they change.")

        st.subheader("Positioning")
        left, right = st.columns([3, 2])
        with left:
            pm = pos.dropna(subset=["cx_index", "share_of_search"]).copy()
            if pm.empty:
                st.info("Needs both search interest (Google Trends) and ≥ 5 scored reviews per competitor.")
            else:
                pm["sov"] = pm["share_of_voice"].fillna(0)
                present = [n for n in ORDER if n in set(pm["name"])]
                avg_cx, avg_sos = pm["cx_index"].mean(), pm["share_of_search"].mean()
                bubbles = alt.Chart(pm).mark_circle(opacity=0.85, stroke="white", strokeWidth=2).encode(
                    x=alt.X("cx_index:Q", title="Customer experience (CX index, 0–100) →",
                            scale=alt.Scale(zero=False, padding=30)),
                    y=alt.Y("share_of_search:Q", title="Share of search →", axis=alt.Axis(format=".0%"),
                            scale=alt.Scale(zero=False, padding=30)),
                    size=alt.Size("sov:Q", title="Share of voice", scale=alt.Scale(range=[120, 2200]),
                                  legend=alt.Legend(format=".0%", orient="bottom")),
                    color=alt.Color("name:N", scale=color_scale(present), legend=None),
                    tooltip=[alt.Tooltip("name:N", title="Competitor"),
                             alt.Tooltip("cx_index:Q", title="CX index", format=".1f"),
                             alt.Tooltip("share_of_search:Q", title="Share of search", format=".1%"),
                             alt.Tooltip("share_of_voice:Q", title="Share of voice", format=".1%"),
                             alt.Tooltip("news_articles:Q", title="Relevant news"),
                             alt.Tooltip("reviews_scored:Q", title="Reviews scored")],
                )
                labels = alt.Chart(pm).mark_text(align="left", dx=14, dy=-10, fontSize=12).encode(
                    x="cx_index:Q", y="share_of_search:Q", text="name:N")
                rules = (alt.Chart(pd.DataFrame({"x": [avg_cx]})).mark_rule(color=MUTED, strokeDash=[4, 4]).encode(x="x:Q")
                         + alt.Chart(pd.DataFrame({"y": [avg_sos]})).mark_rule(color=MUTED, strokeDash=[4, 4]).encode(y="y:Q"))
                st.altair_chart((rules + bubbles + labels).properties(height=380), width="stretch")
                st.caption("Dashed lines are the market averages. Top-right = in demand and well liked; "
                           "top-left = in demand but frustrating customers. Bubble size = share of voice (news).")
        with right:
            sb = pos[["name", "share_of_voice", "share_of_voice_delta", "share_of_search", "share_of_search_delta",
                      "cx_index", "cx_index_delta", "price_index", "install_growth_pct", "moves"]].copy()
            for c in ("share_of_voice", "share_of_search"):
                sb[c] = sb[c] * 100
                sb[f"{c}_delta"] = sb[f"{c}_delta"] * 100
            sb = sb.sort_values("share_of_search", ascending=False, na_position="last")
            st.dataframe(
                sb, hide_index=True, width="stretch", height=380,
                column_config={
                    "name": "Competitor",
                    "share_of_voice": st.column_config.ProgressColumn("Voice", min_value=0, max_value=100, format="%.0f%%",
                                                                      help="Share of relevant competitor news"),
                    "share_of_voice_delta": st.column_config.NumberColumn("Δ", format="%+.0f pts"),
                    "share_of_search": st.column_config.ProgressColumn("Search", min_value=0, max_value=100, format="%.0f%%",
                                                                       help="Share of Google search interest"),
                    "share_of_search_delta": st.column_config.NumberColumn("Δ", format="%+.1f pts"),
                    "cx_index": st.column_config.NumberColumn("CX", format="%.0f", help="Customer-experience index 0–100"),
                    "cx_index_delta": st.column_config.NumberColumn("Δ", format="%+.0f"),
                    "price_index": st.column_config.NumberColumn("Price idx", format="%.0f",
                                                                 help="Median monthly price of base/bundle plans vs market average (=100). Indicative: depends on which pricing pages are tracked."),
                    "install_growth_pct": st.column_config.NumberColumn("Installs", format="%+.2f%%",
                                                                        help="Play installs growth within the period"),
                    "moves": st.column_config.NumberColumn("Moves", format="%d",
                                                           help="Launch/pricing/partnership news + tracked page and app changes"),
                },
            )
            st.caption("Δ = change vs the previous 4 weeks. Shares built on fewer than 5 articles are noisy.")

        mw = data["mweekly"]
        if not mw.empty:
            mw = mw[mw["competitor"].isin(picked_ids)].copy()
            mw["week_start"] = pd.to_datetime(mw["week_start"])
            if since is not None:
                mw = mw[mw["week_start"] >= since.tz_convert(None)]
            mw["name"] = mw["competitor"].map(name_of)
            c1, c2 = st.columns(2)
            with c1:
                st.subheader("Share of search, weekly")
                d = mw.dropna(subset=["share_of_search"])
                if d.empty:
                    st.info("No search-interest data in this period.")
                else:
                    present = [n for n in ORDER if n in set(d["name"])]  # legend = what is drawn
                    st.altair_chart(
                        alt.Chart(d).mark_line(strokeWidth=2, point=alt.OverlayMarkDef(size=36)).encode(
                            x=alt.X("week_start:T", title=None, axis=alt.Axis(format="%d %b", grid=False)),
                            y=alt.Y("share_of_search:Q", title=None, axis=alt.Axis(format=".0%")),
                            color=alt.Color("name:N", title=None, scale=color_scale(present),
                                            legend=alt.Legend(orient="top")),
                            tooltip=[alt.Tooltip("name:N", title="Competitor"),
                                     alt.Tooltip("week_start:T", title="Week of", format="%d %b %Y"),
                                     alt.Tooltip("share_of_search:Q", title="Share of search", format=".1%"),
                                     alt.Tooltip("search_interest:Q", title="Avg interest", format=".1f")],
                        ).properties(height=260),
                        width="stretch",
                    )
                    st.caption("Google Trends interest, all competitors on one scale.")
            with c2:
                # Article counts, not a share line: with a handful of articles a week, one story
                # swings a share from 0% to 100%. Bar height shows the volume, segments the share.
                st.subheader("Share of voice, weekly")
                d = mw[mw["news_articles"] > 0].copy()
                if d.empty:
                    st.info("No relevant competitor news in this period.")
                else:
                    present = [n for n in ORDER if n in set(d["name"])]
                    # Label bars with our Monday week starts (Vega's week units start on Sunday).
                    d["week"] = d["week_start"].dt.strftime("%d %b")
                    week_order = d.sort_values("week_start")["week"].unique().tolist()
                    st.altair_chart(
                        alt.Chart(d).mark_bar(stroke="white", strokeWidth=2, cornerRadiusTopLeft=2,
                                              cornerRadiusTopRight=2).encode(
                            x=alt.X("week:O", title="Week starting", sort=week_order, axis=alt.Axis(labelAngle=0)),
                            y=alt.Y("news_articles:Q", title="Relevant articles", stack="zero"),
                            color=alt.Color("name:N", title=None, scale=color_scale(present),
                                            legend=alt.Legend(orient="top")),
                            order=alt.Order("name:N"),
                            tooltip=[alt.Tooltip("name:N", title="Competitor"),
                                     alt.Tooltip("week_start:T", title="Week of", format="%d %b %Y"),
                                     alt.Tooltip("news_articles:Q", title="Articles"),
                                     alt.Tooltip("share_of_voice:Q", title="Share of voice", format=".0%")],
                        ).properties(height=260),
                        width="stretch",
                    )
                    st.caption("Relevant news articles per week; each segment is one competitor's share of voice.")
            with st.expander("View weekly shares as a table"):
                st.dataframe(mw.pivot_table(index="week_start", columns="name",
                                            values=["share_of_search", "share_of_voice"]).mul(100).round(1),
                             width="stretch")

        sw = data["swot"]
        st.subheader("SWOT by competitor")
        if not sw.empty:
            sw = sw[sw["competitor"].isin(picked_ids)]
        if sw.empty:
            st.info("No AI SWOTs yet for the selected competitors. Run `ci-scraper sf-enrich`.")
        else:
            ordered = sorted(sw.itertuples(), key=lambda r: ORDER.index(name_of(r.competitor)))
            pick = st.selectbox("Competitor", [name_of(r.competitor) for r in ordered], key="swot_pick")
            row = next(r for r in ordered if name_of(r.competitor) == pick)
            s = json.loads(row.swot) if isinstance(row.swot, str) else row.swot
            if not s:
                st.warning("The SWOT for this competitor could not be parsed.")
            else:
                st.markdown(f"**{s.get('headline', '')}**")
                q1, q2 = st.columns(2)
                for col, key, label in ((q1, "strengths", "💪 Strengths"), (q2, "weaknesses", "⚠️ Weaknesses"),
                                        (q1, "opportunities", "🚀 Opportunities"), (q2, "threats", "🛡️ Threats")):
                    with col.container(border=True):
                        st.markdown(f"**{label}**")
                        st.markdown("\n".join(f"- {x}" for x in s.get(key, [])) or "_None identified._")
                st.caption(f"Written by Snowflake Cortex ({row.model}) from this competitor's metrics, "
                           "complaints, changes and summaries, compared with the market average.")

        with st.expander("How these metrics are defined"):
            st.markdown(
                "- **Share of voice**: relevant news articles about a competitor ÷ all relevant competitor news "
                "(Cortex AI_FILTER decides relevance; market/industry news excluded).\n"
                "- **Share of search**: average Google Trends interest ÷ sum across competitors. All competitors "
                "are fetched in one comparison, so values share one scale.\n"
                "- **CX index (0–100)**: mean of the average review rating (1–5 → 0–100) and average AI sentiment "
                "(−1…+1 → 0–100). Needs ≥ 5 scored reviews. Store reviews skew negative for everyone, so compare "
                "competitors rather than reading absolutes.\n"
                "- **Price index**: median monthly price of base and bundle plans ÷ market average × 100. "
                "Indicative only: it depends on which pricing pages are tracked.\n"
                "- **Moves**: news tagged product launch / pricing & offers / partnership + detected page and app changes.\n"
                "- Source: `MART.COMPETITOR_POSITION` and `MART.COMPETITOR_WEEKLY` in Snowflake."
            )


# =====================================================================================
# Overview
# =====================================================================================
with tab_overview:
    enriched = reviews[reviews["is_enriched"] == True] if not reviews.empty else reviews  # noqa: E712
    # Competitor-level numbers only; market (industry) news lives on the News tab.
    relevant = (news[(news["is_relevant"] == True) & (news["competitor"] != "market")]  # noqa: E712
                if not news.empty else news)
    m1, m2, m3, m4, m5 = st.columns(5)
    m1.metric("Reviews", f"{len(reviews):,}")
    m2.metric("Avg rating", f"{reviews['rating'].mean():.2f} ★" if len(reviews) else "–")
    m3.metric("Negative reviews", f"{(enriched['sentiment'] == 'negative').mean():.0%}" if len(enriched) else "–")
    m4.metric("Relevant news", f"{len(relevant):,}", help="Articles about the selected competitors (not market news)")
    m5.metric("Changes detected", f"{len(changes):,}")

    st.subheader("Scorecard")
    rows = []
    latest_apps = (apps.sort_values("snapshot_date").groupby(["competitor", "store"]).tail(1)
                   if not apps.empty else apps)
    for cid in [c for c, n in NAMES.items() if n in picked]:
        r = reviews[reviews["competitor"] == cid] if not reviews.empty else reviews
        e = enriched[enriched["competitor"] == cid] if not enriched.empty else enriched
        neg_topics = pd.Series(dtype=int)
        if len(e):
            neg = e[e["sentiment"] == "negative"]
            neg_topics = pd.Series([t for ts in neg["topics"].map(as_list) for t in ts if t != "other"])
        a = latest_apps[(latest_apps["competitor"] == cid) & (latest_apps["store"] == "google_play")] \
            if not latest_apps.empty else latest_apps
        rows.append({
            "Competitor": name_of(cid),
            "Reviews": len(r),
            "Avg rating": r["rating"].mean() if len(r) else None,
            "Sentiment": e["sentiment_score"].mean() if len(e) else None,
            "% negative": (e["sentiment"] == "negative").mean() * 100 if len(e) else None,
            "Top complaint": neg_topics.value_counts().index[0] if len(neg_topics) else "–",
            "Reply rate": r["has_reply"].mean() * 100 if len(r) else None,
            "Play rating": a["rating"].iloc[0] if len(a) else None,
            "App version": a["app_version"].iloc[0] if len(a) else "–",
            "News": int((relevant["competitor"] == cid).sum()) if len(relevant) else 0,
            "Changes": int((changes["competitor"] == cid).sum()) if len(changes) else 0,
        })
    score = pd.DataFrame(rows)
    st.dataframe(
        score, hide_index=True, width="stretch",
        column_config={
            "Avg rating": st.column_config.NumberColumn(format="%.2f ★"),
            "Sentiment": st.column_config.NumberColumn(format="%+.2f", help="Average review sentiment, −1 (negative) to +1 (positive)"),
            "% negative": st.column_config.ProgressColumn(min_value=0, max_value=100, format="%.0f%%"),
            "Reply rate": st.column_config.ProgressColumn(min_value=0, max_value=100, format="%.0f%%",
                                                          help="Share of reviews with a developer reply"),
            "Play rating": st.column_config.NumberColumn(format="%.2f ★", help="Latest Google Play store rating"),
        },
    )
    st.caption("Sentiment and topics are scored by Snowflake Cortex AI. "
               "Store reviews over-represent unhappy customers, so compare competitors, not absolutes.")

    st.subheader("This week, in short")
    if weekly.empty:
        st.info("No AI weekly summaries yet. Run `ci-scraper sf-enrich`.")
    else:
        w = weekly[weekly["competitor"].isin(picked_ids)].copy()
        w["week_start"] = pd.to_datetime(w["week_start"])
        for cid in [c for c in NAMES if c in set(w["competitor"])]:
            cw = w[w["competitor"] == cid]
            latest = cw[cw["week_start"] == cw["week_start"].max()]
            with st.expander(f"**{name_of(cid)}** · week of {cw['week_start'].max():%d %b %Y}",
                             expanded=cid == "market"):
                cols = st.columns(2)
                for col, subject, label in ((cols[0], "news", "News"), (cols[1], "reviews", "Customer reviews")):
                    s = latest[latest["subject"] == subject]
                    col.markdown(f"**{label}**" + (f" · {int(s['item_count'].iloc[0])} items" if len(s) else ""))
                    col.markdown(s["summary"].iloc[0] if len(s) else "_Nothing this week._")


# =====================================================================================
# Customer voice
# =====================================================================================
with tab_voice:
    if reviews.empty:
        st.info("No reviews in this period.")
    else:
        st.subheader("Sentiment over time")
        e = reviews[reviews["is_enriched"] == True].copy()  # noqa: E712
        e["week"] = e["reviewed_at"].dt.tz_convert(None).dt.to_period("W-SUN").dt.start_time
        wk = (e.groupby(["week", "competitor_name"])
                .agg(avg_sentiment=("sentiment_score", "mean"), reviews=("review_id", "count"))
                .reset_index())
        wk = wk[wk["reviews"] >= 5]
        present = sorted(wk["competitor_name"].unique(), key=ORDER.index)
        hover = alt.selection_point(nearest=True, on="pointerover", fields=["week"], empty=False)
        base = alt.Chart(wk).encode(
            x=alt.X("week:T", title=None, axis=alt.Axis(format="%d %b", grid=False)),
            y=alt.Y("avg_sentiment:Q", title="Average sentiment (−1 to +1)",
                    scale=alt.Scale(domain=[-1, 1])),
            color=alt.Color("competitor_name:N", title=None, scale=color_scale(present),
                            legend=alt.Legend(orient="top")),
        )
        lines = base.mark_line(strokeWidth=2)
        points = base.mark_point(size=64, filled=True, strokeWidth=0).encode(
            opacity=alt.condition(hover, alt.value(1), alt.value(0)))
        rule = (alt.Chart(wk).transform_pivot("competitor_name", value="avg_sentiment", groupby=["week"])
                .mark_rule(color=MUTED, strokeWidth=1)
                .encode(x="week:T",
                        opacity=alt.condition(hover, alt.value(0.7), alt.value(0)),
                        tooltip=[alt.Tooltip("week:T", title="Week of", format="%d %b %Y")]
                        + [alt.Tooltip(field=n, type="quantitative", format="+.2f") for n in present])
                .add_params(hover))
        zero = alt.Chart(pd.DataFrame({"y": [0]})).mark_rule(color=MUTED, strokeDash=[3, 3]).encode(y="y:Q")
        st.altair_chart((zero + lines + points + rule).properties(height=320), width="stretch")
        st.caption("Weekly average of Cortex AI sentiment (positive +1, neutral/mixed 0, negative −1). "
                   "Weeks with fewer than 5 reviews are hidden.")
        with st.expander("View as table"):
            st.dataframe(wk.pivot(index="week", columns="competitor_name", values="avg_sentiment").round(2),
                         width="stretch")

        left, right = st.columns(2)
        with left:
            st.subheader("What people talk about")
            t = e[["competitor_name", "review_id", "sentiment_score", "topics"]].copy()
            t["topic"] = t["topics"].map(as_list)
            t = t.explode("topic").dropna(subset=["topic"])
            totals = e.groupby("competitor_name")["review_id"].count()
            heat = (t.groupby(["competitor_name", "topic"])
                      .agg(n=("review_id", "count"), sentiment=("sentiment_score", "mean")).reset_index())
            heat["share"] = heat["n"] / heat["competitor_name"].map(totals)
            comp_dom = [n for n in ORDER if n in set(heat["competitor_name"])]
            topic_dom = heat.groupby("topic")["n"].sum().sort_values(ascending=False).index.tolist()
            st.altair_chart(
                alt.Chart(heat).mark_rect(cornerRadius=2, stroke=None).encode(
                    x=alt.X("competitor_name:N", title=None, sort=comp_dom, axis=alt.Axis(labelAngle=-30)),
                    y=alt.Y("topic:N", title=None, sort=topic_dom),
                    color=alt.Color("share:Q", title="Share of reviews",
                                    scale=alt.Scale(range=SEQUENTIAL[MODE]),
                                    legend=alt.Legend(format=".0%", orient="bottom")),
                    tooltip=[alt.Tooltip("competitor_name:N", title="Competitor"),
                             alt.Tooltip("topic:N", title="Topic"),
                             alt.Tooltip("share:Q", title="Share of reviews", format=".0%"),
                             alt.Tooltip("n:Q", title="Reviews"),
                             alt.Tooltip("sentiment:Q", title="Avg sentiment", format="+.2f")],
                ).properties(height=320),
                width="stretch",
            )
            st.caption("Share of each competitor's reviews that mention a topic (a review can have several).")
        with right:
            st.subheader("How people feel about each aspect")
            if aspects.empty:
                st.info("No aspect sentiment in this period.")
            else:
                ah = (aspects.groupby(["competitor_name", "aspect"])
                             .agg(score=("aspect_score", "mean"), n=("aspect_score", "count")).reset_index())
                ah = ah[ah["n"] >= 5]
                comp_dom = [n for n in ORDER if n in set(ah["competitor_name"])]
                st.altair_chart(
                    alt.Chart(ah).mark_rect(cornerRadius=2).encode(
                        x=alt.X("competitor_name:N", title=None, sort=comp_dom, axis=alt.Axis(labelAngle=-30)),
                        y=alt.Y("aspect:N", title=None),
                        color=alt.Color("score:Q", title="Avg sentiment",
                                        scale=alt.Scale(domain=[-1, 0, 1], range=DIVERGING[MODE],
                                                        interpolate="lab"),
                                        legend=alt.Legend(orient="bottom")),
                        tooltip=[alt.Tooltip("competitor_name:N", title="Competitor"),
                                 alt.Tooltip("aspect:N", title="Aspect"),
                                 alt.Tooltip("score:Q", title="Avg sentiment", format="+.2f"),
                                 alt.Tooltip("n:Q", title="Reviews mentioning it")],
                    ).properties(height=320),
                    width="stretch",
                )
                st.caption("Red = negative, grey = neutral, blue = positive. Cells need ≥ 5 mentions.")
        with st.expander("View topic and aspect tables"):
            c1, c2 = st.columns(2)
            c1.dataframe(heat.pivot(index="topic", columns="competitor_name", values="share")
                         .mul(100).round(0), width="stretch")
            if not aspects.empty:
                c2.dataframe(ah.pivot(index="aspect", columns="competitor_name", values="score").round(2),
                             width="stretch")

        st.subheader("Read the reviews")
        r1, r2, r3, r4 = st.columns([1.2, 1.2, 1, 2])
        topics_all = sorted({tp for ts in e["topics"].map(as_list) for tp in ts})
        topic_pick = r1.selectbox("Topic", ["Any"] + topics_all)
        senti_pick = r2.selectbox("Sentiment", ["Any", "negative", "mixed", "neutral", "positive"])
        rating_pick = r3.selectbox("Rating", ["Any", 1, 2, 3, 4, 5])
        text_pick = r4.text_input("Text contains")
        rv = reviews.copy()
        rv["topics_list"] = rv["topics"].map(as_list)
        if topic_pick != "Any":
            rv = rv[rv["topics_list"].map(lambda ts: topic_pick in ts)]
        if senti_pick != "Any":
            rv = rv[rv["sentiment"] == senti_pick]
        if rating_pick != "Any":
            rv = rv[rv["rating"] == rating_pick]
        if text_pick:
            rv = rv[rv["review_text"].fillna("").str.contains(text_pick, case=False, regex=False)]
        rv = rv.sort_values("reviewed_at", ascending=False)
        st.caption(f"{len(rv):,} reviews match" + (" · showing the newest 500" if len(rv) > 500 else ""))
        st.dataframe(
            rv.head(500)[["reviewed_at", "competitor_name", "store", "rating", "sentiment", "topics_list",
                          "review_text", "has_reply"]],
            hide_index=True, width="stretch",
            column_config={
                "reviewed_at": st.column_config.DatetimeColumn("Date", format="D MMM YYYY"),
                "competitor_name": "Competitor", "store": "Store",
                "rating": st.column_config.NumberColumn("Rating", format="%d ★"),
                "sentiment": "Sentiment", "topics_list": st.column_config.ListColumn("Topics"),
                "review_text": st.column_config.TextColumn("Review", width="large"),
                "has_reply": st.column_config.CheckboxColumn("Replied"),
            },
        )


# =====================================================================================
# Pricing
# =====================================================================================
with tab_pricing:
    if prices.empty:
        st.info("No prices extracted yet. Add pricing pages as `web_page` sources and run `sf-enrich`.")
    else:
        p = prices.copy()
        st.caption("Plans and prices read from competitors' own pricing pages by Cortex AI, "
                   "refreshed when a page changes. Network capacity fee and taxes "
                   "may be extra; see details.")
        k1, k2, k3 = st.columns(3)
        k1.metric("Plans tracked", f"{len(p):,}")
        k2.metric("Competitors with prices", p["competitor"].nunique())
        k3.metric("Pages", p["page_url"].nunique())

        sym = currency_symbol(p["currency"] if "currency" in p else [])
        unit_label = sym.strip() or "Price"
        st.subheader("Price per month, every plan")
        paid = p[p["price_per_month"] > 0]  # log scale; free (0) plans are listed below
        present = [n for n in ORDER if n in set(paid["competitor_name"])]
        st.altair_chart(
            alt.Chart(paid).mark_circle(size=90, opacity=0.85, stroke="white", strokeWidth=1).encode(
                x=alt.X("price_per_month:Q", title=f"{unit_label} per month (log scale)", scale=alt.Scale(type="log", nice=False)),
                y=alt.Y("competitor_name:N", title=None, sort=present),
                yOffset=alt.YOffset("jitter:Q"),
                color=alt.Color("competitor_name:N", scale=color_scale(present), legend=None),
                tooltip=[alt.Tooltip("competitor_name:N", title="Competitor"),
                         alt.Tooltip("plan_name:N", title="Plan"),
                         alt.Tooltip("price:Q", title=f"Price ({unit_label})", format=",.2f"),
                         alt.Tooltip("period:N", title="Billed per"),
                         alt.Tooltip("price_per_month:Q", title=f"{unit_label} / month", format=",.2f"),
                         alt.Tooltip("details:N", title="Details")],
            ).transform_calculate(jitter="random()").properties(height=60 + 60 * len(present)),
            width="stretch",
        )
        free = len(p) - len(paid)
        st.caption("Each dot is one plan, converted to its monthly cost; hover for details."
                   + (f" {free} free/zero-cost plan(s) are not plotted." if free else ""))

        flags = value_flags(p.assign(competitor=p["competitor_name"]))
        if not flags.empty:
            st.subheader("⚠️ Longer plans that cost more per month")
            st.caption("Same plan, longer billing period, higher monthly cost than paying monthly: "
                       "a pricing gap worth pointing out to customers.")
            st.dataframe(
                flags, hide_index=True, width="stretch",
                column_config={
                    "competitor": "Competitor", "base_plan": "Plan", "plan_name": "Longer plan",
                    "period_months": st.column_config.NumberColumn("Months", format="%d"),
                    "price": st.column_config.NumberColumn("Price", format=f"{sym}%.0f"),
                    "price_per_month": st.column_config.NumberColumn(f"{unit_label} / month", format=f"{sym}%.0f"),
                    "monthly_price": st.column_config.NumberColumn("Monthly plan", format=f"{sym}%.0f"),
                    "premium_pct": st.column_config.NumberColumn("Premium", format="+%.0f%%"),
                },
            )

        st.subheader("All plans")
        q1, q2 = st.columns([1, 2])
        period_pick = q1.selectbox("Billing period", ["Any"] + sorted(p["period_months"].dropna().unique().tolist()),
                                   format_func=lambda m: m if m == "Any" else f"{m:g} month(s)")
        name_pick = q2.text_input("Plan name contains")
        pv = p
        if period_pick != "Any":
            pv = pv[pv["period_months"] == period_pick]
        if name_pick:
            pv = pv[pv["plan_name"].str.contains(name_pick, case=False, regex=False)]
        st.dataframe(
            pv.sort_values(["competitor_name", "price_per_month"])[
                ["competitor_name", "plan_name", "price", "period", "price_per_month", "details", "page_url"]],
            hide_index=True, width="stretch",
            column_config={
                "competitor_name": "Competitor", "plan_name": "Plan",
                "price": st.column_config.NumberColumn("Price", format=f"{sym}%.2f"),
                "period": "Billed per",
                "price_per_month": st.column_config.NumberColumn(f"{unit_label} / month", format=f"{sym}%.2f"),
                "details": st.column_config.TextColumn("Details", width="large"),
                "page_url": st.column_config.LinkColumn("Source", display_text="page"),
            },
        )

    pages = data["pages"]
    if not pages.empty:
        changed = pages[(pages["version_no"] > 1) & pages["change_summary"].notna()]
        if not changed.empty:
            st.subheader("What changed on competitor pages")
            for row in changed.sort_values("valid_from", ascending=False).itertuples():
                with st.expander(f"{name_of(row.competitor)} · {row.page_title or row.page_url} · "
                                 f"{to_utc(pd.Series([row.valid_from])).iloc[0]:%d %b %Y}"):
                    st.markdown(row.change_summary)


# =====================================================================================
# News & changes
# =====================================================================================
with tab_news:
    st.subheader("Change log")
    if changes.empty:
        st.info("No changes detected in this period.")
    else:
        cl = changes.sort_values("detected_at", ascending=False).copy()
        cl["event"] = cl["event_type"].map(lambda e: EVENT_LABELS.get(e, e))
        cl["change"] = cl["old_value"].map(jtext) + " → " + cl["new_value"].map(jtext)
        st.dataframe(
            cl[["detected_at", "competitor_name", "event", "change", "entity_key"]],
            hide_index=True, width="stretch",
            column_config={
                "detected_at": st.column_config.DatetimeColumn("Detected", format="D MMM YYYY HH:mm"),
                "competitor_name": "Competitor", "event": "Event", "change": "Old → new",
                "entity_key": st.column_config.TextColumn("What", width="medium"),
            },
        )

    st.subheader("News")
    if news.empty:
        st.info("No news in this period.")
    else:
        n1, n2, n3 = st.columns([1, 1.5, 2])
        only_relevant = n1.toggle("Relevant only", value=True,
                                  help="Cortex AI_FILTER: is the article really about this competitor or market?")
        news_topics = sorted({tp for ts in news["topics"].map(as_list) for tp in ts})
        ntopic = n2.selectbox("Topic", ["Any"] + news_topics, key="news_topic")
        ntext = n3.text_input("Headline contains", key="news_text")
        nv = news.copy()
        nv["topics_list"] = nv["topics"].map(as_list)
        if only_relevant:
            nv = nv[nv["is_relevant"] == True]  # noqa: E712
        if ntopic != "Any":
            nv = nv[nv["topics_list"].map(lambda ts: ntopic in ts)]
        if ntext:
            nv = nv[nv["title"].fillna("").str.contains(ntext, case=False, regex=False)]
        st.caption(f"{len(nv):,} articles")
        st.dataframe(
            nv.sort_values("published_at", ascending=False)[
                ["published_at", "competitor_name", "title", "publisher", "topics_list", "sentiment", "article_url"]],
            hide_index=True, width="stretch",
            column_config={
                "published_at": st.column_config.DatetimeColumn("Published", format="D MMM YYYY"),
                "competitor_name": "About", "title": st.column_config.TextColumn("Headline", width="large"),
                "publisher": "Publisher", "topics_list": st.column_config.ListColumn("Topics"),
                "sentiment": "Tone", "article_url": st.column_config.LinkColumn("Link", display_text="open"),
            },
        )

    if not weekly.empty:
        st.subheader("Weekly news digest")
        wn = weekly[(weekly["subject"] == "news") & weekly["competitor"].isin(picked_ids)].copy()
        wn["week_start"] = pd.to_datetime(wn["week_start"])
        weeks = sorted(wn["week_start"].unique(), reverse=True)
        if weeks:
            wpick = st.selectbox("Week", weeks, format_func=lambda d: f"Week of {pd.Timestamp(d):%d %b %Y}")
            for row in wn[wn["week_start"] == wpick].sort_values(
                    "competitor", key=lambda s: s.map(lambda c: ORDER.index(name_of(c)))).itertuples():
                st.markdown(f"**{name_of(row.competitor)}** · {row.item_count} articles")
                st.markdown(row.summary)


# =====================================================================================
# Data health
# =====================================================================================
with tab_health:
    q = data["quality"]
    st.subheader("Data-quality checks")
    if q.empty:
        st.info("No check results stored yet. Run `ci-scraper sf-check`.")
    else:
        q = q.copy()
        q["Status"] = q["status"].map(lambda s: " ".join(STATUS.get(s, ("", s))))
        counts = q["status"].value_counts()
        h1, h2, h3, h4 = st.columns(4)
        h1.metric("✅ Passed", int(counts.get("PASS", 0)))
        h2.metric("⚠️ Warnings", int(counts.get("WARN", 0)))
        h3.metric("❌ Failed", int(counts.get("FAIL", 0)) + int(counts.get("ERROR", 0)))
        h4.metric("Checked", f"{to_utc(q['checked_at']).max():%d %b %H:%M} UTC")
        order = {"FAIL": 0, "ERROR": 1, "WARN": 2, "PASS": 3}
        st.dataframe(
            q.sort_values("status", key=lambda s: s.map(order))[["Status", "check_name", "severity", "violations", "message"]],
            hide_index=True, width="stretch",
            column_config={"check_name": "Check", "severity": "Severity", "violations": "Violations",
                           "message": st.column_config.TextColumn("Detail", width="large")},
        )

    left, right = st.columns(2)
    with left:
        st.subheader("Freshness by source")
        fr = data["freshness"].copy()
        if not fr.empty:
            fr["last_collected"] = to_utc(fr["last_collected"])
            fr["hours_ago"] = (pd.Timestamp.now(tz="UTC") - fr["last_collected"]).dt.total_seconds() / 3600
            st.dataframe(
                fr.sort_values("hours_ago", ascending=False)[
                    ["source_id", "competitor_name", "record_type", "records", "last_collected", "hours_ago"]],
                hide_index=True, width="stretch", height=360,
                column_config={
                    "source_id": "Source", "competitor_name": "Competitor", "record_type": "Type",
                    "records": "Rows", "last_collected": st.column_config.DatetimeColumn("Last collected", format="D MMM HH:mm"),
                    "hours_ago": st.column_config.NumberColumn("Hours ago", format="%.0f"),
                },
            )
            st.caption("Web pages are stored only when their text changes, so older dates there are normal.")
    with right:
        st.subheader("Recent scraper runs")
        st.dataframe(
            data["runs"], hide_index=True, width="stretch", height=360,
            column_config={
                "run_id": "Run", "started_at": st.column_config.DatetimeColumn("Started", format="D MMM HH:mm"),
                "finished_at": st.column_config.DatetimeColumn("Finished", format="D MMM HH:mm"),
                "total_records": "Records", "failed_sources": "Failed sources",
            },
        )

    st.subheader("AI enrichment")
    allr, alln = data["reviews"], data["news"]
    c1, c2, c3 = st.columns(3)
    if not allr.empty:
        with_text = allr[allr["review_text"].fillna("").str.strip().str.len() >= 3]
        c1.metric("Reviews scored", f"{with_text['is_enriched'].mean():.0%}", help="Reviews with text that have AI sentiment and topics")
    if not alln.empty:
        c2.metric("News scored", f"{alln['is_enriched'].mean():.0%}")
    if not data["refresh"].empty:
        c3.metric("Last AI refresh", f"{to_utc(data['refresh']['logged_at']).max():%d %b %H:%M} UTC")
        with st.expander("Refresh log"):
            st.dataframe(data["refresh"], hide_index=True, width="stretch")

st.divider()
st.caption(f"Streamlit {st.__version__} · pandas {pd.__version__} · altair {alt.__version__}")
