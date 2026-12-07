"""
dashboard.py - Part 5: live Streamlit dashboard

Reads the `edits` and `edit_bursts` tables and refreshes itself every
10 seconds (no manual reload).

Local:     streamlit run dashboard.py
Deployed:  Streamlit Community Cloud, with DATABASE_URL set in the app's secrets.
"""
import os

import altair as alt
import pandas as pd
import psycopg
import streamlit as st
from dotenv import load_dotenv

load_dotenv()

REFRESH = "10s"
WIKI_NAMES = {
    "enwiki": "English", "frwiki": "French", "eswiki": "Spanish",
    "dewiki": "German", "zhwiki": "Chinese",
}

# ---------------------------------------------------------------- colors
# Colorblind-safe colors from the Okabe-Ito palette. Each language keeps the
# same color in every chart, so the charts read as one system.
LANG_ORDER = ["English", "French", "Spanish", "German", "Chinese"]
LANG_COLORS = ["#0072B2", "#E69F00", "#009E73", "#CC79A7", "#D55E00"]
LANG_SCALE = alt.Scale(domain=LANG_ORDER, range=LANG_COLORS)

# Human vs. bot is a different question, so it uses colors that are not
# language colors: dark vs. light, readable with any type of color vision.
EDITOR_SCALE = alt.Scale(domain=["Human", "Bot"], range=["#5A5A5A", "#EEDD99"])
CHART_HEIGHT = 300

st.set_page_config(page_title="WikiEdits: live Wikipedia edit bursts", layout="wide")


def database_url() -> str:
    try:
        return st.secrets["DATABASE_URL"]        # Streamlit Cloud
    except Exception:
        return os.environ["DATABASE_URL"]        # local .env


@st.cache_resource
def get_conn():
    return psycopg.connect(database_url(), autocommit=True, connect_timeout=10)


def query(sql: str) -> pd.DataFrame:
    """Run a query; reconnect once if the connection was dropped."""
    for attempt in range(2):
        try:
            with get_conn().cursor() as cur:
                cur.execute(sql)
                cols = [d.name for d in cur.description]
                df = pd.DataFrame(cur.fetchall(), columns=cols)
                # Charts would otherwise convert times to the viewer's local time.
                # Strip the time zone (values stay UTC) so every time shown is UTC.
                for c in df.columns:
                    if c in ("minute", "detected_at", "first_edit_at", "latest"):
                        df[c] = pd.to_datetime(df[c], utc=True).dt.tz_localize(None)
                return df
        except psycopg.OperationalError:
            get_conn.clear()
            if attempt == 1:
                raise


def add_language(df: pd.DataFrame) -> pd.DataFrame:
    if not df.empty and "wiki" in df:
        df["language"] = df["wiki"].map(WIKI_NAMES).fillna(df["wiki"])
    return df


BURST_DOT_PX = 26      # diameter of the largest burst dot in px (size 500 = area, so d = 2*sqrt(500/pi) ≈ 25)
BURST_CHART_PX = (380, CHART_HEIGHT)   # approx. plot width and height
ROW_SPACING_D = 1.5    # rows are this many dot diameters apart (center to center)


def stack_bursts(df: pd.DataFrame) -> pd.DataFrame:
    """Give each burst a row ("level") so dots never overlap.

    Dots start on the bottom row. If a new dot would overlap one already on that
    row (closer in time than one dot width), it moves up a row. Rows are 1.5 dot
    diameters apart.
    """
    df = df.sort_values("detected_at").reset_index(drop=True)
    times = df["detected_at"]
    span_s = max((times.max() - times.min()).total_seconds(), 600)
    overlap_s = span_s * BURST_DOT_PX / BURST_CHART_PX[0]
    placed, levels = [], []
    for ts in times:
        s = ts.timestamp()
        taken = {lv for (ps, lv) in placed if abs(ps - s) < overlap_s}
        level = 0
        while level in taken:
            level += 1
        placed.append((s, level))
        levels.append(level)
    df["level"] = levels
    return df


# ---------------------------------------------------------------- header
st.title("WikiEdits: live Wikipedia edit bursts")
st.caption(
    "Live edits to articles on the English, French, Spanish, German and Chinese Wikipedias, "
    "streamed from Wikimedia through Kafka into Postgres. A **burst** is 5+ human edits to one "
    "article within 10 minutes from at least 2 different editors, often a sign of breaking news "
    "or an edit war. Times are UTC."
)


@st.fragment(run_every=REFRESH)
def live_view():
    # ------------------------------------------------------------ summary numbers
    kpi = query("""
        SELECT
          count(*) FILTER (WHERE event_time > now() - interval '10 minutes')           AS edits_10m,
          count(*) FILTER (WHERE event_time > now() - interval '60 minutes')           AS edits_60m,
          count(*) FILTER (WHERE event_time > now() - interval '60 minutes' AND is_bot) AS bots_60m,
          percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM ingested_at - event_time))
            FILTER (WHERE ingested_at > now() - interval '10 minutes')                 AS lag_s,
          max(event_time)                                                              AS latest
        FROM edits
        WHERE event_time > now() - interval '60 minutes'
    """).iloc[0]
    bursts_24h = int(query("""
        SELECT count(*) AS n FROM edit_bursts WHERE detected_at > now() - interval '24 hours'
    """).iloc[0]["n"])

    edits_10m = int(kpi["edits_10m"] or 0)
    edits_60m = int(kpi["edits_60m"] or 0)
    bot_share = (int(kpi["bots_60m"] or 0) / edits_60m) if edits_60m else 0
    lag = kpi["lag_s"]

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Edits, last 10 min", f"{edits_10m:,}")
    c2.metric("Edits per minute", f"{edits_10m / 10:.1f}")
    c3.metric("Bot share, last hour", f"{bot_share:.0%}")
    c4.metric("Bursts, last 24 h", f"{bursts_24h}")
    if pd.isna(lag):
        lag_text = "–"
    elif float(lag) < 1:
        lag_text = "under 1 s"   # clock differences make sub-second values unreliable
    else:
        lag_text = f"{float(lag):.1f} s"
    c5.metric("Pipeline lag (median)", lag_text,
              help="Time from the edit on Wikipedia to the row being saved in the database")

    if edits_60m == 0:
        st.warning("No edits in the last hour. Is the producer running?")
        return

    # ------------------------------------------------------------ charts row 1
    left, right = st.columns(2)

    per_min = add_language(query("""
        SELECT date_trunc('minute', event_time) AS minute, wiki, count(*) AS edits
        FROM edits
        WHERE event_time > now() - interval '60 minutes'
          AND event_time < date_trunc('minute', now())      -- skip the unfinished minute
        GROUP BY 1, 2 ORDER BY 1
    """))
    with left:
        st.subheader("Edits per minute, by language")
        st.altair_chart(
            alt.Chart(per_min).mark_line(point=True).encode(
                x=alt.X("minute:T", title="Time (UTC)", axis=alt.Axis(format="%H:%M")),
                y=alt.Y("edits:Q", title="Edits per minute"),
                color=alt.Color("language:N", title="Language", scale=LANG_SCALE),
                tooltip=["language", alt.Tooltip("minute:T", format="%H:%M"), "edits"],
            ).properties(height=CHART_HEIGHT),
        )

    bots = add_language(query("""
        SELECT wiki, CASE WHEN is_bot THEN 'Bot' ELSE 'Human' END AS editor,
               count(*) AS edits,
               count(*)::float / sum(count(*)) OVER (PARTITION BY wiki) AS share
        FROM edits
        WHERE event_time > now() - interval '60 minutes'
        GROUP BY 1, 2
    """))
    with right:
        st.subheader("Share of human vs. bot edits, last hour")
        st.altair_chart(
            alt.Chart(bots).mark_bar().encode(
                y=alt.Y("language:N", title=None, sort=LANG_ORDER,
                        scale=alt.Scale(paddingInner=0.35)),   # even gaps between bars
                x=alt.X("share:Q", title="Share of edits", stack="normalize",
                        axis=alt.Axis(format="%")),
                color=alt.Color("editor:N", title="Edited by", scale=EDITOR_SCALE),
                order=alt.Order("editor:N", sort="descending"),   # Human first, then Bot
                tooltip=["language", "editor",
                         alt.Tooltip("share:Q", title="share", format=".0%"),
                         alt.Tooltip("edits:Q", title="edits")],
            ).properties(height=CHART_HEIGHT),
        )

    # ------------------------------------------------------------ charts row 2
    left, right = st.columns(2)

    top = add_language(query("""
        SELECT wiki, page_title, count(*) AS edits,
               count(DISTINCT editor_hash) AS editors
        FROM edits
        WHERE event_time > now() - interval '30 minutes' AND NOT is_bot
        GROUP BY 1, 2
        ORDER BY edits DESC, editors DESC
        LIMIT 10
    """))
    with left:
        st.subheader("Most-edited articles, last 30 min (human edits)")
        if top.empty:
            st.info("No human edits yet.")
        else:
            top["article"] = top["page_title"] + "  (" + top["language"] + ")"
            st.altair_chart(
                alt.Chart(top).mark_bar().encode(
                    y=alt.Y("article:N", title=None, sort="-x", axis=alt.Axis(labelLimit=240)),
                    x=alt.X("edits:Q", title="Edits"),
                    color=alt.Color("language:N", title="Language", scale=LANG_SCALE),
                    tooltip=["page_title", "language", "edits", "editors"],
                ).properties(height=CHART_HEIGHT),
            )

    bursts = add_language(query("""
        SELECT detected_at, wiki, page_title, edit_count, distinct_editors, page_url
        FROM edit_bursts
        WHERE detected_at > now() - interval '24 hours'
        ORDER BY detected_at DESC
    """))
    with right:
        st.subheader("Bursts over time, last 24 h")
        if bursts.empty:
            st.info("No bursts detected yet. They appear here as they happen.")
        else:
            stacked = stack_bursts(bursts)
            # one row = 1.5 dot diameters; bottom row sits just above the axis
            rows_visible = BURST_CHART_PX[1] / (ROW_SPACING_D * BURST_DOT_PX)
            top = max(rows_visible - 0.6, stacked["level"].max() + 0.6)
            st.altair_chart(
                alt.Chart(stacked).mark_circle(opacity=0.85).encode(
                    x=alt.X("detected_at:T", title="Time detected (UTC)",
                            axis=alt.Axis(format="%H:%M"), scale=alt.Scale(padding=20)),
                    y=alt.Y("level:Q", axis=None, scale=alt.Scale(domain=[-0.6, top])),
                    # bigger dot = more edits (exact count in the hover tooltip)
                    size=alt.Size("edit_count:Q", legend=None, scale=alt.Scale(range=[80, 500])),
                    color=alt.Color("language:N", title="Language", scale=LANG_SCALE),
                    tooltip=["page_title", "language", "edit_count", "distinct_editors",
                             alt.Tooltip("detected_at:T", format="%H:%M:%S")],
                ).properties(height=CHART_HEIGHT),
            )

    # ------------------------------------------------------------ Part 4 result
    st.subheader("Latest burst alerts")
    if bursts.empty:
        st.info("Waiting for the first burst.")
    else:
        st.dataframe(
            bursts[["detected_at", "language", "page_title", "edit_count",
                    "distinct_editors", "page_url"]].head(20),
            hide_index=True,
            column_config={
                "detected_at": st.column_config.DatetimeColumn("Detected (UTC)", format="HH:mm:ss"),
                "language": "Language",
                "page_title": "Article",
                "edit_count": "Edits",
                "distinct_editors": "Editors",
                "page_url": st.column_config.LinkColumn("Link", display_text="open"),
            },
        )

    latest = kpi["latest"]
    st.caption(f"Latest edit received: {latest:%H:%M:%S} UTC · refreshes every {REFRESH}")


live_view()
