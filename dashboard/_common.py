"""Shared by the dashboard pages (ADR-0040): where the serving tables are, the stamps, one chart style.

The pages read only what ``fetch_serving.py`` downloaded: the serving tables' run named by each LATEST pointer.
A table that isn't there (not exported yet) gives ``None``, and the page says so instead of failing the build.
"""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import plotly.graph_objects as go
import plotly.io as pio
from plotly.offline import get_plotlyjs_version

DATA = Path(os.environ.get("GH_DASHBOARD_DATA", Path(__file__).parent / "data"))
BUILT_AT = datetime.now(UTC)

# The validated reference palette (categorical slots in fixed order; status colours only for status).
SERIES = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
NEUTRAL = "#9c9c9c"
STATUS = {"good": "#0aac23", "warning": "#fbb315", "serious": "#f18a59", "critical": "#dc3c3d"}
INK, INK_2, GRID, AXIS = "#191919", "#666666", "#e7e7e7", "#c2c2c2"

pio.templates["gh"] = go.layout.Template(
    layout=dict(
        # A named font first: Plotly measures legend and label text in SVG, and with only `system-ui` the
        # measurement came out empty in a browser (legend names cut to one letter, bar labels dropped).
        font=dict(family='"Source Sans Pro", "Segoe UI", Arial, sans-serif', color=INK, size=13),
        colorway=SERIES,
        paper_bgcolor="#ffffff",
        plot_bgcolor="#ffffff",
        xaxis=dict(gridcolor=GRID, linecolor=AXIS, tickfont=dict(color=INK_2), zeroline=False),
        yaxis=dict(gridcolor=GRID, linecolor=AXIS, tickfont=dict(color=INK_2), zeroline=False),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0, font=dict(color=INK_2)),
        margin=dict(l=50, r=20, t=40, b=40),
        hovermode="x unified",
    )
)
pio.templates.default = "gh"

# Quarto runs cells with IPython showing *every* expression's value, so each `fig.update_layout(...)` (which returns
# the figure) drew the chart again: 5 copies of one chart in the first build. Show only a cell's last expression.
try:
    from IPython import get_ipython

    if get_ipython() is not None:
        get_ipython().ast_node_interactivity = "last_expr"
except ImportError:
    pass


def table(name: str) -> str | None:
    """A FROM clause for the table's Parquet files, or None if the table wasn't exported."""
    files = list((DATA / name).glob("*.parquet"))
    return f"read_parquet('{DATA / name}/*.parquet')" if files else None


def sql(query: str):
    return duckdb.sql(query).df()


def runs() -> dict[str, str]:
    path = DATA / "_runs.json"
    return json.loads(path.read_text()) if path.exists() else {}


def data_as_of(*tables: str) -> str:
    """The export run of the given tables (run ids start with the export time, ``YYYYmmddTHHMMSS``)."""
    ids = [runs().get(t) for t in tables]
    stamps = sorted(datetime.strptime(i[:15], "%Y%m%dT%H%M%S") for i in ids if i)
    return f"{stamps[0]:%Y-%m-%d %H:%M} UTC" if stamps else "not exported yet"


def stamp(*tables: str) -> str:
    return f"Data as of {data_as_of(*tables)} · site built {BUILT_AT:%Y-%m-%d %H:%M} UTC"


# 16 event types are too many colours: the six groups the story needs, in fixed slot order.
TYPE_GROUPS = {
    "PushEvent": "Push",
    "PullRequestEvent": "Pull requests",
    "PullRequestReviewEvent": "Pull requests",
    "PullRequestReviewCommentEvent": "Pull requests",
    "IssuesEvent": "Issues & comments",
    "IssueCommentEvent": "Issues & comments",
    "WatchEvent": "Stars",
    "CreateEvent": "Create / delete",
    "DeleteEvent": "Create / delete",
}
GROUP_ORDER = ["Push", "Pull requests", "Issues & comments", "Stars", "Create / delete", "Other"]
GROUP_COLOR = dict(zip(GROUP_ORDER[:-1], SERIES, strict=False)) | {"Other": NEUTRAL}


def group_case(column: str = "event_type") -> str:
    whens = " ".join(f"WHEN '{t}' THEN '{g}'" for t, g in TYPE_GROUPS.items())
    return f"CASE {column} {whens} ELSE 'Other' END"


_plotly_loaded = False  # one kernel per page: the first chart of each page loads plotly.js
PLOTLY_JS = f"https://cdn.plot.ly/plotly-{get_plotlyjs_version()}.min.js"  # the version plotly.py was built for

# Draw only once the page can measure text. A Quarto dashboard keeps the page hidden while it lays out the cards;
# a chart drawn then measures every label as 0 px wide, and Plotly caches those sizes (legend names overlapping,
# bar labels dropped). The check: an SVG text node must have a width before Plotly.newPlot runs.
_DRAW = """<div id="{id}" class="html-fill-item" style="height:100%;width:100%;min-height:250px"></div>
<script>(function () {{
  var fig = {fig};
  function measurable() {{
    var svg = document.createElementNS("http://www.w3.org/2000/svg", "svg"), t = document.createElementNS(svg.namespaceURI, "text");
    t.textContent = "measure"; svg.appendChild(t); document.body.appendChild(svg);
    var ok = t.getComputedTextLength() > 0; svg.remove(); return ok;
  }}
  function draw() {{
    if (!window.Plotly || !measurable()) {{ return setTimeout(draw, 50); }}
    Plotly.newPlot("{id}", fig.data, fig.layout, {{displaylogo: false, responsive: true}});
  }}
  if (document.readyState === "complete") {{ draw(); }} else {{ window.addEventListener("load", draw); }}
}})();</script>"""


class _Chart:
    def __init__(self, html: str):
        self.html = html

    def _repr_html_(self) -> str:
        return self.html


def chart(fig: go.Figure) -> _Chart:
    """A figure as HTML: plotly.js from its CDN once per page (inlined it's 4.6 MB a page), drawn when the page can
    measure text (see _DRAW)."""
    global _plotly_loaded, _n
    _n = globals().get("_n", 0) + 1
    html = _DRAW.format(id=f"chart-{_n}", fig=fig.to_json())
    if not _plotly_loaded:
        html = f'<script src="{PLOTLY_JS}" charset="utf-8"></script>\n' + html
        _plotly_loaded = True
    return _Chart(html)
