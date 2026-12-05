"""Stage 6b - charts and the static dashboard.

Reads the warehouse and writes:
  output/charts/*.png      five charts
  output/dashboard.html    one page with the headline numbers, the charts and
                           the anomaly table (charts embedded, so the file opens
                           on its own)
  output/summary.json      every headline number the README quotes
The page says clearly that the data is simulated.
"""
from __future__ import annotations

import base64
import json
import sqlite3
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from common.paths import (CHARTS_DIR, OUTPUT_DIR, WAREHOUSE_DB, ensure_dirs, rel)

SECTION_COLORS = {"A": "#2563eb", "B": "#0f766e", "C": "#b45309", "D": "#7c3aed"}


def save(fig, name: str) -> Path:
    path = CHARTS_DIR / name
    fig.tight_layout()
    fig.savefig(path, dpi=140)
    plt.close(fig)
    return path


def chart_occupancy_by_hour(insights: dict) -> Path:
    by_hour = pd.DataFrame(insights["by_hour"])
    peak_hours = {h["hour"] for h in insights["peak_hours"]}
    fig, ax = plt.subplots(figsize=(9, 3.6))
    colors = ["#b45309" if h in peak_hours else "#94a3b8" for h in by_hour["hour_of_day"]]
    ax.bar(by_hour["hour_of_day"], by_hour["occupancy_rate"] * 100, color=colors)
    ax.set_xlabel("hour of day")
    ax.set_ylabel("occupancy %")
    ax.set_title("Average occupancy by hour of day (peak hours in orange)")
    ax.set_xticks(range(0, 24, 2))
    ax.grid(axis="y", alpha=0.3)
    return save(fig, "occupancy_by_hour.png")


def chart_section_usage(insights: dict) -> Path:
    usage = pd.DataFrame(insights["sections"]).sort_values("section")
    fig, ax = plt.subplots(figsize=(6.4, 3.2))
    ax.bar(usage["section"], usage["utilization"] * 100,
           color=[SECTION_COLORS[s] for s in usage["section"]])
    for x, (_, row) in enumerate(usage.iterrows()):
        ax.text(x, row["utilization"] * 100 + 1, f"{row['utilization'] * 100:.1f}%", ha="center", fontsize=9)
    ax.set_ylabel("utilisation %")
    ax.set_title("How much of each section is used over the week")
    ax.set_ylim(0, max(usage["utilization"] * 100) * 1.25)
    ax.grid(axis="y", alpha=0.3)
    return save(fig, "section_usage.png")


def chart_busiest_day(conn: sqlite3.Connection, insights: dict) -> Path:
    windows = pd.read_sql_query("SELECT * FROM windows_15m", conn, parse_dates=["window_start"])
    busiest_day = pd.to_datetime(insights["occupancy"]["max_rate_window"]).date()
    day = windows[windows["window_start"].dt.date == busiest_day]
    fig, ax = plt.subplots(figsize=(9, 3.6))
    for section, group in day.groupby("section"):
        ax.plot(group["window_start"], group["occupancy_rate"] * 100,
                label=f"section {section}", color=SECTION_COLORS.get(section, "#333"), linewidth=1.4)
    ax.set_ylabel("occupancy %")
    ax.set_title(f"Occupancy every 15 minutes on the busiest day ({busiest_day})")
    ax.legend(ncol=4, fontsize=8, loc="upper left")
    ax.grid(alpha=0.3)
    fig.autofmt_xdate()
    return save(fig, "busiest_day.png")


def chart_dwell(insights: dict) -> Path:
    dwell = pd.DataFrame(insights["dwell_minutes"]).sort_values("section")
    fig, ax = plt.subplots(figsize=(6.4, 3.2))
    x = range(len(dwell))
    ax.bar([i - 0.2 for i in x], dwell["median"], width=0.4, label="median", color="#2563eb")
    ax.bar([i + 0.2 for i in x], dwell["p90"], width=0.4, label="90th percentile", color="#94a3b8")
    ax.set_xticks(list(x))
    ax.set_xticklabels(dwell["section"])
    ax.set_ylabel("minutes parked")
    ax.set_title("How long cars stay, by section")
    ax.legend(fontsize=8)
    ax.grid(axis="y", alpha=0.3)
    return save(fig, "dwell_by_section.png")


def chart_heatmap(conn: sqlite3.Connection) -> Path:
    windows = pd.read_sql_query("SELECT * FROM windows_15m", conn, parse_dates=["window_start"])
    overall = (windows.groupby("window_start")["occupancy_rate"].mean().reset_index())
    overall["day"] = overall["window_start"].dt.strftime("%a %d")
    overall["hour"] = overall["window_start"].dt.hour
    pivot = overall.pivot_table(index="day", columns="hour", values="occupancy_rate", aggfunc="mean")
    # one row per day, in calendar order
    order = overall.groupby("day")["window_start"].min().sort_values().index.tolist()
    pivot = pivot.reindex(order)
    fig, ax = plt.subplots(figsize=(9, 3.2))
    im = ax.imshow(pivot.values * 100, aspect="auto", cmap="YlOrRd", vmin=0, vmax=100)
    ax.set_xticks(range(0, 24, 2))
    ax.set_xticklabels(range(0, 24, 2))
    ax.set_yticks(range(len(pivot.index)))
    ax.set_yticklabels(pivot.index, fontsize=9)
    ax.tick_params(axis="y", length=0)
    ax.set_xlabel("hour of day")
    ax.set_title("Occupancy heat map: day against hour (darker is fuller)")
    fig.colorbar(im, ax=ax, label="occupancy %")
    return save(fig, "occupancy_heatmap.png")


def embed(path: Path) -> str:
    data = base64.b64encode(path.read_bytes()).decode()
    return f"data:image/png;base64,{data}"


def main() -> dict:
    ensure_dirs()
    insights = json.loads((OUTPUT_DIR / "insights.json").read_text(encoding="utf-8"))
    anomalies = json.loads((OUTPUT_DIR / "anomalies.json").read_text(encoding="utf-8"))
    etl_stats = json.loads((Path(OUTPUT_DIR).parent / "data/processed/etl_stats.json").read_text(encoding="utf-8"))
    sim = json.loads((Path(OUTPUT_DIR).parent / "data/reference/sim_config.json").read_text(encoding="utf-8"))

    conn = sqlite3.connect(WAREHOUSE_DB)
    charts = {
        "occupancy_by_hour": chart_occupancy_by_hour(insights),
        "section_usage": chart_section_usage(insights),
        "busiest_day": chart_busiest_day(conn, insights),
        "dwell": chart_dwell(insights),
        "heatmap": chart_heatmap(conn),
    }
    anomaly_rows = pd.read_sql_query(
        "SELECT type, section, ref, detail FROM anomalies LIMIT 12", conn).to_dict("records")
    conn.close()

    occupancy = insights["occupancy"]
    summary = {
        "data_is_simulated": True,
        "trace_days": insights["trace_days"],
        "total_spaces": insights["total_spaces"],
        "spaces_by_section": insights["spaces_by_section"],
        "sessions": etl_stats["sessions"],
        "open_sessions": etl_stats["open_sessions"],
        "events_accepted": etl_stats["accepted"],
        "events_rejected": etl_stats["rejected"],
        "rejected_by_reason": etl_stats["rejected_by_reason"],
        "mean_occupancy_rate": occupancy["mean_rate"],
        "peak_occupancy_rate": occupancy["max_rate"],
        "typical_occupied_spaces": occupancy["typical_occupied_spaces"],
        "typical_free_spaces": occupancy["typical_free_spaces"],
        "peak_hours": insights["peak_hours"],
        "quiet_hours": insights["quiet_hours"],
        "least_used_section": insights["least_used_section"],
        "most_used_section": insights["most_used_section"],
        "sections": insights["sections"],
        "dwell_minutes": insights["dwell_minutes"],
        "traffic": insights["traffic"],
        "anomalies": {
            "stale_occupancy": anomalies["stale_occupancy"]["count"],
            "overstays": anomalies["overstays"]["count"],
            "capacity_breaches": anomalies["capacity_breaches"]["count"],
            "gate_mismatch_hours": anomalies["gate_mismatch"]["count"],
        },
        "charts": {k: rel(v) for k, v in charts.items()},
    }
    (OUTPUT_DIR / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")

    peak_txt = ", ".join(f"{h['hour']:02d}:00" for h in insights["peak_hours"])
    section_rows = "\n".join(
        f"<tr><td>{s['section']}</td><td>{s['spaces']}</td>"
        f"<td>{s['utilization'] * 100:.1f}%</td><td>{s['peak_occupancy'] * 100:.1f}%</td></tr>"
        for s in insights["sections"])
    dwell_rows = "\n".join(
        f"<tr><td>{d['section']}</td><td>{d['median']:.0f}</td><td>{d['mean']:.0f}</td>"
        f"<td>{d['p90']:.0f}</td></tr>"
        for d in insights["dwell_minutes"])
    anomaly_html = "\n".join(
        f"<tr><td>{r['type']}</td><td>{r['section']}</td><td>{r['ref']}</td><td>{r['detail']}</td></tr>"
        for r in anomaly_rows) or "<tr><td colspan=4>none</td></tr>"

    html = f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Smart Parking Analytics - 7 day trace</title>
<style>
  :root {{ --ink:#0f172a; --muted:#64748b; --line:#e2e8f0; --bg:#f8fafc; }}
  * {{ box-sizing: border-box; }}
  body {{ margin:0; font-family: ui-sans-serif, system-ui, -apple-system, Segoe UI, Roboto, sans-serif;
         color:var(--ink); background:var(--bg); }}
  header {{ padding:28px 32px 18px; background:#fff; border-bottom:1px solid var(--line); }}
  h1 {{ margin:0 0 6px; font-size:24px; letter-spacing:-0.02em; }}
  .sub {{ color:var(--muted); font-size:14px; }}
  .sim {{ margin-top:12px; display:inline-block; padding:6px 10px; border-radius:999px;
          background:#fff7ed; color:#9a3412; border:1px solid #fed7aa; font-size:12px; }}
  main {{ padding:24px 32px 48px; max-width:1080px; }}
  .kpis {{ display:grid; grid-template-columns:repeat(auto-fit, minmax(170px, 1fr)); gap:14px; margin-bottom:26px; }}
  .kpi {{ background:#fff; border:1px solid var(--line); border-radius:12px; padding:14px 16px; }}
  .kpi .v {{ font-size:22px; font-weight:650; letter-spacing:-0.01em; }}
  .kpi .l {{ color:var(--muted); font-size:12px; margin-top:2px; }}
  section {{ background:#fff; border:1px solid var(--line); border-radius:12px; padding:18px; margin-bottom:20px; }}
  h2 {{ font-size:15px; margin:0 0 12px; }}
  img {{ width:100%; height:auto; display:block; }}
  table {{ width:100%; border-collapse:collapse; font-size:13px; }}
  th, td {{ text-align:left; padding:7px 8px; border-bottom:1px solid var(--line); }}
  th {{ color:var(--muted); font-weight:600; }}
  footer {{ color:var(--muted); font-size:12px; padding:0 32px 32px; }}
</style>
</head>
<body>
<header>
  <h1>Smart parking analytics, 7 day trace</h1>
  <div class="sub">180 spaces in four sections, 15 minute windows, one week of events.</div>
  <div class="sim">Simulated data: this feed comes from the generator in 01_simulate_sensors, not from a real car park.</div>
</header>
<main>
  <div class="kpis">
    <div class="kpi"><div class="v">{occupancy['mean_rate'] * 100:.1f}%</div><div class="l">average occupancy</div></div>
    <div class="kpi"><div class="v">{occupancy['max_rate'] * 100:.1f}%</div><div class="l">peak occupancy</div></div>
    <div class="kpi"><div class="v">{occupancy['typical_occupied_spaces']:.0f} / {insights['total_spaces']}</div><div class="l">spaces occupied on average</div></div>
    <div class="kpi"><div class="v">{summary['sessions']:,}</div><div class="l">parking sessions</div></div>
    <div class="kpi"><div class="v">{peak_txt}</div><div class="l">busiest hours</div></div>
    <div class="kpi"><div class="v">Section {insights['least_used_section']}</div><div class="l">least used section</div></div>
  </div>

  <section><h2>Occupancy by hour of day</h2><img alt="occupancy by hour" src="{embed(charts['occupancy_by_hour'])}"></section>
  <section><h2>Occupancy through the busiest day</h2><img alt="busiest day" src="{embed(charts['busiest_day'])}"></section>
  <section><h2>Day against hour</h2><img alt="heatmap" src="{embed(charts['heatmap'])}"></section>
  <section><h2>Section usage</h2><img alt="section usage" src="{embed(charts['section_usage'])}"></section>
  <section><h2>How long cars stay</h2><img alt="dwell" src="{embed(charts['dwell'])}"></section>

  <section><h2>Sections</h2>
    <table><tr><th>section</th><th>spaces</th><th>utilisation over the week</th><th>peak occupancy</th></tr>
    {section_rows}</table></section>

  <section><h2>Typical stay by section</h2>
    <table><tr><th>section</th><th>median min</th><th>mean min</th><th>p90 min</th></tr>
    {dwell_rows}</table></section>

  <section><h2>Anomalies (first 12)</h2>
    <table><tr><th>type</th><th>section</th><th>where</th><th>detail</th></tr>{anomaly_html}</table></section>
</main>
<footer>
  Generated by 06_dashboard/dashboard.py from output/warehouse.db.
  Events: {summary['events_accepted']:,} accepted, {summary['events_rejected']} quarantined by the ETL stage.
</footer>
</body>
</html>
"""
    html_path = OUTPUT_DIR / "dashboard.html"
    html_path.write_text(html, encoding="utf-8")

    print(f"[06b] wrote {len(charts)} charts to {rel(CHARTS_DIR)}")
    print(f"[06b] wrote {rel(html_path)} and {rel(OUTPUT_DIR / 'summary.json')}")
    print(f"[06b] headline: mean occupancy {occupancy['mean_rate']:.1%}, peak {occupancy['max_rate']:.1%}, "
          f"busiest hours {peak_txt}, least used section {insights['least_used_section']}")
    return summary


if __name__ == "__main__":
    main()
