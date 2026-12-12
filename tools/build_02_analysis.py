"""Write notebooks/02_analysis.ipynb from the cells below. Every cell of the notebook is defined here.

Run from repo/ (the notebook's outputs come from the second command, which reads gold from the bucket):
    .venv/bin/python tools/build_02_analysis.py
    .venv/bin/jupyter nbconvert --to notebook --execute --inplace notebooks/02_analysis.ipynb   # about 1 minute
An optional argument names another repo folder to write into (used to test the builder).
"""
import sys
from pathlib import Path

import nbformat as nbf

REPO = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parent.parent
cells = []


def md(text):
    cells.append(nbf.v4.new_markdown_cell(text.strip()))


def code(text):
    cells.append(nbf.v4.new_code_cell(text.strip()))


md("""
# Step 9 analysis: did the toll move riders from Uber/Lyft to taxis?

**Question.** How much of the shift from Uber/Lyft to taxis in Manhattan's toll zone (tolled since January 5, 2025) did the toll itself cause?

**Inputs, all read from Cloud Storage** (D-040; nothing is copied to the laptop by hand):
- gold `zone_day` and `zone_month`, written by the Spark job on Dataproc from all 1,293,714,947 trips (`spark/build_tables.py`);
- the Spark job's checks (`checks/layers`, `checks/quality_profile`) and the reference files (`ref/`);
- step 10's Spark checks job (`spark/run_checks.py`): the distribution profile, histograms and missing values over all silver trips, the yellow payment-type tables read from the raw files, and the Spark SQL side of ask it twice (`checks/profile`, `histograms`, `missing`, `yellow_payment`, `yellow_twins`, `ask_it_twice`);
- the second source in bronze: the MTA's daily ridership and traffic (`raw/mta/`, fetched by `ingest/fetch_mta_ridership.sh`).

**How it runs.** DuckDB reads each input once (about 55 MB) with gcloud's short-lived login token, then every query runs in memory. Each query the README cites is its own file in `analysis/sql/`; this notebook fills in the placeholders, runs it, checks the result and writes a CSV (and a chart) to `outputs/`.

**Measures.** Every analysis uses valid trips (all five quality rules pass, D-027). The all-trips version is shown next to it where it matters. Taxi share = yellow taxi trips ÷ (yellow + Uber + Lyft) trips. A toll-zone trip starts or ends in one of the 38 inside zones, in every year (D-004, D-005).

**Run:** from `repo/`, with gcloud logged in and `GCS_BUCKET` set in `.env`:
`jupyter nbconvert --to notebook --execute --inplace notebooks/02_analysis.ipynb`
""")

code('''
import re
import subprocess
import time
from pathlib import Path
from string import Template

import duckdb
import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

pd.set_option("display.max_rows", 80)
pd.set_option("display.width", 160)

REPO = Path.cwd().parent if Path.cwd().name == "notebooks" else Path.cwd()
SQL, OUT, REF = REPO / "analysis" / "sql", REPO / "outputs", REPO / "ref"
OUT.mkdir(exist_ok=True)
TOLL_DAY = pd.Timestamp("2025-01-05")


def env_get(key):
    """One value from .env (never printed)."""
    for line in (REPO / ".env").read_text().splitlines():
        m = re.fullmatch(rf'{key}="?([^"]*)"?\\s*', line.strip())
        if m:
            return m.group(1)
    raise KeyError(f"{key} is not set in .env")


BUCKET = f"gs://{env_get('GCS_BUCKET')}"
con = duckdb.connect()
con.execute("LOAD httpfs")
# Cloud Storage access: gcloud's own login token (valid 1 hour), held only inside this DuckDB session.
_token = subprocess.run(["gcloud", "auth", "print-access-token"],
                        capture_output=True, text=True, check=True).stdout.strip()
try:
    con.execute(f"CREATE OR REPLACE SECRET gcs_token (TYPE gcs, BEARER_TOKEN '{_token}')")
except duckdb.Error:
    raise RuntimeError("could not create the Cloud Storage secret in DuckDB") from None
finally:
    del _token


def sql_text(name, **params):
    """The SQL file analysis/sql/<name> with its ${placeholders} filled in."""
    return Template((SQL / name).read_text()).substitute(bucket=BUCKET, **params)


def q(name, **params):
    """Run one SQL file; its last statement's result as a DataFrame."""
    return con.execute(sql_text(name, **params)).df()


CHECKS = []


def check(name, ok, detail=""):
    """Record a test; stop the notebook on a failure."""
    CHECKS.append((name, bool(ok), detail))
    print(f"{'PASS' if ok else 'FAIL'}  {name}" + (f"  [{detail}]" if detail else ""))
    if not ok:
        raise AssertionError(f"check failed: {name} {detail}")


print("DuckDB", duckdb.__version__, "| reading from", BUCKET)
''')

code('''
# Chart style. Colors: the dataviz reference palette, checked with its validator (light mode, all checks
# pass; orange and aqua are under 3:1 contrast on white, so every chart has direct labels and its CSV).
# A color always means the same thing: Uber blue, yellow taxi orange, Lyft aqua; toll-zone trips blue,
# other trips gray.
SERVICE = {"uber": ("Uber", "#257de0"), "lyft": ("Lyft", "#00b894"), "yellow": ("Yellow taxi", "#f47230")}
GROUP = {"toll-zone trips": ("Toll-zone trips", "#257de0"), "other trips": ("Other trips", "#8c8c8c")}
INK, INK2, GRID = "#191919", "#666666", "#e6e6e6"
plt.rcParams.update({
    "figure.dpi": 110, "savefig.dpi": 200, "font.size": 10, "text.color": INK,
    "axes.titlesize": 12, "axes.titleweight": "bold", "axes.titlelocation": "left",
    "axes.edgecolor": "#bdbdbd", "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2,
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.8, "axes.axisbelow": True,
    "axes.spines.top": False, "axes.spines.right": False, "lines.linewidth": 2, "legend.frameon": False,
})


def mark_toll(ax, label=True):
    """Dashed line on Jan 5, 2025, labeled near the bottom of the plot (where the lines are not)."""
    ax.axvline(TOLL_DAY, color=INK2, ls="--", lw=1)
    if label:
        ax.annotate("Toll starts Jan 5, 2025", xy=(TOLL_DAY, 0.03), xycoords=("data", "axes fraction"),
                    xytext=(4, 0), textcoords="offset points", va="bottom", fontsize=8.5, color=INK2)


def end_labels(ax, items, min_gap=0.05):
    """Direct labels at the ends of lines, in the text color, pushed apart so they never overlap.
    items: (x, y, text); min_gap: smallest distance between labels, as a share of the y range."""
    lo, hi = ax.get_ylim()
    gap = min_gap * (hi - lo)
    items = sorted(items, key=lambda it: it[1])
    ys = [it[1] for it in items]
    for i in range(1, len(ys)):
        ys[i] = max(ys[i], ys[i - 1] + gap)
    for (x, _, text), y_label in zip(items, ys):
        ax.annotate(text, xy=(x, y_label), xytext=(6, 0), textcoords="offset points", va="center",
                    fontsize=9, color=INK)


def end_label(ax, x, y, text, dy=0):
    """Direct label at the end of a single line, in the text color."""
    ax.annotate(text, xy=(x, y), xytext=(6, dy), textcoords="offset points", va="center", fontsize=9, color=INK)


def month_axis(ax):
    ax.xaxis.set_major_locator(mdates.YearLocator())
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%Y"))


def save(fig, name):
    fig.savefig(OUT / name, bbox_inches="tight", facecolor="white")
    print("saved", f"outputs/{name}")
''')

md("""
## 1. Load the inputs from Cloud Storage

`analysis/sql/00_load.sql` reads gold, the Spark job's checks, the reference files and the MTA file from the bucket into DuckDB tables. The checks below compare them with what the Spark job reported (`logs/spark/2026-12-11_rebuild_full.log`: the rebuild of Dec 11 with the corrected fare rule, D-045). Trips are fixed by the TLC's footer counts; valid trips come from the job's own layer check.
""")

code('''
t0 = time.time()
con.execute(sql_text("00_load.sql"))
print(f"loaded from Cloud Storage in {time.time() - t0:.1f} s")

zd = con.execute("SELECT count(*), sum(trips), sum(valid_trips), sum(valid_flex_trips) FROM zone_day").fetchone()
check("zone_day = the full Spark run: 4,330,206 rows, 1,293,714,947 trips (the footer counts)",
      zd[:2] == (4330206, 1293714947), f"{zd[0]:,} rows, {zd[1]:,} trips")
lay = con.execute("SELECT count(*), count_if(ok), sum(silver_trips), sum(silver_valid), sum(silver_flex) FROM layers").fetchone()
check("Spark layer check: 168 service-months agree across the layers (trips, valid trips, Flex Fare trips)",
      lay[:3] == (168, 168, 1293714947), f"{lay[1]} of {lay[0]} ok")
check("zone_day valid trips and valid Flex Fare trips = the Spark layer check's totals", zd[2:] == lay[3:])
VALID_TOTAL = int(zd[2])
print(f"valid trips {VALID_TOTAL:,} ({VALID_TOTAL / zd[1]:.2%}); first fare rule: 1,234,700,418 (+{VALID_TOTAL - 1234700418:,}); "
      f"valid Flex Fare trips {int(zd[3]):,}")
zm = con.execute("SELECT count(*), count(DISTINCT zone_id), count(DISTINCT month) FROM zone_month").fetchone()
check("zone_month: 14,616 documents = 261 zones x 56 months", zm == (14616, 261, 56))
zg = dict(con.execute("SELECT toll_group, count(*) FROM zones GROUP BY 1").fetchall())
check("zones: 38 inside, 6 border, 219 outside, 2 unknown", zg == {"inside": 38, "border": 6, "outside": 219, "unknown": 2})
mta_rows = con.execute("SELECT count(*), count(DISTINCT (date, mode)) FROM mta").fetchone()
check("MTA file in bronze: one row per day and mode", mta_rows[0] == mta_rows[1], f"{mta_rows[0]:,} rows")
''')

md("""
## 2. Reproduce the Phase 1 result

Phase 1's numbers came from a 6-month sample on the laptop (`notebooks/01_eda.ipynb`). Rebuilt here from the full run's `zone_day` with Phase 1's definitions (`01_phase1_reproduced.sql`: all trips, both zones known, Jan 5 – Mar 31 of 2024 vs. 2025), they must match Phase 1's `ref/did_2x2.csv` and `ref/trip_changes.csv` exactly.
""")

code('''
ci = q("01_phase1_reproduced.sql")
ci["change"] = ci["after_2025"] / ci["before_2024"] - 1
ci.to_csv(OUT / "phase1_reproduced.csv", index=False)

p1 = pd.read_csv(REF / "trip_changes.csv")
m = ci.merge(p1, on=["grp", "service"], suffixes=("", "_p1"))
check("trip counts = Phase 1's trip_changes.csv, all 6 rows",
      len(m) == 6 and (m.before_2024 == m.before_2024_p1).all() and (m.after_2025 == m.after_2025_p1).all())

totals = ci.groupby("grp")[["before_2024", "after_2025"]].sum()
yellow = ci[ci.service == "yellow"].set_index("grp")[["before_2024", "after_2025"]]
shares = (yellow / totals).set_axis(["taxi_share_2024", "taxi_share_2025"], axis=1)
p1_did = pd.read_csv(REF / "did_2x2.csv").set_index("grp")
check("taxi shares = Phase 1's did_2x2.csv",
      np.allclose(shares.loc[p1_did.index].values, p1_did[["taxi_share_2024", "taxi_share_2025"]].values, rtol=0, atol=1e-12))
shares["change_pts"] = (shares.taxi_share_2025 - shares.taxi_share_2024) * 100
PHASE1_DID = shares.loc["toll-zone trips", "change_pts"] - shares.loc["other trips", "change_pts"]
print(f"Phase 1 DiD: {shares.loc['toll-zone trips', 'change_pts']:+.2f} - ({shares.loc['other trips', 'change_pts']:+.2f})"
      f" = {PHASE1_DID:+.2f} percentage points")
shares.style.format("{:.4f}")
''')

md("""
## 3. The `days` dimension, with the second source joined on date

`02_days.sql` builds one row per day of the window: calendar, weekday, before/after the toll, and the MTA's daily figures for that day (one column per mode). With `zones`, it is the second dimension of the star schema; the MTA join (section 8) reads it.
""")

code('''
days = q("02_days.sql")
check("days: 1,704 dates, one row each, 2022-01-01 .. 2026-08-31",
      len(days) == 1704 and days.date.is_unique
      and str(days.date.min())[:10] == "2022-01-01" and str(days.date.max())[:10] == "2026-08-31")
check("days: 1,100 before the toll, 604 from Jan 5, 2025", days.period.value_counts().to_dict() == {"before": 1100, "after": 604})
RIDER_COLS = ["subway_riders", "bus_riders", "lirr_riders", "metro_north_riders", "sir_riders",
              "access_a_ride_trips", "bridge_tunnel_vehicles"]
check("MTA: every day of the window has every ridership mode", days[RIDER_COLS].notna().all().all())
check("MTA: toll-zone vehicle entries on exactly the 604 days from Jan 5, 2025",
      (days.crz_vehicle_entries.notna() == (days.period == "after")).all())
days.groupby("period", sort=False)[RIDER_COLS + ["crz_vehicle_entries"]].mean().round(0)
''')

md("""
## 4. EDA over the full window

### 4a. Shape: trips per month by service
`03_monthly_trips.sql` counts trips per TLC file and service. All trips per file must equal the file's footer count (the TLC's own number, read for all 112 files in the Phase 1 notebook).
""")

code('''
mt = q("03_monthly_trips.sql")
mt.to_csv(OUT / "monthly_trips_full.csv", index=False)
by_file = (mt.assign(source=np.where(mt.service == "yellow", "yellow", "uber_lyft_all_hv"))
             .groupby(["file_month", "source"]).trips.sum().unstack())
footer = con.execute("SELECT * FROM footer_counts").df().set_index("month")
check("trips per TLC file = footer counts, all 112 files",
      by_file.shape == (56, 2)
      and (by_file.loc[footer.index, ["uber_lyft_all_hv", "yellow"]].values == footer[["uber_lyft_all_hv", "yellow"]].values).all())

fig, ax = plt.subplots(figsize=(10, 4.2))
ends = []
for s, (label, color) in SERVICE.items():
    d = mt[mt.service == s]
    x, y = pd.to_datetime(d.file_month), d.valid_trips / 1e6
    ax.plot(x, y, color=color, label=label)
    ends.append((x.iloc[-1], y.iloc[-1], label))
mark_toll(ax)
month_axis(ax)
ax.set_ylim(0, None)
end_labels(ax, ends)
ax.set_ylabel("Valid trips per month (millions)")
ax.set_title("Valid trips per month by service, Jan 2022 – Aug 2026")
ax.legend(loc="upper left", ncol=3)
save(fig, "monthly_trips_full.png")
plt.show()
yearly = mt.assign(year=mt.file_month.str[:4]).pivot_table(index="year", columns="service", values="valid_trips", aggfunc="sum")
yearly.style.format("{:,.0f}")
''')

md("""
### 4b. Missing values and outliers: the five quality rules over all 1.29B trips
The Spark job counted, per service and month, the trips failing each rule (`checks/quality_profile`). `04_quality_by_year.sql` sums them by year. The question for the design: does the share of invalid trips jump at the toll? If it did for one group of trips only, the difference-in-differences would be biased.
""")

code('''
qp = con.execute("""SELECT service, file_month, trips, valid_trips, invalid_trips, invalid_share,
                           fail_zone, fail_date, fail_miles, fail_minutes, fail_fare
                    FROM quality_profile ORDER BY file_month, service""").df()
qp.to_csv(OUT / "quality_monthly.csv", index=False)
qy = q("04_quality_by_year.sql")
qy.to_csv(OUT / "quality_by_year.csv", index=False)

ba = con.execute("""
    SELECT service,
           round(100 * sum(invalid_trips) FILTER (WHERE file_month <  '2025-01') / sum(trips) FILTER (WHERE file_month <  '2025-01'), 2) AS before_2025,
           round(100 * sum(invalid_trips) FILTER (WHERE file_month >= '2025-01') / sum(trips) FILTER (WHERE file_month >= '2025-01'), 2) AS from_2025
    FROM quality_profile GROUP BY service ORDER BY service""").df().set_index("service")
check("Uber and Lyft invalid shares unchanged by the Flex Fare fix (session 3: lyft 4.17 / 4.40, uber 4.20 / 4.60)",
      {s: ba.loc[s].to_dict() for s in ["lyft", "uber"]}
      == {"lyft": {"before_2025": 4.17, "from_2025": 4.40}, "uber": {"before_2025": 4.20, "from_2025": 4.60}}, ba.to_dict("index"))
check("yellow: fewer invalid trips from 2025 than under the first fare rule (8.32%)", ba.loc["yellow", "from_2025"] < 8.32,
      f"before 2025 {ba.loc['yellow', 'before_2025']}%, from 2025 {ba.loc['yellow', 'from_2025']}%")

fig, ax = plt.subplots(figsize=(10, 4.2))
ends = []
for s, (label, color) in SERVICE.items():
    d = qp[qp.service == s]
    x, y = pd.to_datetime(d.file_month), d.invalid_share * 100
    ax.plot(x, y, color=color, label=label)
    ends.append((x.iloc[-1], y.iloc[-1], label))
mark_toll(ax)
month_axis(ax)
ax.set_ylim(0, None)
end_labels(ax, ends)
ax.set_ylabel("Trips failing a quality rule (%)")
ax.set_title("Share of invalid trips per month by service (all 1.29B trips)")
ax.legend(loc="upper left", ncol=3)
save(fig, "quality_monthly.png")
plt.show()
qy.style.format({c: "{:.2%}" for c in qy.columns if c.startswith(("fail", "invalid"))} | {"trips": "{:,.0f}"})
''')

md("""
### 4c. Distributions over all 1.29B trips (Spark: `checks/profile`, `checks/histograms`, `checks/missing`)
The Spark checks job (`spark/run_checks.py`, step 10) profiled miles, minutes and fare over every trip in silver, valid or not: missing values, percentiles, extremes, and the values the quality rules catch (`spark/sql/09_profile.sql`, `10_histograms.sql`, `11_missing.sql`). Percentiles are approximate (rank error about 1/10,000 of the rows). The silver layer is 24 GB of Parquet; the profile runs on the cluster, and only these small tables come to DuckDB.
""")

code('''
prof = con.execute("SELECT * FROM profile ORDER BY service, year, measure").df()
prof.to_csv(OUT / "profile_full.csv", index=False)
check("profile covers every trip, for each measure (= the footer counts)",
      all(prof[prof.measure == m].trips.sum() == 1293714947 for m in ["miles", "minutes", "fare"]))
hist = con.execute("SELECT * FROM histograms").df()
hist.to_csv(OUT / "histograms_full.csv", index=False)
hsum = hist.groupby(["service", "year", "measure"]).trips.sum()
psum = prof.set_index(["service", "year", "measure"]).trips
check("histogram bins add up to each profile cell's trips", len(hsum) == len(psum) and (hsum.reindex(psum.index) == psum).all())
miss = con.execute("SELECT * FROM missing ORDER BY service, year").df()
miss.to_csv(OUT / "missing_full.csv", index=False)
check("missing-values table covers every trip", miss.trips.sum() == 1293714947)

LIMITS = {"miles": (30, "Miles (0.5-mile bins)"), "minutes": (90, "Minutes (1-minute bins)"), "fare": (120, "Fare in dollars (2-dollar bins)")}
fig, axes = plt.subplots(1, 3, figsize=(13, 3.8))
for ax, (m, (cap, xlabel)) in zip(axes, LIMITS.items()):
    for s, (label, color) in SERVICE.items():
        h = hist[(hist.service == s) & (hist.year == 2025) & (hist.measure == m)]
        tot = h.trips.sum()
        h = h[(h.bin >= 0) & (h.bin < cap)].sort_values("bin")
        ax.plot(h.bin, h.trips / tot * 100, color=color, label=label, lw=1.6)
    ax.set_xlabel(xlabel)
    ax.set_xlim(0, cap)
    ax.set_ylim(0, None)
axes[0].set_ylabel("Share of the service's 2025 trips (%)")
axes[0].legend(loc="upper right")
fig.suptitle("How long, how far, how much: every 2025 trip (valid or not), per service", x=0.01, ha="left", fontweight="bold")
fig.tight_layout()
save(fig, "distributions_2025.png")
plt.show()
cols = ["service", "year", "measure", "trips", "missing", "min_value", "p01", "p50", "p99", "max_value", "below_rule", "above_rule"]
prof[prof.service.isin(list(SERVICE)) & prof.year.isin([2024, 2025])][cols].style.format(
    {c: "{:,.0f}" for c in ["trips", "missing", "below_rule", "above_rule"]} | {c: "{:,.2f}" for c in ["min_value", "p01", "p50", "p99", "max_value"]})
''')

code('''
# Missing values per column (share of trips). cbd_fee is missing by design before 2025 (no such column);
# payment_type is NULL by design for Uber/Lyft.
mshare = miss.set_index(["service", "year"])
mshare = mshare[[c for c in mshare.columns if c.endswith("_missing")]].div(mshare.trips, axis=0)
mshare.style.format("{:.4%}")
''')

md("""
### 4d. Yellow's negative fares: refunds vs. Flex Fare trips (Spark: `checks/yellow_payment`, `checks/yellow_twins`)
Section 4b showed yellow's invalid share jumping in January 2025, mostly negative fares. Silver did not keep the payment type at first, so the checks job read every raw yellow record (bronze) and split them by payment type (`spark/sql/12–14`). The TLC's yellow data dictionary (Nov 5, 2026) defines **payment_type 0 as a "Flex Fare trip"**: an app-booked, upfront-priced trip, a real trip whose fare field can be negative. Negative fares paid by cash, no charge, dispute or void (types 2, 3, 4, 6) are refunds and corrections, and most have a positive "twin" (the trip they reverse).

**What this finding changed in the design (D-045):** the fare rule now keeps Flex Fare trips, silver keeps the payment type, all 112 files were rebuilt, and gold carries `valid_flex_trips`, so the DiD can also be run without them (section 6).
""")

code('''
ff = q("11_flex_fare.sql")
ff.to_csv(OUT / "flex_fare_monthly.csv", index=False)
yl = con.execute("SELECT file_month, silver_valid, silver_flex FROM layers WHERE service = 'yellow'").df().set_index("file_month")
by_m = ff.groupby("file_month")[["records", "valid_trips", "flex_trips"]].sum()
check("raw yellow records per file = the footer counts (all 56 files)",
      len(by_m) == 56 and (by_m.records == footer.loc[by_m.index, "yellow"]).all())
check("valid yellow trips counted from the raw files = silver's, every month (independent check of the new rule)",
      (by_m.valid_trips == yl.loc[by_m.index, "silver_valid"]).all())
check("valid Flex Fare trips counted from the raw files = silver's, every month",
      (by_m.flex_trips == yl.loc[by_m.index, "silver_flex"]).all())

ffw = ff.assign(share=ff.flex_trips / ff.valid_trips * 100).pivot(index="file_month", columns="grp", values="share")
ffw.index = pd.to_datetime(ffw.index)
fig, ax = plt.subplots(figsize=(10, 4))
for g, (label, color) in GROUP.items():
    ax.plot(ffw.index, ffw[g], color=color, label=label)
mark_toll(ax)
month_axis(ax)
ax.set_ylim(0, None)
end_labels(ax, [(ffw.index[-1], ffw[g].iloc[-1], GROUP[g][0]) for g in GROUP])
ax.set_ylabel("Flex Fare trips (% of valid yellow trips)")
ax.set_title("App-booked Flex Fare trips as a share of yellow taxi trips")
ax.legend(loc="upper left", ncol=2)
save(fig, "flex_fare_share.png")
plt.show()

added = ff.assign(year=ff.file_month.str[:4]).groupby(["year", "grp"])[["valid_old_rule", "valid_trips", "flex_trips"]].sum()
added["added_by_fix"] = added.valid_trips - added.valid_old_rule
added["flex_share"] = added.flex_trips / added.valid_trips
added.to_csv(OUT / "flex_fare_by_year.csv")
added.style.format({"flex_share": "{:.2%}"} | {c: "{:,.0f}" for c in ["valid_old_rule", "valid_trips", "flex_trips", "added_by_fix"]})
''')

code('''
nf = q("14_negative_fares.sql")
nf.to_csv(OUT / "negative_fares_by_type.csv", index=False)
rs = q("12_request_source.sql")
rs.to_csv(OUT / "request_source_2026.csv", index=False)
check("request sources: shares add up to 100% in each group", np.allclose(rs.groupby("grp").share_of_group.sum(), 1))
display(nf.style.format({"negative_records": "{:,.0f}", "with_positive_twin": "{:,.0f}", "share_with_twin": "{:.1%}"}))
rs.style.format({"trips": "{:,.0f}", "share_of_group": "{:.2%}"})
''')

md("""
## 5. Parallel trends

`05_monthly_share.sql` computes the taxi share of valid trips per month for toll-zone trips and for other trips; `06_pretrend.sql` fits a straight line to the gap between them over the 36 months before the toll. A difference-in-differences assumes that without the toll the gap would have stayed on its path, so before the toll the gap should be roughly flat.
""")

code('''
ms = q("05_monthly_share.sql")
ms.to_csv(OUT / "monthly_share.csv", index=False)
pt = q("06_pretrend.sql")
pt.to_csv(OUT / "pretrend.csv", index=False)
check("pre-toll trend fitted on 36 months", int(pt.months[0]) == 36)

wide = ms.pivot(index="month", columns="grp", values="taxi_share")
wide.index = pd.to_datetime(wide.index)
gap = (wide["toll-zone trips"] - wide["other trips"]) * 100
t = (wide.index.year - 2022) * 12 + wide.index.month - 1
trend = pt.intercept_pts[0] + pt.slope_pts_per_year[0] / 12 * t

fig, (a1, a2) = plt.subplots(2, 1, figsize=(10, 7), sharex=True, gridspec_kw={"height_ratios": [3, 2]})
for g, (label, color) in GROUP.items():
    a1.plot(wide.index, wide[g] * 100, color=color, label=label)
mark_toll(a1)
a1.set_ylim(0, None)
end_labels(a1, [(wide.index[-1], wide[g].iloc[-1] * 100, GROUP[g][0]) for g in GROUP])
a1.set_ylabel("Taxi share of valid trips (%)")
a1.set_title("Taxi share per month: toll-zone trips vs. other trips")
a1.legend(loc="upper left", ncol=2)

pre = wide.index < "2025-01-01"
a2.plot(wide.index, gap, color=INK, lw=2, label="Gap (toll-zone minus other)")
a2.plot(wide.index[pre], trend[pre], color=GROUP["toll-zone trips"][1], lw=1.5, ls="-", label="Pre-toll trend")
a2.plot(wide.index[~pre], trend[~pre], color=GROUP["toll-zone trips"][1], lw=1.5, ls=":", label="Pre-toll trend, extended")
mark_toll(a2, label=False)
month_axis(a2)
a2.set_ylabel("Gap (percentage points)")
a2.set_title(f"The gap between the groups (pre-toll slope {pt.slope_pts_per_year[0]:+.2f} points per year)")
a2.legend(loc="upper left", ncol=3)
fig.tight_layout()
save(fig, "parallel_trends.png")
plt.show()
pt.round(4)
''')

md("""
## 6. The difference-in-differences, and how sensitive it is

`07_did.sql` builds the 2×2 table (toll-zone vs. other trips × before vs. after) for one definition; the DiD is the change in taxi share in the toll zone minus the change for other trips. The **main** definition uses valid trips over the full window: 2022-01-01 to 2025-01-04 vs. 2025-01-05 to 2026-08-31 (D-011). The sensitivity table (D-042, D-045) repeats it with all trips, without the border zones, without yellow's app-booked Flex Fare trips (section 4d; some may be Uber/Lyft requests passed to taxis), on the same dates a year apart (2024 vs. 2025), and as a **placebo** with a pretend toll on January 5, 2024 (2023 vs. 2024), which should show about zero. Phase 1's number (section 2) is the first row, for reference.
""")

code('''
FULL = dict(b_start="2022-01-01", b_end="2025-01-04", a_start="2025-01-05", a_end="2026-08-31")
DEFINITIONS = [
    ("Main: valid trips, full window", dict(measure="valid_trips", extra="TRUE", **FULL)),
    ("All trips (Phase 1's measure), full window",
     dict(measure="trips", extra="pu_group <> 'unknown' AND do_group <> 'unknown'", **FULL)),
    ("Border zones left out, full window",
     dict(measure="valid_trips", extra="pu_group <> 'border' AND do_group <> 'border'", **FULL)),
    ("Flex Fare (app-booked) taxi trips left out, full window",
     dict(measure="(valid_trips - valid_flex_trips)", extra="TRUE", **FULL)),
    ("Same dates a year apart: Jan 5 – Dec 31, 2024 vs. 2025",
     dict(measure="valid_trips", extra="TRUE", b_start="2024-01-05", b_end="2024-12-31", a_start="2025-01-05", a_end="2025-12-31")),
    ("Placebo: pretend toll on Jan 5, 2024 (2023 vs. 2024)",
     dict(measure="valid_trips", extra="TRUE", b_start="2023-01-05", b_end="2023-12-31", a_start="2024-01-05", a_end="2024-12-31")),
    ("Same dates a year apart, Flex Fare trips left out",
     dict(measure="(valid_trips - valid_flex_trips)", extra="TRUE", b_start="2024-01-05", b_end="2024-12-31", a_start="2025-01-05", a_end="2025-12-31")),
    ("Placebo, Flex Fare trips left out",
     dict(measure="(valid_trips - valid_flex_trips)", extra="TRUE", b_start="2023-01-05", b_end="2023-12-31", a_start="2024-01-05", a_end="2024-12-31")),
]
tables, rows = {}, [dict(definition="Phase 1 sample: all trips, Jan 5 – Mar 31, 2024 vs. 2025",
                         toll_before=shares.loc["toll-zone trips", "taxi_share_2024"], toll_after=shares.loc["toll-zone trips", "taxi_share_2025"],
                         other_before=shares.loc["other trips", "taxi_share_2024"], other_after=shares.loc["other trips", "taxi_share_2025"])]
for name, params in DEFINITIONS:
    t2 = q("07_did.sql", **params)
    tables[name] = t2
    s = t2.set_index(["grp", "period"]).taxi_share
    rows.append(dict(definition=name, toll_before=s["toll-zone trips", "before"], toll_after=s["toll-zone trips", "after"],
                     other_before=s["other trips", "before"], other_after=s["other trips", "after"]))
sens = pd.DataFrame(rows)
sens["toll_change_pts"] = (sens.toll_after - sens.toll_before) * 100
sens["other_change_pts"] = (sens.other_after - sens.other_before) * 100
sens["did_pts"] = sens.toll_change_pts - sens.other_change_pts
sens.to_csv(OUT / "did_sensitivity.csv", index=False)

main = tables[DEFINITIONS[0][0]]
main.to_csv(OUT / "did_full.csv", index=False)
check("main 2x2: the four cells hold every valid trip", int(main.total.sum()) == VALID_TOTAL, f"{int(main.total.sum()):,}")
check("main 2x2: yellow + Uber + Lyft = total in every cell", (main.yellow + main.uber + main.lyft == main.total).all())
check("main 2x2: 1,100 days before and 604 after, in both groups",
      main.set_index(["grp", "period"]).days.to_dict() == {("toll-zone trips", "before"): 1100, ("toll-zone trips", "after"): 604,
                                                          ("other trips", "before"): 1100, ("other trips", "after"): 604})
check("Phase 1 row = section 2", abs(sens.did_pts[0] - PHASE1_DID) < 1e-12)
MAIN_DID = sens.did_pts[1]
print(f"main DiD: {sens.toll_change_pts[1]:+.2f} - ({sens.other_change_pts[1]:+.2f}) = {MAIN_DID:+.2f} percentage points")
sens.style.format({c: "{:.2%}" for c in ["toll_before", "toll_after", "other_before", "other_after"]}
                  | {c: "{:+.2f}" for c in ["toll_change_pts", "other_change_pts", "did_pts"]})
''')

code('''
fig, ax = plt.subplots(figsize=(9, 3.8))
ys = np.arange(len(sens))[::-1]
ax.axvline(0, color=INK2, lw=1)
ax.hlines(ys, 0, sens.did_pts, color=GROUP["toll-zone trips"][1], lw=2)
ax.plot(sens.did_pts, ys, "o", color=GROUP["toll-zone trips"][1], ms=8, mec="white", mew=2)
for y, v in zip(ys, sens.did_pts):
    ax.annotate(f"{v:+.2f}", xy=(v, y), xytext=(8 if v >= 0 else -8, 0), textcoords="offset points",
                ha="left" if v >= 0 else "right", va="center", fontsize=9, color=INK)
ax.set_yticks(ys, sens.definition)
ax.grid(axis="y", visible=False)
lo, hi = min(0, sens.did_pts.min()), max(0, sens.did_pts.max())
ax.set_xlim(lo - 0.25 * (hi - lo) - 0.3, hi + 0.25 * (hi - lo) + 0.3)
ax.set_xlabel("Difference-in-differences in taxi share (percentage points)")
ax.set_title(f"The toll-zone effect under {len(sens)} definitions")
save(fig, "did_sensitivity.png")
plt.show()
''')

code('''
# The gap between the groups, averaged by calendar year (from section 5's monthly series).
gap_year = gap.groupby(gap.index.year).agg(["mean", "count"]).rename(columns={"mean": "mean_gap_pts", "count": "months"})
gap_year.index.name = "year"
gap_year.to_csv(OUT / "gap_by_year.csv")
gap_year.round(2)
''')

code('''
# Reading the results (facts only), printed from the table above so the text always matches the numbers.
r = sens.set_index("definition")
def did(name): return r.loc[name, "did_pts"]
main_row = r.loc["Main: valid trips, full window"]
print(f"Main: toll-zone taxi share {main_row.toll_before:.2%} -> {main_row.toll_after:.2%} ({main_row.toll_change_pts:+.2f} points); "
      f"other trips {main_row.other_before:.2%} -> {main_row.other_after:.2%} ({main_row.other_change_pts:+.2f}); DiD {main_row.did_pts:+.2f} points "
      f"(under the first fare rule, before the Flex Fare fix: +2.74).")
for name in r.index:
    print(f"  {did(name):+.2f}  {name}")
print(f"Placebo minus zero: the gap was already widening in 2024 (yearly gap: "
      + ", ".join(f"{y} {v:.2f}" for y, v in gap_year.mean_gap_pts.items()) + ").")
print(f"Pre-toll trend of the monthly gap: {pt.slope_pts_per_year[0]:+.2f} points per year, R2 {pt.r2[0]:.2f}.")
''')

md("""
### Per-service changes
From the main 2×2 table: average valid trips per day before and after the toll, per group and service. The periods differ in length (1,100 vs. 604 days), so the comparison is per day; it includes seasonality and the market's own trend, which the DiD nets out.
""")

code('''
long = main.melt(id_vars=["grp", "period", "days"], value_vars=["uber", "lyft", "yellow"], var_name="service", value_name="trips")
uberlyft = main.assign(service="uber + lyft", trips=main.uber + main.lyft)[["grp", "period", "days", "service", "trips"]]
long = pd.concat([long, uberlyft])
long["per_day"] = long.trips / long.days
sc = long.pivot_table(index=["grp", "service"], columns="period", values=["trips", "per_day"])
sc.columns = [f"{a}_{b}" for a, b in sc.columns]
sc = sc.reset_index()
sc["change"] = sc.per_day_after / sc.per_day_before - 1
sc.to_csv(OUT / "service_changes.csv", index=False)
cells = main.set_index(["grp", "period"])
check("per-service trips add up to the 2x2 cells",
      all(sc[(sc.grp == g) & sc.service.isin(["uber", "lyft", "yellow"])][f"trips_{p}"].sum() == cells.loc[(g, p), "total"]
          for g in GROUP for p in ["before", "after"]))

fig, ax = plt.subplots(figsize=(9, 3.8))
order = ["uber", "lyft", "yellow"]
groups = list(GROUP)
h = 0.26
for i, s in enumerate(order):
    label, color = SERVICE[s]
    vals = [sc[(sc.grp == g) & (sc.service == s)].change.iloc[0] * 100 for g in groups]
    ys = np.arange(len(groups))[::-1] + (1 - i) * (h + 0.02)
    ax.barh(ys, vals, height=h, color=color, label=label)
    for y, v in zip(ys, vals):
        ax.annotate(f"{v:+.1f}%", xy=(v, y), xytext=(5 if v >= 0 else -5, 0), textcoords="offset points",
                    ha="left" if v >= 0 else "right", va="center", fontsize=9, color=INK)
ax.axvline(0, color=INK2, lw=1)
ax.set_yticks(np.arange(len(groups))[::-1], [GROUP[g][0] for g in groups])
ax.grid(axis="y", visible=False)
ax.set_xlabel("Change in average valid trips per day, after vs. before the toll (%)")
ax.set_title("Trips per day by service: Jan 5, 2025 – Aug 2026 vs. 2022 – Jan 4, 2025")
ax.legend(loc="upper right", ncol=3)
lo, hi = ax.get_xlim()
ax.set_xlim(lo - 4, hi + 4)
save(fig, "service_changes.png")
plt.show()
sc.style.format({"change": "{:+.1%}"} | {c: "{:,.0f}" for c in sc.columns if c.startswith(("trips", "per_day"))})
''')

md("""
## 7. Which neighborhoods' trips into the zone changed most (the second question, part 1)
`08_neighborhoods.sql`: valid trips that **end in the toll zone**, by where they start (the zone itself, the rest of Manhattan, or another borough) and by pickup zone, Jan 5 – Dec 31, 2025 vs. the same dates of 2024, per day. Two readings: did riders **switch** (the taxi share moved), and was service **lost or gained** (all three services together)? The zone ranking (a window function) covers zones with at least 10,000 trips into the zone on the 2024 dates.
""")

code('''
nb = q("08_neighborhoods.sql")
nb.to_csv(OUT / "neighborhoods.csv", index=False)
zl, ar, al = nb[nb.level == "zone"], nb[nb.level == "area"].set_index("area"), nb[nb.level == "all"]
COLS = ["uber_lyft_2024", "uber_lyft_2025", "yellow_2024", "yellow_2025"]
check("pickup areas add up to their zones, and to all trips into the zone",
      (zl.groupby("area")[COLS].sum().sort_index() == ar[COLS].sort_index()).all().all()
      and (ar[COLS].sum().values == al[COLS].values[0]).all())
into = dict(con.execute("""SELECT year(pickup_date), sum(valid_trips) FROM zone_day
    WHERE do_group = 'inside' AND service IN ('uber', 'lyft', 'yellow')
      AND (pickup_date BETWEEN DATE '2024-01-05' AND DATE '2024-12-31' OR pickup_date BETWEEN DATE '2025-01-05' AND DATE '2025-12-31')
    GROUP BY 1""").fetchall())
check("all trips into the zone = an independent count from zone_day",
      (int(al.uber_lyft_2024.iloc[0] + al.yellow_2024.iloc[0]), int(al.uber_lyft_2025.iloc[0] + al.yellow_2025.iloc[0])) == (into[2024], into[2025]))
rk = zl.dropna(subset=["rank_uber_lyft_fall"]).sort_values("rank_uber_lyft_fall")
check("ranked zones all have at least 10,000 trips into the zone on the 2024 dates",
      len(rk) >= 20 and ((rk.uber_lyft_2024 + rk.yellow_2024) >= 10000).all(), f"{len(rk)} zones")
top_bottom = pd.concat([rk.head(10), rk.tail(10)])
top_bottom.to_csv(OUT / "neighborhoods_top_bottom.csv", index=False)

plot = ar.drop(index=[a for a in ar.index if a == "EWR"]).sort_values("all_change", ascending=False)
ys = np.arange(len(plot))
fig, (a1, a2) = plt.subplots(1, 2, figsize=(12, 3.9), sharey=True)
for ax, vals, color, fmt, title in (
        (a1, plot.all_change * 100, GROUP["toll-zone trips"][1], "{:+.1f}%", "Lost or gained: all trips into the zone, per day"),
        (a2, plot.taxi_share_change_pts, SERVICE["yellow"][1], "{:+.1f}", "Switched: taxi share of those trips (points)")):
    ax.barh(ys, vals, color=color, height=0.6)
    ax.axvline(0, color=INK2, lw=1)
    for y, v in zip(ys, vals):
        ax.annotate(fmt.format(v), xy=(v, y), xytext=(5 if v >= 0 else -5, 0), textcoords="offset points",
                    ha="left" if v >= 0 else "right", va="center", fontsize=9, color=INK)
    lo, hi = min(0, vals.min()), max(0, vals.max())
    ax.set_xlim(lo - 0.3 * (hi - lo) - 0.5, hi + 0.3 * (hi - lo) + 0.5)
    ax.set_title(title, fontsize=11)
    ax.grid(axis="y", visible=False)
a1.set_yticks(ys, plot.index)
a1.invert_yaxis()
fig.suptitle("Trips into the toll zone by where they start: Jan 5 – Dec 31, 2025 vs. 2024", x=0.01, ha="left", fontweight="bold")
fig.tight_layout()
save(fig, "neighborhoods.png")
plt.show()
show = ["area", "zone_name", "uber_lyft_2024", "yellow_2024", "uber_lyft_change", "yellow_change", "all_change", "taxi_share_change_pts", "rank_uber_lyft_fall"]
top_bottom[show].style.format({"uber_lyft_2024": "{:,.0f}", "yellow_2024": "{:,.0f}", "uber_lyft_change": "{:+.1%}", "yellow_change": "{:+.1%}",
                               "all_change": "{:+.1%}", "taxi_share_change_pts": "{:+.2f}"})
''')

code('''
ar.drop(columns=["level", "pu_zone", "zone_name", "rank_uber_lyft_fall"]).style.format(
    {c: "{:,.0f}" for c in COLS} | {c: "{:+.1%}" for c in ["uber_lyft_change", "yellow_change", "all_change"]}
    | {c: "{:.2%}" for c in ["taxi_share_2024", "taxi_share_2025"]} | {"taxi_share_change_pts": "{:+.2f}"})
''')

md("""
## 8. The second source: MTA ridership joined on date
`10_mta_join.sql` joins the `days` table (section 3) to each day's valid trips from `zone_day` (toll-zone and other, Uber + Lyft and yellow), then averages per day by month and indexes each series to the same month of 2024 (= 100, a window function), which removes seasonality. The MTA counts are systemwide: they cannot say whether riders who left Uber/Lyft in the toll zone took the subway, so this is context, not an estimate.
""")

code('''
mj = q("10_mta_join.sql")
mj.to_csv(OUT / "mta_join_monthly.csv", index=False)
dj = con.execute("SELECT * FROM day_join ORDER BY date").df()
TRIP_COLS = ["toll_uber_lyft", "toll_yellow", "other_uber_lyft", "other_yellow"]
check("MTA join: 1,704 days, each with subway, bus and the four TLC series",
      len(dj) == 1704 and dj[["subway_riders", "bus_riders"] + TRIP_COLS].notna().all().all())
check("MTA join: toll-zone vehicle entries on exactly the 604 days from Jan 5, 2025",
      (dj.crz_vehicle_entries.notna() == (dj.period == "after")).all())
window_valid = con.execute("""SELECT sum(valid_trips) FROM zone_day WHERE service IN ('uber', 'lyft', 'yellow')
                              AND pickup_date BETWEEN DATE '2022-01-01' AND DATE '2026-08-31'""").fetchone()[0]
check("MTA join: the daily trips add up to zone_day's valid trips in the window", int(dj[TRIP_COLS].sum().sum()) == int(window_valid))
per = dj.groupby("period", sort=False)[["subway_riders", "bus_riders", "crz_vehicle_entries"] + TRIP_COLS].mean()
per.loc["change"] = per.loc["after"] / per.loc["before"] - 1
per.to_csv(OUT / "mta_join_periods.csv")

after = mj[mj.year >= 2025].copy()
x = pd.to_datetime(after.month)
SERIES = [("subway_idx", "Subway riders (systemwide)", INK2, "-"), ("bus_idx", "Bus riders (systemwide)", "#8c8c8c", ":"),
          ("toll_uber_lyft_idx", "Toll-zone Uber + Lyft trips", SERVICE["uber"][1], "-"),
          ("toll_yellow_idx", "Toll-zone yellow taxi trips", SERVICE["yellow"][1], "-")]
fig, ax = plt.subplots(figsize=(10, 4.4))
ax.axhline(100, color=INK2, lw=1)
for col, label, color, ls in SERIES:
    ax.plot(x, after[col], color=color, ls=ls, label=label)
end_labels(ax, [(x.iloc[-1], after[col].iloc[-1], label) for col, label, _, _ in SERIES])
ax.xaxis.set_major_formatter(mdates.DateFormatter("%b %Y"))
ax.set_ylabel("Per day, same month of 2024 = 100")
ax.set_title("After the toll: MTA riders vs. trips in the toll zone, each vs. the same month of 2024")
save(fig, "mta_join.png")
plt.show()
per.style.format(lambda v: f"{v:+.1%}" if abs(v) < 5 else f"{v:,.0f}", na_rep="")
''')

md("""
## 9. Who ended up paying the toll (the second question, part 2)
`09_who_paid.sql`: valid trips charged the congestion relief zone fee from Jan 5, 2025 to Aug 31, 2026, by service, by trip type (starts in the zone / ends in it / neither) and by pickup area. Uber/Lyft trips pay 1.50 dollars, taxi trips 0.75. Trips that paid but neither start nor end in the zone passed through it (or end in a border zone): they count as "other trips" in the DiD, so their share shows how much of the comparison group was itself charged.
""")

code('''
wp = q("09_who_paid.sql")
wp.to_csv(OUT / "who_paid.csv", index=False)
svc = wp[wp.breakdown == "service"].set_index("service")
zm_fees = con.execute("""SELECT service, sum(v.fee_sum) AS fees
    FROM (SELECT unnest(map_keys(services)) AS service, unnest(map_values(services)) AS v, month FROM zone_month)
    WHERE month BETWEEN '2025-01' AND '2026-08' AND service IN ('uber', 'lyft', 'yellow') GROUP BY 1""").df().set_index("service").fees
early = con.execute("""SELECT service, sum(valid_fee_paid) AS trips, sum(valid_fee_sum) AS fees FROM zone_day
    WHERE pickup_date BETWEEN DATE '2025-01-01' AND DATE '2025-01-04' AND service IN ('uber', 'lyft', 'yellow')
    GROUP BY 1""").df().set_index("service")
check("fees from Jan 5 + fees on trips picked up Jan 1-4, 2025 = zone_month's fee totals, per service",
      all(abs(svc.fees[s] + early.fees.get(s, 0) - zm_fees[s]) < 0.01 for s in SERVICE),
      ", ".join(f"{s}: {int(early.trips.get(s, 0)):,} trips charged before Jan 5" for s in SERVICE))
# Those early trips were picked up late on Jan 4 and ran past midnight into the toll's start (checked on the
# Jan 2025 files: 1,179 of 1,184 Uber/Lyft and 399 of 401 yellow such records were picked up 23:00-23:59).
for b in ["trip type", "pickup area"]:
    part = wp[wp.breakdown == b].groupby("service")[["valid_trips", "fee_paid_trips", "fees"]].sum()
    check(f"who paid: the {b} rows add up to each service's totals",
          np.allclose(part.loc[svc.index].values, svc[["valid_trips", "fee_paid_trips", "fees"]].values))
tt = wp[wp.breakdown == "trip type"]
other_paid = tt[tt.trip_type.str.startswith("neither")].set_index("service").share_of_trips_paid
print("Comparison group ('other trips') charged the toll: " + ", ".join(f"{s} {other_paid[s]:.1%}" for s in SERVICE))
print(f"Uber + Lyft riders paid {svc.loc[['uber', 'lyft'], 'fees'].sum() / svc.fees.sum():.1%} of the fees "
      f"({svc.loc[['uber', 'lyft'], 'fee_paid_trips'].sum() / svc.fee_paid_trips.sum():.1%} of the fee-paying trips).")

TYPES = ["starts in the zone", "ends in the zone", "neither: passes through or border"]
fig, ax = plt.subplots(figsize=(10, 3.8))
h = 0.26
for i, s in enumerate(["uber", "lyft", "yellow"]):
    label, color = SERVICE[s]
    vals = [tt[(tt.service == s) & (tt.trip_type == k)].fees.iloc[0] / 1e6 for k in TYPES]
    ys = np.arange(len(TYPES))[::-1] + (1 - i) * (h + 0.02)
    ax.barh(ys, vals, height=h, color=color, label=label)
    for y, v in zip(ys, vals):
        ax.annotate(f"{v:,.1f}", xy=(v, y), xytext=(4, 0), textcoords="offset points", va="center", fontsize=9, color=INK)
ax.set_yticks(np.arange(len(TYPES))[::-1], TYPES)
ax.grid(axis="y", visible=False)
ax.set_xlim(0, ax.get_xlim()[1] * 1.08)
ax.set_xlabel("Toll fees paid, Jan 5, 2025 – Aug 31, 2026 (millions of dollars)")
ax.set_title("Who paid the toll: fees by service and trip type")
ax.legend(loc="lower right")
save(fig, "who_paid.png")
plt.show()
wp[wp.breakdown != "pickup area"].style.format({"valid_trips": "{:,.0f}", "fee_paid_trips": "{:,.0f}", "fees": "{:,.0f}",
                                                 "share_of_trips_paid": "{:.1%}", "fee_per_paying_trip": "{:.2f}"}, na_rep="")
''')

md("""
## 10. Ask it twice: the key number two ways (Spark SQL and the zone_month documents)
`13_ask_it_twice.sql`: Uber + Lyft trips in the toll zone, 2025 vs. 2024 (and yellow), counted trip by trip by Spark SQL over silver (`spark/sql/15_ask_it_twice.sql`, partition-pruned to 2024–2025) and from the zone_month documents that are loaded into Atlas. They must agree exactly. The MQL aggregation in Atlas (`atlas/`, step 10) is the third count. The TLC's published figures (Uber/Lyft −4.5%, taxis +17%, the toll's first year vs. 2024) use the TLC's own definitions.
""")

code('''
ait = q("13_ask_it_twice.sql")
ait.to_csv(OUT / "ask_it_twice.csv", index=False)
check("ask it twice: Spark SQL over silver = the zone_month documents, 2024 and 2025",
      len(ait) == 2 and (ait.spark_2024 == ait.zone_month_2024).all() and (ait.spark_2025 == ait.zone_month_2025).all())
ait.style.format({c: "{:,.0f}" for c in ["spark_2024", "spark_2025", "zone_month_2024", "zone_month_2025"]}
                 | {"change": "{:+.2%}", "tlc_published_change": "{:+.1%}"})
''')

md("""
## Checks
Every test in this notebook, in order. The notebook stops at the first failure, so a complete run means all passed.
""")

code('''
print(f"{sum(ok for _, ok, _ in CHECKS)} of {len(CHECKS)} checks passed")
for name, ok, detail in CHECKS:
    print(("PASS  " if ok else "FAIL  ") + name)
''')

nb = nbf.v4.new_notebook()
nb["cells"] = cells
nb["metadata"]["kernelspec"] = {"display_name": "Python 3", "language": "python", "name": "python3"}
out = REPO / "notebooks" / "02_analysis.ipynb"
nbf.write(nb, out)
print("wrote", out, len(cells), "cells")
