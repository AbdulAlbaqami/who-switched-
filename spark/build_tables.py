"""Build the silver and gold layers from the raw TLC files (bronze), with row-count checks.

Layers (D-026):
  bronze  RAW/{yellow,fhvhv}/<service>_tripdata_<YYYY-MM>.parquet   the TLC's files, untouched
  silver  OUT/silver/trips/service=<s>/file_month=<YYYY-MM>/        one row per trip, one schema,
                                                                     5 quality rules + is_valid (D-027)
  gold    OUT/gold/od_day/file_month=<YYYY-MM>/                     day x service x pickup x dropoff zone
          OUT/gold/zone_day/                                         day x service x pickup zone x dropoff group
          OUT/gold/zone_month/                                       pickup zone x month, services nested
  checks  OUT/checks/{trips_in,layers,quality_profile}/              CSV; the job exits 1 if a check fails

Every transform and check is a Spark SQL file in spark/sql/ (D-032). This script reads the inputs,
runs the SQL files in order and writes the results. Each build_* / check_* function takes DataFrames
and returns a DataFrame, so the unit tests (spark/tests/) run the same SQL on hand-made data.

A run adds or replaces the silver months it is given, then rebuilds gold from all silver under OUT.
So a new month later on is one more run for that month.

Run on Dataproc through spark/submit.sh:
  build_tables.py --raw gs://B/raw --ref gs://B/ref --sql gs://B/code/sql \
                  --out gs://B/test --first 2025-01 --last 2025-01
"""
import argparse
import re
import sys
import time
from functools import reduce
from string import Template

from pyspark.sql import DataFrame, SparkSession

SOURCES = ("yellow", "fhvhv")


# ---------- setup ----------

def spark_session(app="who-switched-build"):
    return (SparkSession.builder.appName(app)
            # Raw timestamps are New York clock times with no zone; UTC keeps them as written (D-032).
            .config("spark.sql.session.timeZone", "UTC")
            # Writing silver for some months replaces only those months' folders.
            .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
            # Keep partition values such as file_month=2025-01 as strings.
            .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
            .getOrCreate())


def month_range(first, last):
    for ym in (first, last):
        if not re.fullmatch(r"20\d\d-(0[1-9]|1[0-2])", ym):
            raise ValueError(f"not a month (YYYY-MM): {ym}")
    if first > last:
        raise ValueError(f"first month {first} is after last month {last}")
    y, m = map(int, first.split("-"))
    out = []
    while f"{y}-{m:02d}" <= last:
        out.append(f"{y}-{m:02d}")
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


def load_sql(spark, sql_dir):
    """Every .sql file in sql_dir (a gs:// or HDFS folder) as {file name: text}."""
    pairs = spark.sparkContext.wholeTextFiles(sql_dir.rstrip("/") + "/*.sql").collect()
    sql = {path.rsplit("/", 1)[-1]: text for path, text in pairs}
    if not sql:
        raise FileNotFoundError(f"no .sql files in {sql_dir}")
    return sql


def run_sql(spark, sql, name, views=None, **params):
    """Register the input DataFrames as views, fill in ${placeholders}, run one SQL file."""
    for view, df in (views or {}).items():
        df.createOrReplaceTempView(view)
    text = Template(sql[name]).substitute(params) if params else sql[name]
    return spark.sql(text.strip().rstrip(";"))


def read_csv(spark, path):
    return spark.read.option("header", True).csv(path)


# ---------- silver ----------

def read_raw_file(spark, sql, path, source, file_month):
    """One raw file, cast to the shared trip schema (01_silver_<source>.sql)."""
    raw = spark.read.parquet(path)
    cbd_fee = ("CAST(cbd_congestion_fee AS DOUBLE)" if "cbd_congestion_fee" in raw.columns
               else "CAST(NULL AS DOUBLE)")
    view = f"raw_{source}_{file_month.replace('-', '_')}"
    return run_sql(spark, sql, f"01_silver_{source}.sql", {view: raw},
                   raw_view=view, file_month=file_month, cbd_fee=cbd_fee)


def add_rules(spark, sql, trips_cast):
    """The five quality rules and is_valid (02_silver_rules.sql)."""
    return run_sql(spark, sql, "02_silver_rules.sql", {"trips_cast": trips_cast})


def build_silver(spark, sql, raw_root, months):
    frames = [read_raw_file(spark, sql, f"{raw_root}/{src}/{src}_tripdata_{ym}.parquet", src, ym)
              for ym in months for src in SOURCES]
    return add_rules(spark, sql, reduce(DataFrame.unionByName, frames))


# ---------- gold ----------

def build_zones(spark, sql, zone_lookup, toll_zone_list):
    return run_sql(spark, sql, "00_zones.sql",
                   {"zone_lookup": zone_lookup, "toll_zone_list": toll_zone_list})


def build_od_day(spark, sql, trips):
    return run_sql(spark, sql, "04_gold_od_day.sql", {"trips": trips})


def build_zone_day(spark, sql, od_day, zones):
    return run_sql(spark, sql, "05_gold_zone_day.sql", {"od_day": od_day, "zones": zones})


def build_zone_month(spark, sql, od_day, zones):
    return run_sql(spark, sql, "06_gold_zone_month.sql", {"od_day": od_day, "zones": zones})


# ---------- checks ----------

def check_trips_in(spark, sql, trips, footer_counts):
    return run_sql(spark, sql, "03_check_trips_in.sql", {"trips": trips, "footer_counts": footer_counts})


def check_layers(spark, sql, trips, od_day, zone_day, zone_month):
    return run_sql(spark, sql, "07_check_layers.sql",
                   {"trips": trips, "od_day": od_day, "zone_day": zone_day, "zone_month": zone_month})


def quality_profile(spark, sql, trips):
    return run_sql(spark, sql, "08_quality_profile.sql", {"trips": trips})


# ---------- the job ----------

def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--raw", required=True, help="bronze root, e.g. gs://BUCKET/raw")
    p.add_argument("--ref", required=True, help="reference files, e.g. gs://BUCKET/ref")
    p.add_argument("--sql", required=True, help="folder holding spark/sql/*.sql, e.g. gs://BUCKET/code/sql")
    p.add_argument("--out", required=True, help="output root, e.g. gs://BUCKET/test")
    p.add_argument("--first", required=True, help="first month, YYYY-MM")
    p.add_argument("--last", required=True, help="last month, YYYY-MM")
    a = p.parse_args(argv)

    months = month_range(a.first, a.last)
    out = a.out.rstrip("/")
    spark = spark_session()
    sql = load_sql(spark, a.sql)
    print(f"Spark {spark.version}, application {spark.sparkContext.applicationId}; "
          f"{len(months)} months ({months[0]} .. {months[-1]}) x {len(SOURCES)} sources -> {out}", flush=True)
    timings = {}

    def stage(name, fn):
        t = time.time()
        result = fn()
        timings[name] = time.time() - t
        print(f"[{name}] {timings[name]:.0f} s", flush=True)
        return result

    # Silver: write the given months, then read back every month under OUT.
    silver_path = f"{out}/silver/trips"
    stage("silver: read raw, cast, flag, write",
          lambda: build_silver(spark, sql, a.raw, months)
          .write.mode("overwrite").partitionBy("service", "file_month").parquet(silver_path))
    trips = spark.read.parquet(silver_path)

    zones = build_zones(spark, sql, read_csv(spark, f"{a.ref}/taxi_zone_lookup.csv"),
                        read_csv(spark, f"{a.ref}/toll_zone_list.csv")).cache()
    footer_counts = read_csv(spark, f"{a.ref}/monthly_trip_counts.csv")

    # Gold: rebuilt from all silver (static overwrite: the whole table is replaced).
    gold = f"{out}/gold"
    stage("gold: od_day",
          lambda: build_od_day(spark, sql, trips).repartition("file_month")
          .write.mode("overwrite").option("partitionOverwriteMode", "static")
          .partitionBy("file_month").parquet(f"{gold}/od_day"))
    od_day = spark.read.parquet(f"{gold}/od_day")
    stage("gold: zone_day",
          lambda: build_zone_day(spark, sql, od_day, zones).repartition(1)
          .write.mode("overwrite").parquet(f"{gold}/zone_day"))
    stage("gold: zone_month",
          lambda: build_zone_month(spark, sql, od_day, zones).repartition(1)
          .write.mode("overwrite").parquet(f"{gold}/zone_month"))
    zone_day = spark.read.parquet(f"{gold}/zone_day")
    zone_month = spark.read.parquet(f"{gold}/zone_month")

    # Checks: computed once, written as CSV, printed, and they decide the exit code.
    def write_check(name, df):
        rows = df.collect()
        small = spark.createDataFrame(rows, df.schema)
        small.repartition(1).write.mode("overwrite").option("header", True).csv(f"{out}/checks/{name}")
        print(f"\n== {name} ({len(rows)} rows)")
        small.show(len(rows), truncate=False)
        return rows

    trips_in = stage("check: trips in vs. footer counts",
                     lambda: write_check("trips_in", check_trips_in(spark, sql, trips, footer_counts)))
    layers = stage("check: layers agree",
                   lambda: write_check("layers", check_layers(spark, sql, trips, od_day, zone_day, zone_month)))
    stage("quality profile", lambda: write_check("quality_profile", quality_profile(spark, sql, trips)))

    expected = {(src, ym) for src in SOURCES for ym in months}
    seen = {(r["source"], r["file_month"]) for r in trips_in}
    problems = []
    if not expected <= seen:
        problems.append(f"files with no silver rows: {sorted(expected - seen)}")
    problems += [f"trips in: {r['source']} {r['file_month']} footer {r['footer_rows']} silver {r['silver_rows']}"
                 for r in trips_in if not r["ok"]]
    problems += [f"layers: {r['service']} {r['file_month']} do not agree" for r in layers if not r["ok"]]

    print("\n== stage times (s)")
    for name, secs in timings.items():
        print(f"  {secs:7.0f}  {name}")
    print(f"  {sum(timings.values()):7.0f}  total")
    if problems:
        print("\nCHECKS FAILED:\n  " + "\n  ".join(problems))
        sys.exit(1)
    print(f"\nALL CHECKS PASSED: {len(trips_in)} files match their footer counts; "
          f"{len(layers)} service-months agree across silver, od_day, zone_day and zone_month.")


if __name__ == "__main__":
    main()
