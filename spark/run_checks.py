"""Step 10's Spark session: EDA over all silver trips, the yellow payment-type check over the raw yellow
files, and the Spark SQL side of ask it twice (D-041, D-044, D-045). Writes CSVs to OUT/checks/.

  checks/profile/          per service x year x measure (miles, minutes, fare): missing, percentiles,
                           extremes, values beyond the quality rules            (09_profile.sql)
  checks/histograms/       binned miles, minutes, fare per service x year      (10_histograms.sql)
  checks/missing/          missing values per column, per service x year       (11_missing.sql)
  checks/yellow_payment/   raw yellow records by month x toll group x payment type x fare sign x
                           request source x the other four rules               (12, 13_yellow_*.sql)
  checks/yellow_twins/     negative-fare records with a positive twin, by month x payment type (14)
  checks/ask_it_twice/     valid toll-zone trips per service, 2024 and 2025    (15_ask_it_twice.sql)

Reads silver from OUT/silver/trips (written by build_tables.py) and the raw yellow files from RAW.
Every query is a Spark SQL file in spark/sql/ (D-032), run through build_tables.run_sql. The job
checks its own outputs (totals = the TLC's footer counts) and exits 1 if a check fails.

Run on Dataproc through spark/submit.sh:
  run_checks.py --raw gs://B/raw --ref gs://B/ref --sql gs://B/code/sql --out gs://B \
                --first 2022-01 --last 2026-08
"""
import argparse
import sys
import time
from functools import reduce

from pyspark.sql import DataFrame

import build_tables as bt


# ---------- queries (each takes DataFrames, returns a DataFrame; the unit tests call them too) ----------

def profile(spark, sql, trips):
    return bt.run_sql(spark, sql, "09_profile.sql", {"trips": trips})


def histograms(spark, sql, trips):
    return bt.run_sql(spark, sql, "10_histograms.sql", {"trips": trips})


def missing(spark, sql, trips):
    return bt.run_sql(spark, sql, "11_missing.sql", {"trips": trips})


def read_yellow_raw_file(spark, sql, path, file_month):
    """One raw yellow file with payment_type, fare, total and request_source (12_yellow_raw.sql)."""
    raw = spark.read.parquet(path)
    request_source = ("CAST(request_source AS STRING)" if "request_source" in raw.columns
                      else "'(not in file)'")
    view = f"yraw_{file_month.replace('-', '_')}"
    return bt.run_sql(spark, sql, "12_yellow_raw.sql", {view: raw},
                      raw_view=view, file_month=file_month, request_source=request_source)


def yellow_raw(spark, sql, raw_root, months):
    frames = [read_yellow_raw_file(spark, sql, f"{raw_root}/yellow/yellow_tripdata_{ym}.parquet", ym)
              for ym in months]
    return reduce(DataFrame.unionByName, frames)


def yellow_payment(spark, sql, yraw, zones):
    return bt.run_sql(spark, sql, "13_yellow_payment.sql", {"yellow_raw": yraw, "zones": zones})


def yellow_twins(spark, sql, yraw):
    return bt.run_sql(spark, sql, "14_yellow_twins.sql", {"yellow_raw": yraw})


def ask_it_twice(spark, sql, trips, zones):
    return bt.run_sql(spark, sql, "15_ask_it_twice.sql", {"trips": trips, "zones": zones})


# ---------- checks on the outputs ----------

def find_problems(profile_rows, hist_rows, missing_rows, payment_rows, twin_rows, ask_rows,
                  footer_rows, months):
    """Each output against the TLC's footer counts and against the others. Returns a list of problems."""
    problems = []
    footer_total = sum(int(r["yellow"]) + int(r["uber_lyft_all_hv"]) for r in footer_rows)
    footer_yellow = {r["month"]: int(r["yellow"]) for r in footer_rows}

    for measure in ("miles", "minutes", "fare"):
        n = sum(r["trips"] for r in profile_rows if r["measure"] == measure)
        if n != footer_total:
            problems.append(f"profile {measure}: {n} trips, footer counts {footer_total}")
    by_cell = {}
    for r in hist_rows:
        key = (r["service"], r["year"], r["measure"])
        by_cell[key] = by_cell.get(key, 0) + r["trips"]
    for r in profile_rows:
        if by_cell.get((r["service"], r["year"], r["measure"])) != r["trips"]:
            problems.append(f"histogram bins of {r['service']} {r['year']} {r['measure']} do not add up to its trips")
    n = sum(r["trips"] for r in missing_rows)
    if n != footer_total:
        problems.append(f"missing-values table: {n} trips, footer counts {footer_total}")

    per_month = {}
    for r in payment_rows:
        per_month[r["file_month"]] = per_month.get(r["file_month"], 0) + r["records"]
    for ym in months:
        if per_month.get(ym) != footer_yellow.get(ym):
            problems.append(f"yellow payment {ym}: {per_month.get(ym)} records, footer {footer_yellow.get(ym)}")
    negatives = {}
    for r in payment_rows:
        if r["fare_sign"] == "negative":
            negatives[r["file_month"]] = negatives.get(r["file_month"], 0) + r["records"]
    twin_neg = {}
    for r in twin_rows:
        twin_neg[r["file_month"]] = twin_neg.get(r["file_month"], 0) + r["negative_records"]
        if r["with_positive_twin"] > r["negative_records"]:
            problems.append(f"twins {r['file_month']} type {r['payment_type']}: more twins than records")
    if {k: v for k, v in negatives.items() if v} != twin_neg:
        problems.append("negative-fare records differ between the payment table and the twin table")

    if sorted((r["service"], r["year"]) for r in ask_rows) != sorted(
            (s, y) for s in ("lyft", "uber", "yellow") for y in (2024, 2025)):
        problems.append(f"ask it twice: expected 3 services x 2 years, got {[(r['service'], r['year']) for r in ask_rows]}")
    return problems


# ---------- the job ----------

def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--raw", required=True, help="bronze root, e.g. gs://BUCKET/raw")
    p.add_argument("--ref", required=True, help="reference files, e.g. gs://BUCKET/ref")
    p.add_argument("--sql", required=True, help="folder holding spark/sql/*.sql")
    p.add_argument("--out", required=True, help="root holding silver/ and receiving checks/, e.g. gs://BUCKET")
    p.add_argument("--first", default="2022-01", help="first yellow month for the payment check")
    p.add_argument("--last", default="2026-08", help="last yellow month for the payment check")
    a = p.parse_args(argv)

    months = bt.month_range(a.first, a.last)
    out = a.out.rstrip("/")
    spark = bt.spark_session("who-switched-checks")
    sql = bt.load_sql(spark, a.sql)
    print(f"Spark {spark.version}, application {spark.sparkContext.applicationId}; silver {out}/silver/trips; "
          f"yellow payment check {months[0]} .. {months[-1]} ({len(months)} files)", flush=True)
    trips = spark.read.parquet(f"{out}/silver/trips")
    zones = bt.build_zones(spark, sql, bt.read_csv(spark, f"{a.ref}/taxi_zone_lookup.csv"),
                           bt.read_csv(spark, f"{a.ref}/toll_zone_list.csv")).cache()
    footer_rows = [r for r in bt.read_csv(spark, f"{a.ref}/monthly_trip_counts.csv").collect()]
    timings = {}

    def write(name, df):
        t = time.time()
        rows = df.collect()
        small = spark.createDataFrame(rows, df.schema) if rows else df
        small.repartition(1).write.mode("overwrite").option("header", True).csv(f"{out}/checks/{name}")
        timings[name] = time.time() - t
        print(f"[{name}] {len(rows)} rows, {timings[name]:.0f} s", flush=True)
        return rows

    # Ask it twice first, with its plan: the partition and column pruning are the performance note.
    ask_df = ask_it_twice(spark, sql, trips, zones)
    print("\n== ask it twice: physical plan", flush=True)
    ask_df.explain(mode="formatted")
    ask_rows = write("ask_it_twice", ask_df)
    spark.createDataFrame(ask_rows, ask_df.schema).show(truncate=False)

    profile_rows = write("profile", profile(spark, sql, trips))
    hist_rows = write("histograms", histograms(spark, sql, trips))
    missing_rows = write("missing", missing(spark, sql, trips))
    yraw = yellow_raw(spark, sql, a.raw, months)
    payment_rows = write("yellow_payment", yellow_payment(spark, sql, yraw, zones))
    twin_rows = write("yellow_twins", yellow_twins(spark, sql, yraw))

    # Footer counts: all months for the silver totals; the yellow check compares only the months it read.
    problems = find_problems(profile_rows, hist_rows, missing_rows, payment_rows, twin_rows, ask_rows,
                             footer_rows, months)
    print("\n== stage times (s)")
    for name, secs in timings.items():
        print(f"  {secs:7.0f}  {name}")
    print(f"  {sum(timings.values()):7.0f}  total")
    if problems:
        print("\nCHECKS FAILED:\n  " + "\n  ".join(problems))
        sys.exit(1)
    print(f"\nALL CHECKS PASSED: profile, histograms and missing values cover all trips (= footer counts); "
          f"yellow payment table = footer counts for {len(months)} files; twins consistent; "
          f"ask it twice has 3 services x 2 years.")


if __name__ == "__main__":
    main()
