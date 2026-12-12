"""Unit tests for spark/run_checks.py and spark/sql/09-15: hand-made trips, answers worked out by hand.

Runs on the Dataproc cluster (the laptop has no Java):   spark/submit.sh test
Prints PASS or FAIL per test; exits 1 if any test fails (D-031).
"""
import argparse
import datetime as dt
import sys
import traceback

from pyspark.sql.types import (BooleanType, DoubleType, IntegerType, LongType, StringType, StructField,
                               StructType, TimestampNTZType)

import build_tables as bt
import run_checks as rc

TESTS = []


def test(fn):
    TESTS.append(fn)
    return fn


def eq(got, want, what):
    if got != want:
        raise AssertionError(f"{what}: got {got!r}, want {want!r}")


def T(s):
    return dt.datetime.fromisoformat(s) if s else None


class Ctx:
    def __init__(self, spark, sql, sql_dir, ref, tmp):
        self.spark, self.sql, self.sql_dir, self.ref, self.tmp = spark, sql, sql_dir, ref, tmp


# Silver-shaped trips (only the columns the queries read, plus the partition columns).
SILVER = StructType([StructField("service", StringType()), StructField("file_month", StringType()),
                     StructField("pickup_ts", TimestampNTZType()), StructField("dropoff_ts", TimestampNTZType()),
                     StructField("pu_zone", IntegerType()), StructField("do_zone", IntegerType()),
                     StructField("miles", DoubleType()), StructField("minutes", DoubleType()),
                     StructField("fare", DoubleType()), StructField("cbd_fee", DoubleType()),
                     StructField("payment_type", IntegerType()), StructField("is_valid", BooleanType())])


def s(service, month, pu, do, miles, minutes, fare, valid=True, pay=None, fee=None, ts="2025-01-10 08:00:00"):
    return (service, month, T(ts), T(ts), pu, do, miles, minutes, fare, fee, pay, valid)


def trips_df(ctx, rows):
    return ctx.spark.createDataFrame(rows, SILVER)


def zones_of(ctx):
    return bt.build_zones(ctx.spark, ctx.sql, bt.read_csv(ctx.spark, f"{ctx.ref}/taxi_zone_lookup.csv"),
                          bt.read_csv(ctx.spark, f"{ctx.ref}/toll_zone_list.csv"))


# Raw yellow files, shaped like the TLC's (with and without request_source).
def raw_yellow_schema(with_request_source):
    f = [StructField("VendorID", IntegerType()),
         StructField("tpep_pickup_datetime", TimestampNTZType()), StructField("tpep_dropoff_datetime", TimestampNTZType()),
         StructField("PULocationID", IntegerType()), StructField("DOLocationID", IntegerType()),
         StructField("trip_distance", DoubleType()), StructField("payment_type", LongType()),
         StructField("fare_amount", DoubleType()), StructField("total_amount", DoubleType())]
    if with_request_source:
        f.append(StructField("request_source", StringType()))
    return StructType(f)


def ry(pu, do, pu_zone, do_zone, miles, pay, fare, total, *rs, vendor=2):
    return (vendor, T(pu), T(do), pu_zone, do_zone, miles, pay, fare, total) + rs


# 2026-06 file (has request_source). 161 and 230 are inside the toll zone; 236 and 1 are outside.
RAW_JUN = [
    ry("2026-06-01 08:00:00", "2026-06-01 08:10:00", 161, 236, 1.0, 1, 12.0, 18.0, "HV0003"),  # Uber, toll zone
    ry("2026-06-01 09:00:00", "2026-06-01 09:10:00", 161, 236, 1.0, 1, 12.0, 18.0, "HV0005"),  # Lyft, toll zone
    ry("2026-06-01 10:00:00", "2026-06-01 10:10:00", 236, 1, 1.0, 0, -4.0, 5.0, "A"),         # Flex Fare, own app, other
    ry("2026-06-01 11:00:00", "2026-06-01 11:10:00", 236, 1, 1.0, 1, 12.0, 18.0, None),       # blank, other
    ry("2026-06-01 12:00:00", "2026-06-01 12:10:00", 236, 1, 1.0, 1, 12.0, 18.0, "EH0001"),   # e-hail, other
    ry("2026-06-01 13:00:00", "2026-06-01 13:10:00", 236, 1, 1.0, 1, 12.0, 18.0, "ZZ"),       # unexpected code
]
# 2025-03 file (no request_source): a refund with its twin, a dispute without, Flex Fare trips.
RAW_MAR = [
    ry("2025-03-03 08:00:00", "2025-03-03 08:10:00", 161, 236, 2.0, 1, 15.0, 20.0),            # the trip
    ry("2025-03-03 08:00:00", "2025-03-03 08:10:00", 161, 236, 2.0, 2, -15.0, -20.0),          # its reversal (twin)
    ry("2025-03-03 09:00:00", "2025-03-03 09:10:00", 161, 236, 2.0, 4, -15.0, -20.0),          # dispute, no twin
    ry("2025-03-03 10:00:00", "2025-03-03 10:10:00", 230, 236, 2.0, 0, -4.0, 5.0),             # Flex Fare, valid
    ry("2025-03-03 11:00:00", "2025-03-03 11:00:00", 230, 236, 2.0, 0, -4.0, 5.0),             # Flex Fare, 0 minutes
    ry("2025-03-03 12:00:00", "2025-03-03 12:10:00", 230, 236, 2.0, 1, 15.0, 20.0, vendor=1),  # same time, other vendor
    ry("2025-03-03 12:00:00", "2025-03-03 12:10:00", 230, 236, 2.0, 3, -15.0, -20.0),          # vendor 2: no twin
]


def write_raw(ctx, path, schema, rows):
    ctx.spark.createDataFrame(rows, schema).coalesce(1).write.mode("overwrite").parquet(path)
    return path


def raw_root(ctx):
    root = f"{ctx.tmp}/checks_raw"
    write_raw(ctx, f"{root}/yellow/yellow_tripdata_2026-06.parquet", raw_yellow_schema(True), RAW_JUN)
    write_raw(ctx, f"{root}/yellow/yellow_tripdata_2025-03.parquet", raw_yellow_schema(False), RAW_MAR)
    return root


# ---------- tests ----------

@test
def profile_counts_missing_extremes_and_rule_limits(ctx):
    rows = [s("uber", "2025-01", 161, 236, m, 10.0, f) for m, f in ((1.0, 10.0), (2.0, 20.0), (3.0, 30.0))]
    rows += [s("uber", "2025-02", 161, 236, None, 0.0, -5.0), s("uber", "2025-02", 161, 236, 150.0, 200.0, 40.0)]
    got = {r["measure"]: r for r in rc.profile(ctx.spark, ctx.sql, trips_df(ctx, rows)).collect()}
    eq(sorted(got), ["fare", "miles", "minutes"], "one row per measure (one service-year)")
    m = got["miles"]
    eq((m["trips"], m["missing"], m["min_value"], m["max_value"], m["p50"]), (5, 1, 1.0, 150.0, 2.0), "miles")
    eq((m["below_rule"], m["above_rule"]), (0, 1), "miles beyond the rule")
    eq((got["minutes"]["below_rule"], got["minutes"]["above_rule"]), (1, 1), "minutes: 0 and 200")
    eq((got["fare"]["below_rule"], got["fare"]["above_rule"], got["fare"]["min_value"]), (1, 0, -5.0), "fare")
    eq(got["fare"]["year"], 2025, "year from the file month")


@test
def histogram_bins_and_totals(ctx):
    rows = [s("yellow", "2024-05", 1, 2, m, 5.5, f) for m, f in
            ((0.3, 3.0), (0.5, 3.9), (0.99, 119.0), (31.0, 500.0), (-1.0, -2.0), (None, None))]
    got = {(r["measure"], r["bin"]): r["trips"] for r in rc.histograms(ctx.spark, ctx.sql, trips_df(ctx, rows)).collect()}
    eq({k[1]: v for k, v in got.items() if k[0] == "miles"},
       {0.0: 1, 0.5: 2, 30.0: 1, -1.0: 1, None: 1}, "miles bins (0.5 wide, cap 30)")
    eq({k[1]: v for k, v in got.items() if k[0] == "fare"},
       {2.0: 2, 118.0: 1, 120.0: 1, -1.0: 1, None: 1}, "fare bins (2 wide, cap 120)")
    eq({k[1]: v for k, v in got.items() if k[0] == "minutes"}, {5.0: 6}, "minutes bins")


@test
def missing_values_per_column(ctx):
    rows = [s("yellow", "2025-01", None, 236, 1.0, 5.0, None, pay=1, fee=0.75),
            s("uber", "2025-01", 161, None, None, 5.0, 10.0, fee=None)]
    got = {r["service"]: r for r in rc.missing(ctx.spark, ctx.sql, trips_df(ctx, rows)).collect()}
    y, u = got["yellow"], got["uber"]
    eq((y["trips"], y["pu_zone_missing"], y["fare_missing"], y["payment_type_missing"], y["cbd_fee_missing"]),
       (1, 1, 1, 0, 0), "yellow")
    eq((u["do_zone_missing"], u["miles_missing"], u["payment_type_missing"], u["cbd_fee_missing"]), (1, 1, 1, 1), "uber")


@test
def yellow_payment_groups_and_request_sources(ctx):
    root = raw_root(ctx)
    yraw = rc.yellow_raw(ctx.spark, ctx.sql, root, ["2025-03", "2026-06"])
    eq(yraw.count(), len(RAW_JUN) + len(RAW_MAR), "raw records read")
    rows = rc.yellow_payment(ctx.spark, ctx.sql, yraw, zones_of(ctx)).collect()
    eq(sum(r["records"] for r in rows), len(RAW_JUN) + len(RAW_MAR), "every record in one group")
    jun = {r["request_from"]: (r["grp"], r["payment_type"], r["fare_sign"]) for r in rows if r["file_month"] == "2026-06"}
    eq(jun, {"Uber (HV0003)": ("toll-zone trips", 1, "positive"), "Lyft (HV0005)": ("toll-zone trips", 1, "positive"),
             "own app": ("other trips", 0, "negative"), "blank": ("other trips", 1, "positive"),
             "e-hail company": ("other trips", 1, "positive"), "other: ZZ": ("other trips", 1, "positive")},
       "June groups")
    mar = [r for r in rows if r["file_month"] == "2025-03"]
    eq({r["request_from"] for r in mar}, {"not in file"}, "older file: no request source")
    flex = {r["other_rules_ok"]: r["records"] for r in mar if r["payment_type"] == 0}
    eq(flex, {True: 1, False: 1}, "Flex Fare: one passes the other rules, one has 0 minutes")
    eq({r["grp"] for r in mar if r["payment_type"] == 0}, {"toll-zone trips"}, "230 is inside the toll zone")
    # valid yellow trips under the new fare rule, from this table: 2 positive fares + 1 Flex Fare in March
    valid = sum(r["records"] for r in mar if r["other_rules_ok"]
                and (r["fare_sign"] in ("positive", "zero") or (r["payment_type"] == 0 and r["fare_sign"] == "negative")))
    eq(valid, 3, "valid March records: the trip, the vendor-1 trip, one Flex Fare")


@test
def twins_find_reversals_only(ctx):
    yraw = rc.yellow_raw(ctx.spark, ctx.sql, raw_root(ctx), ["2025-03"])
    got = {r["payment_type"]: (r["negative_records"], r["with_positive_twin"])
           for r in rc.yellow_twins(ctx.spark, ctx.sql, yraw).collect()}
    eq(got, {2: (1, 1), 4: (1, 0), 0: (2, 0), 3: (1, 0)}, "negative records and twins by payment type")


@test
def ask_it_twice_counts_valid_toll_zone_trips_by_year(ctx):
    rows = [s("uber", "2024-03", 161, 236, 1.0, 5.0, 10.0),                   # toll zone (starts inside)
            s("uber", "2024-03", 236, 230, 1.0, 5.0, 10.0),                   # toll zone (ends inside)
            s("uber", "2024-03", 236, 1, 1.0, 5.0, 10.0),                     # other
            s("uber", "2024-03", 161, 236, 1.0, 5.0, 10.0, valid=False),      # invalid: left out
            s("uber", "2025-03", 161, 236, 1.0, 5.0, 10.0),
            s("uber", "2023-03", 161, 236, 1.0, 5.0, 10.0),                   # outside the years
            s("lyft", "2024-03", 161, 236, 1.0, 5.0, 10.0), s("lyft", "2025-03", 236, 1, 1.0, 5.0, 10.0),
            s("yellow", "2024-03", 161, 236, 1.0, 5.0, 10.0), s("yellow", "2025-03", 161, 236, 1.0, 5.0, -4.0, pay=0),
            s("other_hv", "2024-03", 161, 236, 1.0, 5.0, 10.0)]               # not Uber, Lyft or yellow
    got = {(r["service"], r["year"]): (r["valid_trips"], r["toll_trips"])
           for r in rc.ask_it_twice(ctx.spark, ctx.sql, trips_df(ctx, rows), zones_of(ctx)).collect()}
    eq(got, {("uber", 2024): (3, 2), ("uber", 2025): (1, 1), ("lyft", 2024): (1, 1), ("lyft", 2025): (1, 0),
             ("yellow", 2024): (1, 1), ("yellow", 2025): (1, 1)}, "valid and toll-zone trips")


@test
def whole_job_runs_and_fails_on_a_bad_count(ctx):
    root = raw_root(ctx)
    out, ref = f"{ctx.tmp}/checks_out", f"{ctx.tmp}/checks_ref"
    silver = [s("yellow", "2025-03", 161, 236, 1.0, 5.0, 10.0, pay=1)] * len(RAW_MAR) \
        + [s("yellow", "2026-06", 161, 236, 1.0, 5.0, 10.0, pay=1)] * len(RAW_JUN) \
        + [s(sv, m, 161, 236, 1.0, 5.0, 10.0) for sv in ("uber", "lyft") for m in ("2024-03", "2025-03")]
    trips_df(ctx, silver).write.mode("overwrite").partitionBy("service", "file_month").parquet(f"{out}/silver/trips")
    for name in ("taxi_zone_lookup.csv", "toll_zone_list.csv"):
        bt.read_csv(ctx.spark, f"{ctx.ref}/{name}").coalesce(1).write.mode("overwrite") \
            .option("header", True).csv(f"{ref}/{name}")
    yellow_24 = s("yellow", "2024-03", 161, 236, 1.0, 5.0, 10.0, pay=1)
    trips_df(ctx, [yellow_24]).write.mode("append").partitionBy("service", "file_month").parquet(f"{out}/silver/trips")

    def footer(mar_yellow):
        ctx.spark.createDataFrame([("2024-03", "2", "1"), ("2025-03", "2", mar_yellow), ("2026-06", "0", str(len(RAW_JUN)))],
                                  ["month", "uber_lyft_all_hv", "yellow"]).coalesce(1).write.mode("overwrite") \
            .option("header", True).csv(f"{ref}/monthly_trip_counts.csv")

    def job():
        rc.main(["--raw", root, "--ref", ref, "--sql", ctx.sql_dir, "--out", out, "--first", "2025-03", "--last", "2025-03"])

    footer(str(len(RAW_MAR)))
    job()
    ask = ctx.spark.read.option("header", True).csv(f"{out}/checks/ask_it_twice").count()
    eq(ask, 6, "ask it twice written: 3 services x 2 years")
    footer(str(len(RAW_MAR) + 1))
    try:
        job()
    except SystemExit as e:
        eq(e.code, 1, "exit code on a failed check")
    else:
        raise AssertionError("the job should exit 1 when the yellow records != the footer count")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--sql", required=True)
    p.add_argument("--ref", required=True)
    p.add_argument("--tmp", default="/tmp/ws_unit_tests_checks")
    a = p.parse_args()
    spark = bt.spark_session("who-switched-unit-tests-checks")
    spark.sparkContext.setLogLevel("WARN")
    ctx = Ctx(spark, bt.load_sql(spark, a.sql), a.sql, a.ref.rstrip("/"), a.tmp.rstrip("/"))
    failed = []
    for fn in TESTS:
        try:
            fn(ctx)
            print(f"PASS  {fn.__name__}", flush=True)
        except Exception:
            failed.append(fn.__name__)
            print(f"FAIL  {fn.__name__}", flush=True)
            traceback.print_exc()
    print(f"\n{len(TESTS) - len(failed)} of {len(TESTS)} tests passed" + (f"; failed: {failed}" if failed else ""))
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
