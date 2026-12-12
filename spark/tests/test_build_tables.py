"""Unit tests for spark/build_tables.py and spark/sql/: hand-made trips, answers worked out by hand.

Runs on the Dataproc cluster, where Spark is (the laptop has no Java):   spark/submit.sh test
Each test writes a few raw-looking Parquet files (or builds a small table), runs the real SQL files
through build_tables.py, and compares the result with the expected answer. Prints PASS or FAIL per
test; exits 1 if any test fails (D-031).
"""
import argparse
import datetime as dt
import sys
import traceback

from pyspark.sql.types import (DateType, DoubleType, IntegerType, LongType, StringType, StructField,
                               StructType, TimestampNTZType, TimestampType)

import build_tables as bt

TESTS = []
RULES = ("zone", "date", "miles", "minutes", "fare")


def test(fn):
    TESTS.append(fn)
    return fn


def eq(got, want, what):
    if got != want:
        raise AssertionError(f"{what}: got {got!r}, want {want!r}")


def close(got, want, what, tol=1e-9):
    if got is None or abs(got - want) > tol:
        raise AssertionError(f"{what}: got {got!r}, want {want!r}")


def T(s):
    return dt.datetime.fromisoformat(s) if s else None


class Ctx:
    def __init__(self, spark, sql, sql_dir, ref, tmp):
        self.spark, self.sql, self.sql_dir, self.ref, self.tmp = spark, sql, sql_dir, ref, tmp


# ---------- hand-made raw files, shaped like the TLC's ----------

def yellow_schema(zone_type, with_fee=True):
    f = [StructField("VendorID", IntegerType()),
         StructField("tpep_pickup_datetime", TimestampNTZType()),   # like the TLC: no time zone
         StructField("tpep_dropoff_datetime", TimestampNTZType()),
         StructField("PULocationID", zone_type), StructField("DOLocationID", zone_type),
         StructField("trip_distance", DoubleType()), StructField("fare_amount", DoubleType()),
         StructField("payment_type", LongType())]
    if with_fee:
        f.append(StructField("cbd_congestion_fee", DoubleType()))
    return StructType(f)


def fhvhv_schema(zone_type):
    return StructType([StructField("hvfhs_license_num", StringType()),
                       StructField("pickup_datetime", TimestampNTZType()),
                       StructField("dropoff_datetime", TimestampNTZType()),
                       StructField("PULocationID", zone_type), StructField("DOLocationID", zone_type),
                       StructField("trip_miles", DoubleType()), StructField("trip_time", LongType()),
                       StructField("base_passenger_fare", DoubleType()),
                       StructField("cbd_congestion_fee", DoubleType())])


def y(pu, do, pu_zone, do_zone, miles, fare, *fee, pay=1):
    """A yellow trip; pay = payment_type (1 = credit card, 0 = Flex Fare trip, 2 = cash, 4 = dispute)."""
    return (1, T(pu), T(do), pu_zone, do_zone, miles, fare, pay) + fee


def h(lic, pu, do, pu_zone, do_zone, miles, secs, fare, fee):
    return (lic, T(pu), T(do), pu_zone, do_zone, miles, secs, fare, fee)


# Yellow, Jan 2025, INT zones, with the toll column. Each row breaks at most one rule.
YELLOW_JAN = {   # pickup -> (row, rules it should fail)
    "2025-01-10 08:00:00": (y("2025-01-10 08:00:00", "2025-01-10 08:20:00", 161, 236, 2.0, 15.0, 0.75), set()),
    "2025-01-31 23:30:00": (y("2025-01-31 23:30:00", "2025-01-31 23:50:00", 230, 48, 1.0, 10.0, 0.75), set()),
    "2025-01-11 09:00:00": (y("2025-01-11 09:00:00", "2025-01-11 09:10:00", 264, 236, 1.0, 10.0, 0.0), {"zone"}),
    "2025-01-11 09:01:00": (y("2025-01-11 09:01:00", "2025-01-11 09:11:00", 161, 265, 1.0, 10.0, 0.75), {"zone"}),
    "2025-01-11 09:02:00": (y("2025-01-11 09:02:00", "2025-01-11 09:12:00", None, 236, 1.0, 10.0, 0.0), {"zone"}),
    "2024-12-31 23:59:00": (y("2024-12-31 23:59:00", "2025-01-01 00:09:00", 161, 236, 1.0, 10.0, None), {"date"}),
    "2025-01-11 09:03:00": (y("2025-01-11 09:03:00", "2025-01-11 09:13:00", 161, 236, 0.0, 10.0, 0.75), {"miles"}),
    "2025-01-11 09:04:00": (y("2025-01-11 09:04:00", "2025-01-11 11:04:00", 161, 236, 150.0, 300.0, 0.75), {"miles"}),
    "2025-01-11 09:05:00": (y("2025-01-11 09:05:00", "2025-01-11 09:05:00", 161, 236, 1.0, 10.0, 0.75), {"minutes"}),
    "2025-01-11 09:06:00": (y("2025-01-11 09:06:00", "2025-01-11 12:26:00", 161, 236, 20.0, 80.0, 0.75), {"minutes"}),
    "2025-01-11 09:07:00": (y("2025-01-11 09:07:00", "2025-01-11 09:17:00", 161, 236, 1.0, -5.0, 0.75), {"fare"}),
    "2025-01-11 09:08:00": (y("2025-01-11 09:08:00", "2025-01-11 09:18:00", 161, 236, 1.0, None, 0.75), {"fare"}),
    # Flex Fare trips (payment_type 0, D-045): a negative fare is a real trip; a missing fare still fails
    "2025-01-11 09:09:00": (y("2025-01-11 09:09:00", "2025-01-11 09:19:00", 161, 236, 1.0, -4.0, 0.75, pay=0), set()),
    "2025-01-11 09:10:00": (y("2025-01-11 09:10:00", "2025-01-11 09:20:00", 161, 236, 1.0, None, 0.75, pay=0), {"fare"}),
    # a cash refund (payment_type 2) and a dispute (4) with negative fares stay invalid
    "2025-01-11 09:11:00": (y("2025-01-11 09:11:00", "2025-01-11 09:21:00", 161, 236, 1.0, -10.0, -0.75, pay=2), {"fare"}),
    "2025-01-11 09:12:00": (y("2025-01-11 09:12:00", "2025-01-11 09:22:00", 161, 236, 1.0, -10.0, -0.75, pay=4), {"fare"}),
}
# Yellow, Jan 2024: BIGINT zones and no toll column (as in files before Jan 2025).
YELLOW_OLD = [y("2024-01-05 12:00:00", "2024-01-05 12:15:00", 100, 1, 3.0, 20.0)]
# Uber/Lyft, Jan 2025, BIGINT zones.
FHVHV_JAN = {
    "2025-01-12 10:00:00": (h("HV0003", "2025-01-12 10:00:00", "2025-01-12 10:10:00", 236, 161, 2.5, 600, 12.0, 1.5), "uber"),
    "2025-01-12 10:01:00": (h("HV0005", "2025-01-12 10:01:00", "2025-01-12 10:11:00", 236, 161, 2.5, 600, 12.0, 1.5), "lyft"),
    "2025-01-12 10:02:00": (h("HV0004", "2025-01-12 10:02:00", "2025-01-12 10:12:00", 236, 161, 2.5, 600, 12.0, 1.5), "other_hv"),
    "2025-01-12 10:03:00": (h(None, "2025-01-12 10:03:00", "2025-01-12 10:13:00", 236, 161, 2.5, 600, 12.0, 1.5), "other_hv"),
}
# Yellow, Feb 2025: one od_day cell with known counts (161 -> 236) and one with a missing pickup zone.
YELLOW_FEB = [
    y("2025-02-03 08:00:00", "2025-02-03 08:10:00", 161, 236, 1.0, 10.0, 0.75),   # valid
    y("2025-02-03 09:00:00", "2025-02-03 09:10:00", 161, 236, 2.0, 20.0, 1.5),    # valid
    y("2025-02-03 10:00:00", "2025-02-03 10:10:00", 161, 236, 0.0, -5.0, 2.0),    # bad miles and fare
    y("2025-02-03 11:00:00", "2025-02-03 11:10:00", 161, 236, 1.0, 30.0, None),   # valid, toll missing
    y("2025-02-03 12:00:00", "2025-02-03 12:10:00", None, 236, 1.0, 10.0, 0.0),   # no pickup zone
    y("2025-02-03 13:00:00", "2025-02-03 13:10:00", None, 236, 1.0, 10.0, 0.0),   # no pickup zone
]
FHVHV_FEB = [h("HV0003", "2025-02-04 10:00:00", "2025-02-04 10:10:00", 236, 161, 2.5, 600, 12.0, 1.5),
             h("HV0005", "2025-02-04 11:00:00", "2025-02-04 11:10:00", 161, 1, 9.0, 1200, 30.0, 1.5)]


def write_raw(ctx, path, schema, rows):
    ctx.spark.createDataFrame(rows, schema).coalesce(1).write.mode("overwrite").parquet(path)
    return path


def silver_of(ctx, files):
    """files: list of (path, source, file_month) -> silver DataFrame, through the real SQL."""
    frames = [bt.read_raw_file(ctx.spark, ctx.sql, p, s, m) for p, s, m in files]
    cast = frames[0]
    for f in frames[1:]:
        cast = cast.unionByName(f)
    return bt.add_rules(ctx.spark, ctx.sql, cast)


def by_pickup(df):
    rows = df.selectExpr("date_format(pickup_ts, 'yyyy-MM-dd HH:mm:ss') AS k", "*").collect()
    return {r["k"]: r for r in rows}


def jan_files(ctx):
    return [(write_raw(ctx, f"{ctx.tmp}/raw_a", yellow_schema(IntegerType()), [r for r, _ in YELLOW_JAN.values()]),
             "yellow", "2025-01"),
            (write_raw(ctx, f"{ctx.tmp}/raw_b", yellow_schema(LongType(), with_fee=False), YELLOW_OLD),
             "yellow", "2024-01"),
            (write_raw(ctx, f"{ctx.tmp}/raw_c", fhvhv_schema(LongType()), [r for r, _ in FHVHV_JAN.values()]),
             "fhvhv", "2025-01")]


OD_SCHEMA = StructType([StructField("service", StringType()), StructField("file_month", StringType()),
                        StructField("pickup_date", DateType()), StructField("pu_zone", IntegerType()),
                        StructField("do_zone", IntegerType()), StructField("trips", LongType()),
                        StructField("valid_trips", LongType()), StructField("valid_flex_trips", LongType()),
                        StructField("fee_paid", LongType()),
                        StructField("valid_fee_paid", LongType()), StructField("valid_fare_sum", DoubleType()),
                        StructField("valid_fee_sum", DoubleType())])


def od(service, month, day, pu, do, trips, valid):
    return (service, month, dt.date.fromisoformat(day), pu, do, trips, valid, 0, 0, 0, 10.0 * valid, 0.0)


def zones_of(ctx):
    return bt.build_zones(ctx.spark, ctx.sql, bt.read_csv(ctx.spark, f"{ctx.ref}/taxi_zone_lookup.csv"),
                          bt.read_csv(ctx.spark, f"{ctx.ref}/toll_zone_list.csv"))


# ---------- tests ----------

@test
def month_range_lists_months_and_refuses_bad_input(ctx):
    eq(bt.month_range("2024-11", "2025-02"), ["2024-11", "2024-12", "2025-01", "2025-02"], "range")
    eq(bt.month_range("2025-01", "2025-01"), ["2025-01"], "one month")
    for bad in (("2025-13", "2025-13"), ("2025-02", "2025-01"), ("25-01", "25-01")):
        try:
            bt.month_range(*bad)
        except ValueError:
            continue
        raise AssertionError(f"month_range{bad} should refuse")


@test
def schema_drift_cast_to_one_schema(ctx):
    silver = silver_of(ctx, jan_files(ctx))   # INT zones + BIGINT zones + a file with no toll column
    types = {f.name: type(f.dataType) for f in silver.schema.fields}
    for col, want in (("pu_zone", IntegerType), ("do_zone", IntegerType), ("miles", DoubleType),
                      ("minutes", DoubleType), ("fare", DoubleType), ("cbd_fee", DoubleType),
                      ("pickup_ts", TimestampType), ("pickup_date", DateType), ("payment_type", IntegerType)):
        eq(types[col], want, f"type of {col}")
    eq(silver.count(), len(YELLOW_JAN) + len(YELLOW_OLD) + len(FHVHV_JAN), "rows (nothing dropped)")
    old = by_pickup(silver)["2024-01-05 12:00:00"]
    eq(old["cbd_fee"], None, "toll for a file without the column")
    eq((old["pu_zone"], old["do_zone"], old["file_month"]), (100, 1, "2024-01"), "BIGINT zones and month")
    eq(by_pickup(silver)["2025-01-12 10:00:00"]["payment_type"], None, "Uber/Lyft trips have no payment type")
    eq(by_pickup(silver)["2025-01-11 09:09:00"]["payment_type"], 0, "yellow payment type kept")


@test
def each_rule_catches_its_own_problem(ctx):
    rows = by_pickup(silver_of(ctx, jan_files(ctx)[:1]))
    eq(len(rows), len(YELLOW_JAN), "rows")
    for k, (_, want_fail) in YELLOW_JAN.items():
        got_fail = {r for r in RULES if not rows[k][f"ok_{r}"]}
        eq(got_fail, want_fail, f"rules failed by trip at {k}")
        eq(rows[k]["is_valid"], not want_fail, f"is_valid for trip at {k}")


@test
def times_stay_as_written_and_minutes_are_right(ctx):
    rows = by_pickup(silver_of(ctx, jan_files(ctx)))
    night = rows["2025-01-31 23:30:00"]   # a time-zone shift would move it to 18:30 or to Feb 1
    eq((str(night["pickup_date"]), night["pickup_hour"]), ("2025-01-31", 23), "late-night trip date and hour")
    close(rows["2025-01-10 08:00:00"]["minutes"], 20.0, "yellow minutes from timestamps")
    close(rows["2025-01-12 10:00:00"]["minutes"], 10.0, "fhvhv minutes from trip_time seconds")
    close(rows["2024-01-05 12:00:00"]["minutes"], 15.0, "minutes in the old file")


@test
def licence_numbers_become_service_names(ctx):
    rows = by_pickup(silver_of(ctx, jan_files(ctx)[2:]))
    for k, (_, want) in FHVHV_JAN.items():
        eq(rows[k]["service"], want, f"service for trip at {k}")


@test
def od_day_counts_flags_and_sums(ctx):
    path = write_raw(ctx, f"{ctx.tmp}/raw_feb", yellow_schema(IntegerType()), YELLOW_FEB)
    rows = bt.build_od_day(ctx.spark, ctx.sql, silver_of(ctx, [(path, "yellow", "2025-02")])).collect()
    eq(len(rows), 2, "od_day rows (two cells)")
    cell = next(r for r in rows if r["pu_zone"] == 161)
    want = dict(trips=4, valid_trips=3, date_outside_file_month=0, miles_zero_or_missing=1, miles_over_100=0,
                minutes_zero_or_neg=0, minutes_over_180=0, fare_negative=1, fare_missing=0, fee_missing=1,
                fee_paid=3, fee_075=1, fee_150=1, fee_other_value=1, valid_fee_paid=2)
    for col, v in want.items():
        eq(cell[col], v, f"161->236 {col}")
    for col, v in dict(fare_sum=55.0, fee_sum=4.25, valid_fare_sum=60.0, valid_fee_sum=2.25).items():
        close(cell[col], v, f"161->236 {col}")
    nulls = next(r for r in rows if r["pu_zone"] is None)
    eq((nulls["trips"], nulls["valid_trips"], nulls["fee_paid"]), (2, 0, 0), "missing pickup zone kept as one cell")


@test
def zones_get_the_right_toll_group(ctx):
    zones = zones_of(ctx)
    groups = {r["toll_group"]: r["n"] for r in zones.groupBy("toll_group").count().withColumnRenamed("count", "n").collect()}
    eq(groups, {"inside": 38, "border": 6, "outside": 219, "unknown": 2}, "zones per group")
    g = {r["zone_id"]: r["toll_group"] for r in zones.collect()}
    for zone, want in ((230, "inside"), (161, "inside"), (236, "outside"), (43, "border"), (237, "border"),
                       (1, "outside"), (264, "unknown"), (265, "unknown")):
        eq(g[zone], want, f"group of zone {zone}")


@test
def zone_day_groups_dropoffs(ctx):
    rows_in = [od("yellow", "2025-01", "2025-01-10", 236, 230, 5, 4), od("yellow", "2025-01", "2025-01-10", 236, 161, 1, 1),
               od("yellow", "2025-01", "2025-01-10", 236, 43, 2, 2), od("yellow", "2025-01", "2025-01-10", 236, 1, 3, 3),
               od("yellow", "2025-01", "2025-01-10", 236, 264, 1, 0), od("yellow", "2025-01", "2025-01-10", 236, 999, 1, 0),
               od("yellow", "2025-01", "2025-01-10", 236, None, 1, 0), od("yellow", "2025-01", "2025-01-10", None, 230, 2, 0)]
    od_day = ctx.spark.createDataFrame(rows_in, OD_SCHEMA)
    got = {(r["pu_zone"], r["pu_group"], r["do_group"]): (r["trips"], r["valid_trips"])
           for r in bt.build_zone_day(ctx.spark, ctx.sql, od_day, zones_of(ctx)).collect()}
    eq(got, {(236, "outside", "inside"): (6, 5), (236, "outside", "border"): (2, 2),
             (236, "outside", "outside"): (3, 3), (236, "outside", "unknown"): (3, 0),
             (None, "unknown", "inside"): (2, 0)}, "zone_day rows")


@test
def zone_month_toll_trips_and_same_month_last_year(ctx):
    rows_in = [od("uber", "2024-01", "2024-01-15", 236, 230, 4, 4), od("uber", "2024-01", "2024-01-15", 236, 1, 7, 6),
               od("uber", "2025-01", "2025-01-15", 236, 230, 3, 3), od("uber", "2025-01", "2025-01-15", 236, 1, 9, 9),
               od("uber", "2025-02", "2025-02-15", 236, 1, 7, 7), od("lyft", "2025-01", "2025-01-15", 230, 1, 5, 5),
               od("uber", "2025-01", "2025-01-15", 264, 230, 2, 0)]
    docs = bt.build_zone_month(ctx.spark, ctx.sql, ctx.spark.createDataFrame(rows_in, OD_SCHEMA), zones_of(ctx)).collect()
    got = {(d["zone_id"], d["month"]): d for d in docs}
    eq(sorted(got), [(230, "2025-01"), (236, "2024-01"), (236, "2025-01"), (236, "2025-02")], "documents (no zone 264)")

    def u(zone, month, service="uber"):
        s = got[(zone, month)]["services"][service]
        return (s["valid_trips"], s["toll_trips"], s["valid_trips_last_year"], s["toll_trips_last_year"], s["all_trips"])

    eq(u(236, "2024-01"), (10, 4, None, None, 11), "236 Jan 2024 (no year before)")
    eq(u(236, "2025-01"), (12, 3, 10, 4, 12), "236 Jan 2025 vs. Jan 2024")
    eq(u(236, "2025-02"), (7, 0, None, None, 7), "236 Feb 2025 (no Feb 2024: NULL, not another month)")
    eq(u(230, "2025-01", "lyft"), (5, 5, None, None, 5), "230 Jan 2025: starts inside, so a toll trip")
    eq(sorted(got[(236, "2025-01")]["services"].keys()), ["uber"], "services in 236 Jan 2025")
    d = got[(230, "2025-01")]
    eq((d["zone_name"], d["borough"], d["toll_group"]), ("Times Sq/Theatre District", "Manhattan", "inside"), "zone fields")


@test
def flex_fare_trips_counted_through_the_layers(ctx):
    rows = [y("2025-03-03 08:00:00", "2025-03-03 08:10:00", 161, 236, 1.0, -4.0, 0.75, pay=0),   # valid flex
            y("2025-03-03 09:00:00", "2025-03-03 09:10:00", 161, 236, 1.0, 12.0, 0.75, pay=0),   # valid flex
            y("2025-03-03 10:00:00", "2025-03-03 10:10:00", 161, 236, 1.0, 12.0, 0.75, pay=1),   # valid, card
            y("2025-03-03 11:00:00", "2025-03-03 11:00:00", 161, 236, 1.0, 12.0, 0.75, pay=0),   # flex, 0 minutes
            y("2025-03-03 12:00:00", "2025-03-03 12:10:00", 161, 236, 1.0, -12.0, -0.75, pay=2)] # refund
    path = write_raw(ctx, f"{ctx.tmp}/raw_mar", yellow_schema(IntegerType()), rows)
    trips = silver_of(ctx, [(path, "yellow", "2025-03")])
    od_day = bt.build_od_day(ctx.spark, ctx.sql, trips)
    cell = od_day.collect()
    eq(len(cell), 1, "one od_day cell")
    eq((cell[0]["trips"], cell[0]["valid_trips"], cell[0]["valid_flex_trips"]), (5, 3, 2), "trips, valid, valid flex")
    zones = zones_of(ctx)
    zone_day = bt.build_zone_day(ctx.spark, ctx.sql, od_day, zones)
    eq(zone_day.groupBy().sum("valid_flex_trips").collect()[0][0], 2, "zone_day valid flex")
    zone_month = bt.build_zone_month(ctx.spark, ctx.sql, od_day, zones)
    ok = bt.check_layers(ctx.spark, ctx.sql, trips, od_day, zone_day, zone_month).collect()
    eq([r["ok"] for r in ok], [True], "layer check passes")
    no_flex = zone_day.withColumn("valid_flex_trips", zone_day.valid_flex_trips - 1)
    bad = bt.check_layers(ctx.spark, ctx.sql, trips, od_day, no_flex, zone_month).collect()
    eq([r["ok"] for r in bad], [False], "a lost flex trip in zone_day is caught")


def footer_df(ctx, rows):
    return ctx.spark.createDataFrame(rows, ["month", "uber_lyft_all_hv", "yellow"])   # strings, like the CSV


@test
def check_trips_in_catches_a_wrong_count(ctx):
    files = jan_files(ctx)
    trips = silver_of(ctx, [files[0], files[2]])   # yellow Jan 2025 and fhvhv Jan 2025
    ny, nf = str(len(YELLOW_JAN)), str(len(FHVHV_JAN))
    good = {(r["source"], r["file_month"]): r["ok"]
            for r in bt.check_trips_in(ctx.spark, ctx.sql, trips, footer_df(ctx, [("2025-01", nf, ny)])).collect()}
    eq(good, {("yellow", "2025-01"): True, ("fhvhv", "2025-01"): True}, "right footer counts")
    bad = {(r["source"], r["file_month"]): r["ok"]
           for r in bt.check_trips_in(ctx.spark, ctx.sql, trips, footer_df(ctx, [("2025-01", nf, str(len(YELLOW_JAN) + 1))])).collect()}
    eq(bad, {("yellow", "2025-01"): False, ("fhvhv", "2025-01"): True}, "yellow footer off by one")
    gone = {(r["source"], r["file_month"]): r["ok"]
            for r in bt.check_trips_in(ctx.spark, ctx.sql, trips, footer_df(ctx, [("2024-12", nf, ny)])).collect()}
    eq(gone, {("yellow", "2025-01"): False, ("fhvhv", "2025-01"): False}, "month missing from the footer counts")


@test
def check_layers_passes_when_consistent_and_catches_a_lost_trip(ctx):
    feb = write_raw(ctx, f"{ctx.tmp}/raw_feb2", yellow_schema(IntegerType()), YELLOW_FEB)
    files = jan_files(ctx) + [(feb, "yellow", "2025-02")]
    trips = silver_of(ctx, files)
    zones = zones_of(ctx)
    od_day = bt.build_od_day(ctx.spark, ctx.sql, trips)
    zone_day = bt.build_zone_day(ctx.spark, ctx.sql, od_day, zones)
    zone_month = bt.build_zone_month(ctx.spark, ctx.sql, od_day, zones)
    rows = bt.check_layers(ctx.spark, ctx.sql, trips, od_day, zone_day, zone_month).collect()
    eq({(r["service"], r["file_month"]) for r in rows},
       {("yellow", "2025-01"), ("yellow", "2024-01"), ("yellow", "2025-02"), ("uber", "2025-01"),
        ("lyft", "2025-01"), ("other_hv", "2025-01")}, "service-months checked")
    eq([r for r in rows if not r["ok"]], [], "rows that disagree")
    one_less = zone_day.filter("NOT (service = 'yellow' AND file_month = '2025-02' AND pu_zone IS NULL)")
    bad = {(r["service"], r["file_month"]): r["ok"]
           for r in bt.check_layers(ctx.spark, ctx.sql, trips, od_day, one_less, zone_month).collect()}
    eq(bad[("yellow", "2025-02")], False, "zone_day missing 2 trips is caught")
    eq(bad[("yellow", "2025-01")], True, "other months still pass")


@test
def whole_job_runs_adds_a_month_and_fails_on_a_bad_count(ctx):
    raw, ref, out = f"{ctx.tmp}/job/raw", f"{ctx.tmp}/job/ref", f"{ctx.tmp}/job/out"
    write_raw(ctx, f"{raw}/yellow/yellow_tripdata_2025-01.parquet", yellow_schema(IntegerType()),
              [r for r, _ in YELLOW_JAN.values()])
    write_raw(ctx, f"{raw}/fhvhv/fhvhv_tripdata_2025-01.parquet", fhvhv_schema(LongType()),
              [r for r, _ in FHVHV_JAN.values()])
    write_raw(ctx, f"{raw}/yellow/yellow_tripdata_2025-02.parquet", yellow_schema(IntegerType()), YELLOW_FEB)
    write_raw(ctx, f"{raw}/fhvhv/fhvhv_tripdata_2025-02.parquet", fhvhv_schema(LongType()), FHVHV_FEB)
    for name in ("taxi_zone_lookup.csv", "toll_zone_list.csv"):
        bt.read_csv(ctx.spark, f"{ctx.ref}/{name}").coalesce(1).write.mode("overwrite") \
            .option("header", True).csv(f"{ref}/{name}")

    def footer(yellow_jan):
        footer_df(ctx, [("2025-01", str(len(FHVHV_JAN)), yellow_jan),
                        ("2025-02", str(len(FHVHV_FEB)), str(len(YELLOW_FEB)))]).coalesce(1).write \
            .mode("overwrite").option("header", True).csv(f"{ref}/monthly_trip_counts.csv")

    def job(first, last):
        bt.main(["--raw", raw, "--ref", ref, "--sql", ctx.sql_dir, "--out", out, "--first", first, "--last", last])

    footer(str(len(YELLOW_JAN)))
    job("2025-01", "2025-01")
    job("2025-02", "2025-02")     # a new month: added, January kept
    job("2025-01", "2025-01")     # a rerun: January replaced, not doubled
    silver = ctx.spark.read.parquet(f"{out}/silver/trips")
    got = {r["file_month"]: r["count"] for r in silver.groupBy("file_month").count().collect()}
    eq(got, {"2025-01": len(YELLOW_JAN) + len(FHVHV_JAN), "2025-02": len(YELLOW_FEB) + len(FHVHV_FEB)},
       "silver rows per month after add + rerun")
    od_total = ctx.spark.read.parquet(f"{out}/gold/od_day").groupBy().sum("trips").collect()[0][0]
    eq(od_total, len(YELLOW_JAN) + len(FHVHV_JAN) + len(YELLOW_FEB) + len(FHVHV_FEB), "od_day trips cover both months")
    footer(str(len(YELLOW_JAN) + 1))   # now the yellow January count is wrong: the job must fail
    try:
        job("2025-01", "2025-01")
    except SystemExit as e:
        eq(e.code, 1, "exit code on a failed check")
    else:
        raise AssertionError("the job should exit 1 when trips in != footer count")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--sql", required=True)
    p.add_argument("--ref", required=True)
    p.add_argument("--tmp", default="/tmp/ws_unit_tests")
    a = p.parse_args()
    spark = bt.spark_session("who-switched-unit-tests")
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
