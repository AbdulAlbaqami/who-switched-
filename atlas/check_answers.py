"""Ask it twice in MQL, and the reference answers for the MCP demo (steps 10-11, D-012, D-046).

Each query is written twice: an aggregation pipeline in atlas/mql/<name>.json, run in Atlas as the read-only
user (the same user Claude uses over MCP), and a DuckDB twin in atlas/sql/<name>.sql over gold zone_month in
the bucket. The two must agree. Ask it twice must also equal the Spark SQL count over silver, trip by trip
(spark/sql/15_ask_it_twice.sql -> checks/ask_it_twice), and is compared with the published figures
(MTA via the TLC's February 2026 report; see the README).

  ask_it_twice   toll-zone trips per service and Uber + Lyft, 2025 vs. 2024            (demo questions 1-2)
  zones_lost     zones outside the toll zone with the largest fall in Uber + Lyft trips into it (question 3)
  fees_2025      congestion fees charged in 2025 per service, and each one's share      (question 4)

Writes outputs/atlas_answers.csv (every value, MQL vs. DuckDB), outputs/ask_it_twice_3ways.csv and
outputs/ask_it_twice_variants.csv (the same count under other definitions: the gap to the TLC); prints
the query plan of ask it twice in Atlas (the month index: performance note). Exit 1 if a check fails.

Run from repo/ (gcloud logged in, .env filled in):  .venv/bin/python atlas/check_answers.py
"""
import sys
import time

import pandas as pd
from pymongo.errors import OperationFailure

from common import REPO, bucket, duckdb_on_bucket, mongo_db, mql_file, sql_file

# name -> (key columns, float columns and their tolerance)
QUERIES = {
    "ask_it_twice": (["services"], {"change": 1e-12}),
    "zones_lost": (["zone_id"], {"uber_lyft_change": 1e-12, "yellow_change": 1e-12}),
    "fees_2025": (["service"], {"fees": 0.01, "share_of_fees": 1e-12}),
}
PUBLISHED = {"uber + lyft": -0.045, "yellow": 0.17}  # MTA, average daily trips, Jan-Sep 2025 vs. 2024 (TLC Feb 2026 report)


def find_all(node, key):
    """Every value of `key` anywhere in a nested explain document."""
    if isinstance(node, dict):
        for k, v in node.items():
            if k == key:
                yield v
            yield from find_all(v, key)
    elif isinstance(node, list):
        for v in node:
            yield from find_all(v, key)


def main():
    con = duckdb_on_bucket()
    db = mongo_db(readonly=True)
    problems, long_rows, answers = [], [], {}

    def check(name, ok, detail=""):
        print(f"{'PASS' if ok else 'FAIL'}  {name}" + (f"  [{detail}]" if detail else ""), flush=True)
        if not ok:
            problems.append(name)

    for name, (keys, floats) in QUERIES.items():
        t = time.time()
        mql = pd.DataFrame(list(db.zone_month.aggregate(mql_file(f"{name}.json"))))
        t_mql = time.time() - t
        duck = con.execute(sql_file(f"{name}.sql")).df()
        m = duck.merge(mql, on=keys, how="outer", suffixes=("_duckdb", "_mql"), indicator=True)
        ok_all = bool((m["_merge"] == "both").all()) and len(m) == len(duck) == len(mql)
        for col in [c for c in duck.columns if c not in keys]:
            a, b = m[f"{col}_duckdb"], m[f"{col}_mql"]
            if col in floats:
                same = ((a - b).abs() < floats[col]) | (a.isna() & b.isna())
            elif not pd.api.types.is_numeric_dtype(a):
                same = a.astype(str) == b.astype(str)
            else:
                same = a.astype("Int64") == b.astype("Int64")
            ok_all &= bool(same.all())
            for k, x, y, s in zip(m[keys[0]], a, b, same):
                long_rows.append((name, k, col, x, y, bool(s)))
        check(f"{name}: MQL in Atlas = DuckDB over gold", ok_all, f"{len(mql)} rows, MQL {t_mql:.2f} s")
        answers[name] = mql
        print(mql.to_string(index=False), "\n", flush=True)

    pd.DataFrame(long_rows, columns=["query", "key", "column", "duckdb", "mql", "ok"]).to_csv(
        REPO / "outputs" / "atlas_answers.csv", index=False)

    # Ask it twice: the Spark SQL count over silver, trip by trip (step 10's checks job).
    spark = con.execute(f"""
        SELECT CASE WHEN service = 'yellow' THEN 'yellow' ELSE 'uber + lyft' END AS services,
               sum(toll_trips) FILTER (WHERE year = 2024) AS spark_2024,
               sum(toll_trips) FILTER (WHERE year = 2025) AS spark_2025
        FROM read_csv('{bucket()}/checks/ask_it_twice/*.csv', header = true)
        WHERE service IN ('uber', 'lyft', 'yellow')
        GROUP BY 1 ORDER BY 1""").df()
    duck_ask = con.execute(sql_file("ask_it_twice.sql")).df()
    three = (spark.merge(answers["ask_it_twice"].rename(columns={"trips_2024": "mql_2024", "trips_2025": "mql_2025"}),
                         on="services")
             .merge(duck_ask[["services", "trips_2024", "trips_2025"]]
                    .rename(columns={"trips_2024": "duckdb_2024", "trips_2025": "duckdb_2025"}), on="services"))
    for c in ("spark_2024", "spark_2025", "duckdb_2024", "duckdb_2025"):
        three[c] = three[c].astype("int64")
    three["published_change"] = three.services.map(PUBLISHED)
    three = three[["services", "spark_2024", "spark_2025", "mql_2024", "mql_2025", "duckdb_2024", "duckdb_2025",
                   "change", "published_change"]]
    three.to_csv(REPO / "outputs" / "ask_it_twice_3ways.csv", index=False)
    print(three.to_string(index=False), "\n")
    agree = all((three[f"spark_{y}"].astype("int64") == three[f"{w}_{y}"].astype("int64")).all()
                for y in (2024, 2025) for w in ("mql", "duckdb"))
    check("ask it twice: Spark SQL over silver = MQL in Atlas = DuckDB over gold, 2024 and 2025",
          agree and len(three) == 2, "uber + lyft and yellow")

    # The gap to the TLC: the same count under other definitions, from gold zone_day (a separate table).
    variants = con.execute(sql_file("ask_it_twice_variants.sql")).df()
    variants.to_csv(REPO / "outputs" / "ask_it_twice_variants.csv", index=False)
    print(variants.to_string(index=False), "\n")
    ours = variants[variants.variant.str.startswith("A")].set_index("services")
    check("ask it twice from zone_day (variant A) = the zone_month count, 2024 and 2025",
          all(int(ours.loc[s, f"trips_{y}"]) == int(three.set_index("services").loc[s, f"mql_{y}"])
              for s in ("uber + lyft", "yellow") for y in (2024, 2025)))

    # Performance note: how Atlas runs ask it twice (index on month: only 2024-2025 documents are read).
    plan = db.command({"explain": {"aggregate": "zone_month", "pipeline": mql_file("ask_it_twice.json"),
                                   "cursor": {}}, "verbosity": "executionStats"})
    indexes = sorted(set(find_all(plan, "indexName")))
    docs = max(find_all(plan, "totalDocsExamined"), default=None)
    keys_ex = max(find_all(plan, "totalKeysExamined"), default=None)
    ms = max(find_all(plan, "executionTimeMillis"), default=None)
    print(f"ask it twice in Atlas: index used {indexes}, keys examined {keys_ex}, documents examined {docs} "
          f"of {db.zone_month.estimated_document_count():,}, {ms} ms")
    check("ask it twice in Atlas reads through the month index (only the 24 months it needs)",
          "month_1" in indexes and docs == 24 * 261, f"{docs} documents")

    # The demo's user cannot change anything.
    try:
        db.zone_month.insert_one({"_id": "write-test"})
        refused = False
    except OperationFailure:
        refused = True
    check("the read-only user (the one Claude uses) cannot write", refused)

    if problems:
        print("\nCHECKS FAILED: " + "; ".join(problems))
        sys.exit(1)
    print("\nALL CHECKS PASSED")


if __name__ == "__main__":
    main()
