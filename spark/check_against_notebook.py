"""Validate the Spark od_day against the Phase 1 notebook's od_day, an independent build in DuckDB.

The notebook built od_day for Jan-Mar 2024 and 2025 from the same raw files with its own SQL
(notebooks/01_eda.ipynb, kept in data/od_day.duckdb). Two different engines and two different code
paths should give the same table. This compares them row by row on the 5-column key and every
column both tables have. Counts must match exactly; fare and fee sums to within 1e-6 (float addition
order differs between engines).

Usage (from repo/, after copying the Spark od_day for the month into data/):
  gcloud storage cp -r gs://BUCKET/test/gold/od_day/file_month=2025-01 data/spark_od_day/
  .venv/bin/python spark/check_against_notebook.py data/spark_od_day 2025-01
Exits 1 if anything differs.
"""
import sys
from pathlib import Path

import duckdb

KEY = ["service", "file_month", "pickup_date", "pu_zone", "do_zone"]
SUMS = {"fare_sum", "fee_sum"}


def main(spark_dir, month, notebook_db="data/od_day.duckdb"):
    con = duckdb.connect()
    con.execute(f"ATTACH '{notebook_db}' AS nb (READ_ONLY)")
    con.execute(f"""CREATE VIEW spark AS SELECT * FROM read_parquet('{Path(spark_dir)}/**/*.parquet',
                    hive_partitioning = true, hive_types = {{'file_month': VARCHAR}})
                    WHERE file_month = '{month}'""")
    con.execute(f"CREATE VIEW notebook AS SELECT * FROM nb.od_day WHERE file_month = '{month}'")

    spark_cols = [r[0] for r in con.execute("DESCRIBE spark").fetchall()]
    nb_cols = [r[0] for r in con.execute("DESCRIBE notebook").fetchall()]
    common = [c for c in nb_cols if c in spark_cols and c not in KEY]
    only_nb = [c for c in nb_cols if c not in spark_cols]
    print(f"month {month}; columns compared: {len(common)}; notebook columns missing in Spark: {only_nb or 'none'}")

    per_service = con.execute("""
        SELECT service, sum(n_spark) AS rows_spark, sum(n_nb) AS rows_notebook,
               sum(t_spark)::BIGINT AS trips_spark, sum(t_nb)::BIGINT AS trips_notebook
        FROM (SELECT service, count(*) AS n_spark, sum(trips) AS t_spark, 0 AS n_nb, 0 AS t_nb FROM spark GROUP BY 1
              UNION ALL
              SELECT service, 0, 0, count(*), sum(trips) FROM notebook GROUP BY 1)
        GROUP BY 1 ORDER BY 1""").fetchall()
    print("service   rows_spark  rows_notebook   trips_spark  trips_notebook")
    for s, rs, rn, ts, tn in per_service:
        print(f"{s:8} {rs:11,} {rn:14,} {ts:13,} {tn:15,}")

    on = " AND ".join(f"s.{k} IS NOT DISTINCT FROM n.{k}" for k in KEY)
    only = con.execute(f"""
        SELECT count(*) FILTER (WHERE n.service IS NULL), count(*) FILTER (WHERE s.service IS NULL)
        FROM spark s FULL OUTER JOIN notebook n ON {on}""").fetchone()
    print(f"rows only in Spark: {only[0]:,}; rows only in the notebook: {only[1]:,}")

    diffs = []
    for c in common:
        cond = (f"abs(coalesce(s.{c}, 0) - coalesce(n.{c}, 0)) > 1e-6 OR (s.{c} IS NULL) <> (n.{c} IS NULL)"
                if c in SUMS else f"s.{c} IS DISTINCT FROM n.{c}")
        bad = con.execute(f"SELECT count(*) FROM spark s JOIN notebook n ON {on} WHERE {cond}").fetchone()[0]
        if bad:
            diffs.append((c, bad))
    print("columns with differing rows: " + (", ".join(f"{c} ({n:,})" for c, n in diffs) if diffs else "none"))

    ok = only == (0, 0) and not diffs and all(rs == rn and ts == tn for _, rs, rn, ts, tn in per_service)
    print("RESULT: " + ("MATCH, row for row" if ok else "DIFFERENT"))
    return 0 if ok else 1


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    sys.exit(main(sys.argv[1], sys.argv[2]))
