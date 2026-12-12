"""Load gold zone_month and the zones reference into MongoDB Atlas, then check Atlas against gold (step 10, D-046).

Serving layer: Claude reads these documents over the MongoDB MCP server (step 11). Atlas fits this access
pattern: about 15,000 small documents, each one pickup zone x month with every service's numbers inside,
read a few at a time or summed by a short aggregation pipeline. The trip-level and analysis tables stay in
Parquet (Spark, DuckDB).

  who_switched.zone_month   one document per pickup zone (1-263) x month; _id "<zone_id>-<month>";
                            fields exactly as gold (spark/sql/06_gold_zone_month.sql), each service a
                            subdocument: services.uber.valid_trips, services.yellow.toll_trips, ...
                            indexes: unique (zone_id, month); month
  who_switched.zones        one document per TLC zone (1-265); _id = zone_id; toll_group (atlas/sql/zones.sql)

How it loads: into zone_month_load / zones_load, indexes built there, then each is renamed over the live
collection in one step. A rerun (for example after a new month is added to gold, D-036) replaces the data at
once; readers never see a half-loaded collection.

Checks (exit 1 if any fails):
  - documents in Atlas = rows in gold
  - per month x service: documents, valid, toll, fee-paid and all trips equal exactly; fees to the cent
    (atlas/mql/load_check.json over Atlas vs. atlas/sql/load_check.sql over gold) -> outputs/atlas_load_check.csv
  - zones: 265 documents, 38 inside / 6 border / 219 outside / 2 unknown; each zone_month document's toll
    group = its zone's
  - both indexes exist

Run from repo/ with gcloud logged in and .env filled in (GCS_BUCKET, MONGODB_URI, MONGODB_DB):
  .venv/bin/python atlas/load_zone_month.py
"""
import sys
import time

import pandas as pd
from pymongo import ASCENDING

from common import REPO, duckdb_on_bucket, mongo_db, mql_file, sql_file

EXPECTED_GROUPS = {"inside": 38, "border": 6, "outside": 219, "unknown": 2}


def zone_month_docs(con):
    rows = con.execute(sql_file("zone_month.sql")).fetchall()
    return [{"_id": f"{zone_id}-{month}", "zone_id": zone_id, "zone_name": zone_name, "borough": borough,
             "toll_group": toll_group, "month": month,
             "services": {e["key"]: e["value"] for e in services}}
            for zone_id, zone_name, borough, toll_group, month, services in rows]


def zone_docs(con):
    rows = con.execute(sql_file("zones.sql")).fetchall()
    return [{"_id": zid, "zone_id": zid, "zone_name": name, "borough": boro, "service_zone": sz, "toll_group": grp}
            for zid, name, boro, sz, grp in rows]


def load(db, name, docs, indexes):
    """Insert into <name>_load, build the indexes, then rename it over <name>."""
    staging = db[f"{name}_load"]
    staging.drop()
    staging.insert_many(docs, ordered=False)
    for keys, unique in indexes:
        staging.create_index(keys, unique=unique)
    staging.rename(name, dropTarget=True)
    return db[name].count_documents({})


def main():
    t0 = time.time()
    con = duckdb_on_bucket()
    db = mongo_db(readonly=False)
    problems = []

    def check(name, ok, detail=""):
        print(f"{'PASS' if ok else 'FAIL'}  {name}" + (f"  [{detail}]" if detail else ""), flush=True)
        if not ok:
            problems.append(name)

    zm, zones = zone_month_docs(con), zone_docs(con)
    print(f"read from gold: {len(zm):,} zone_month rows, {len(zones)} zones ({time.time() - t0:.1f} s)", flush=True)

    t = time.time()
    n_zm = load(db, "zone_month", zm, [([("zone_id", ASCENDING), ("month", ASCENDING)], True),
                                       ([("month", ASCENDING)], False)])
    n_z = load(db, "zones", zones, [([("toll_group", ASCENDING)], False)])
    print(f"loaded into Atlas: zone_month {n_zm:,}, zones {n_z} ({time.time() - t:.1f} s)\n", flush=True)

    # 1. Document counts.
    check("zone_month: documents in Atlas = rows in gold", n_zm == len(zm), f"{n_zm:,} vs. {len(zm):,}")

    # 2. Per month x service, Atlas (MQL) vs. gold (DuckDB).
    atlas = pd.DataFrame(list(db.zone_month.aggregate(mql_file("load_check.json"))))
    gold = con.execute(sql_file("load_check.sql")).df()
    m = gold.merge(atlas, on=["month", "service"], how="outer", suffixes=("_gold", "_atlas"), indicator=True)
    counts = ["docs", "valid_trips", "toll_trips", "fee_paid_trips", "all_trips"]
    m["ok"] = (m["_merge"] == "both")
    for c in counts:
        m["ok"] &= m[f"{c}_gold"].astype("Int64") == m[f"{c}_atlas"].astype("Int64")
    m["ok"] &= (m["fee_sum_gold"].fillna(0) - m["fee_sum_atlas"].fillna(0)).abs() < 0.01
    cols = ["month", "service"] + [f"{c}_{s}" for c in counts + ["fee_sum"] for s in ("gold", "atlas")] + ["ok"]
    m[cols].to_csv(REPO / "outputs" / "atlas_load_check.csv", index=False)
    check("per month x service: Atlas = gold (documents, valid, toll, fee-paid, all trips; fees to the cent)",
          bool(m["ok"].all()), f"{int(m['ok'].sum())} of {len(m)} rows; outputs/atlas_load_check.csv")
    check("every valid trip in gold is in Atlas",
          int(m["valid_trips_atlas"].sum()) == int(m["valid_trips_gold"].sum()),
          f"{int(m['valid_trips_atlas'].sum()):,} valid trips")

    # 3. Zones and their toll groups.
    groups = {d["_id"]: d["n"] for d in db.zones.aggregate([{"$group": {"_id": "$toll_group", "n": {"$sum": 1}}}])}
    check("zones: 265 documents, 38 inside / 6 border / 219 outside / 2 unknown",
          n_z == 265 and groups == EXPECTED_GROUPS, str(groups))
    zone_group = {d["_id"]: d["toll_group"] for d in db.zones.find({}, {"toll_group": 1})}
    pairs = db.zone_month.aggregate([{"$group": {"_id": {"z": "$zone_id", "g": "$toll_group"}}}])
    mismatched = [p["_id"] for p in pairs if zone_group.get(p["_id"]["z"]) != p["_id"]["g"]]
    check("each zone_month document's toll group = its zone's in zones", not mismatched, f"{len(mismatched)} mismatched")

    # 4. Indexes.
    idx = {i["name"]: i for i in db.zone_month.list_indexes()}
    check("zone_month indexes: unique (zone_id, month) and month",
          idx.get("zone_id_1_month_1", {}).get("unique") is True and "month_1" in idx, ", ".join(sorted(idx)))

    print(f"\n{time.time() - t0:.1f} s in all")
    if problems:
        print("CHECKS FAILED: " + "; ".join(problems))
        sys.exit(1)
    print(f"ALL CHECKS PASSED: {n_zm:,} zone_month documents and {n_z} zones in Atlas match gold.")


if __name__ == "__main__":
    main()
