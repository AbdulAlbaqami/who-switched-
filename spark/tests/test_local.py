"""Local tests (laptop, no Spark): the row-by-row checker and submit.sh's argument handling.

Run from repo/:  .venv/bin/python spark/tests/test_local.py
Needs data/od_day.duckdb (the Phase 1 notebook's table). Calls no cloud service.
"""
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import check_against_notebook as chk  # noqa: E402

failed = []


def case(name, ok):
    print(("PASS  " if ok else "FAIL  ") + name)
    if not ok:
        failed.append(name)


def export(dest, month, tamper=None):
    """Write the notebook's od_day for one month as hive-partitioned Parquet, as Spark would."""
    part = Path(dest) / f"file_month={month}"
    part.mkdir(parents=True)
    con = duckdb.connect()
    con.execute("ATTACH 'data/od_day.duckdb' AS nb (READ_ONLY)")
    con.execute(f"CREATE TABLE t AS SELECT * EXCLUDE (file_month) FROM nb.od_day WHERE file_month = '{month}'")
    if tamper:
        con.execute(tamper)
    con.execute(f"COPY t TO '{part}/part-0.parquet' (FORMAT parquet)")


tmp = Path(tempfile.mkdtemp())
try:
    export(tmp / "same", "2025-01")
    case("checker: identical table -> MATCH", chk.main(tmp / "same", "2025-01") == 0)

    export(tmp / "count", "2025-01",
           "UPDATE t SET trips = trips + 1 WHERE rowid = (SELECT min(rowid) FROM t WHERE service = 'uber')")
    case("checker: one trip count changed -> DIFFERENT", chk.main(tmp / "count", "2025-01") == 1)

    export(tmp / "row", "2025-01", "DELETE FROM t WHERE rowid = (SELECT min(rowid) FROM t)")
    case("checker: one row missing -> DIFFERENT", chk.main(tmp / "row", "2025-01") == 1)

    export(tmp / "sum", "2025-01", "UPDATE t SET fare_sum = fare_sum + 0.01 WHERE rowid = (SELECT min(rowid) FROM t)")
    case("checker: fare sum off by 1 cent -> DIFFERENT", chk.main(tmp / "sum", "2025-01") == 1)

    export(tmp / "tiny", "2025-01", "UPDATE t SET fare_sum = fare_sum + 1e-9 WHERE rowid = (SELECT min(rowid) FROM t)")
    case("checker: float rounding (1e-9) -> MATCH", chk.main(tmp / "tiny", "2025-01") == 0)
finally:
    shutil.rmtree(tmp)


def submit(*args):
    r = subprocess.run(["bash", "spark/submit.sh", *args], capture_output=True, text=True)
    return r.returncode, r.stdout + r.stderr


code, out = submit()
case("submit.sh: no command -> usage, exit 1", code == 1 and "spark/submit.sh create" in out)
code, out = submit("run", "2025-01", "2025-01")
case("submit.sh: run with 2 arguments -> usage, exit 1", code == 1 and "usage" in out)
code, out = submit("run", "2025-01", "2025-01", "not-a-bucket")
case("submit.sh: run to a non-gs:// folder -> refused, exit 1", code == 1 and "must be a gs://" in out)
r = subprocess.run(["bash", "-n", "spark/submit.sh"], capture_output=True, text=True)
case("submit.sh: bash syntax", r.returncode == 0)

print(f"\n{9 - len(failed)} of 9 local tests passed" + (f"; failed: {failed}" if failed else ""))
sys.exit(1 if failed else 0)
