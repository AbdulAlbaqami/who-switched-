"""Shared helpers for the Atlas scripts (step 10, D-046): settings from .env, DuckDB reading the bucket,
MongoDB clients, and the query files in atlas/sql and atlas/mql.

Nothing here prints a secret: connection strings and the gcloud token are read, used and dropped.
"""
import json
import re
import subprocess
from pathlib import Path
from string import Template

import duckdb
import pymongo

REPO = Path(__file__).resolve().parents[1]
ATLAS = REPO / "atlas"


def env_get(key):
    """One value from repo/.env (never printed)."""
    for line in (REPO / ".env").read_text().splitlines():
        m = re.fullmatch(rf'{key}="?([^"]*)"?\s*', line.strip())
        if m:
            return m.group(1)
    raise KeyError(f"{key} is not set in .env")


def bucket():
    return f"gs://{env_get('GCS_BUCKET')}"


def duckdb_on_bucket():
    """A DuckDB connection that reads gs:// with gcloud's own login token (valid 1 hour; D-040)."""
    con = duckdb.connect()
    con.execute("LOAD httpfs")
    token = subprocess.run(["gcloud", "auth", "print-access-token"],
                           capture_output=True, text=True, check=True).stdout.strip()
    try:
        con.execute(f"CREATE OR REPLACE SECRET gcs_token (TYPE gcs, BEARER_TOKEN '{token}')")
    except duckdb.Error:
        raise RuntimeError("could not create the Cloud Storage secret in DuckDB") from None
    finally:
        del token
    return con


def sql_file(name, **params):
    """atlas/sql/<name> with ${bucket} (and any other placeholder) filled in."""
    return Template((ATLAS / "sql" / name).read_text()).substitute(bucket=bucket(), **params)


def mql_file(name):
    """atlas/mql/<name>: one aggregation pipeline (a JSON list of stages)."""
    return json.loads((ATLAS / "mql" / name).read_text())


def mongo_db(readonly):
    """The who_switched database, as ws_reader (readonly=True) or ws_loader."""
    uri = env_get("MONGODB_URI_READONLY" if readonly else "MONGODB_URI")
    client = pymongo.MongoClient(uri, serverSelectionTimeoutMS=15000, appname="who-switched")
    del uri
    return client[env_get("MONGODB_DB")]
