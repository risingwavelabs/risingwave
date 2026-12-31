import json
import subprocess
import sys
import time
import uuid
from contextlib import ExitStack
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
from sink_check_utils import report_failures


def bq(*args):
    return subprocess.check_output(
        ["docker", "compose", "exec", "-T", "gcloud-cli", "bq", *args]
    )


def rw(sql):
    subprocess.run(
        [
            "psql",
            "-X",
            "-h",
            "localhost",
            "-p",
            "4566",
            "-U",
            "root",
            "-d",
            "dev",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            sql,
        ],
        check=True,
    )


def check_auto_created_upsert():
    table = f"bq_upsert_{uuid.uuid4().hex}"
    rel = f"rwctest.bqtest.{table}"
    with ExitStack() as cleanup:
        cleanup.callback(
            bq, "query", "--use_legacy_sql=false", f"DROP TABLE IF EXISTS `{rel}`"
        )
        rw(f"CREATE TABLE {table} (id BIGINT PRIMARY KEY, payload VARCHAR)")
        cleanup.callback(rw, f"DROP TABLE {table} CASCADE")
        rw(f"""CREATE SINK {table}_sink FROM {table} WITH (
            connector = 'bigquery', type = 'upsert', primary_key = 'id', auto_create = 'true',
            bigquery.project = 'rwctest', bigquery.dataset = 'bqtest', bigquery.table = '{table}',
            bigquery.local.path = '/gcp-rwctest.json'
        )""")
        rw(f"INSERT INTO {table} VALUES (42, 'written')")

        metadata = json.loads(bq("show", "--format=json", f"rwctest:bqtest.{table}"))
        pk = (
            metadata.get("tableConstraints", {})
            .get("primaryKey", {})
            .get("columns", [])
        )
        if pk != ["id"]:
            raise AssertionError(f"{rel}: expected primary key ['id'], got {pk!r}")

        # Delivery to BigQuery is asynchronous. Poll for the row written by this sink.
        sql = f"SELECT payload FROM `{rel}` WHERE id = 42"
        deadline = time.monotonic() + 120
        while True:
            rows = json.loads(
                bq(
                    "query",
                    "--use_legacy_sql=false",
                    "--use_cache=false",
                    "--format=json",
                    sql,
                )
            )
            if rows == [{"payload": "written"}]:
                return
            if time.monotonic() >= deadline:
                raise AssertionError(
                    f"{rel}: expected (42, 'written'), got {rows!r} for id = 42"
                )
            time.sleep(5)


relations = ["rwctest.bqtest.bq_sink", "rwctest.bqtest.bq_sink_data_types"]

failed_cases = []
for rel in relations:
    sql = f"SELECT COUNT(*) AS count FROM `{rel}`"
    print(f"run sql: {sql} on Bigquery")
    rows = bq("query", "--use_legacy_sql=false", "--format=json", sql)
    rows = int(json.loads(rows.decode("utf-8").strip())[0]["count"])
    print(f"{rows} rows in {rel}")
    if rows < 1:
        failed_cases.append(rel)

    drop_sql = f"DROP TABLE IF EXISTS `{rel}`"
    bq("query", "--use_legacy_sql=false", drop_sql)

check_auto_created_upsert()
report_failures(failed_cases)
