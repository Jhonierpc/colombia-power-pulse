"""Single-writer Delta storage, checkpoints and execution records."""

import hashlib
import os
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
from deltalake import DeltaTable, write_deltalake
from dotenv import load_dotenv

from power_pulse.ingestion import BOGOTA, observations, windows
from power_pulse.silver import normalize, publish

RUNS = "audit/runs"


class Lake:
    def __init__(self, root="data", options=None):
        self.root = root
        self.options = options
        self.tables = {}
        Path("data").mkdir(exist_ok=True)

    @classmethod
    def configured(cls):
        load_dotenv(".env")
        keys = (
            "R2_ACCOUNT_ID",
            "R2_ACCESS_KEY_ID",
            "R2_SECRET_ACCESS_KEY",
            "R2_BUCKET",
        )
        if not any(os.getenv(key) for key in keys):
            if os.getenv("PULSE_REQUIRE_R2"):
                raise ValueError("R2 credentials required")
            return cls()
        if not all(os.getenv(key) for key in keys):
            raise ValueError("Incomplete R2 credentials")
        endpoint = f"https://{os.environ['R2_ACCOUNT_ID']}.r2.cloudflarestorage.com"
        return cls(
            f"s3://{os.environ['R2_BUCKET']}",
            {
                "AWS_ENDPOINT_URL": endpoint,
                "AWS_ACCESS_KEY_ID": os.environ["R2_ACCESS_KEY_ID"],
                "AWS_SECRET_ACCESS_KEY": os.environ["R2_SECRET_ACCESS_KEY"],
                "AWS_REGION": "auto",
                "AWS_S3_CONDITIONAL_PUT": "etag",
            },
        )

    def table(self, path):
        if path not in self.tables:
            uri = f"{self.root}/{path}"
            if DeltaTable.is_deltatable(uri, storage_options=self.options):
                self.tables[path] = DeltaTable(uri, storage_options=self.options)
        return self.tables.get(path)

    def append(self, path, rows, partition_by=None):
        table = self.table(path)
        write_deltalake(
            table or f"{self.root}/{path}",
            rows,
            mode="append",
            storage_options=self.options,
            partition_by=partition_by,
        )
        if table is None:
            self.table(path)

    def read(self, path, filters=None):
        table = self.table(path)
        if table is None:
            return []
        return table.to_pyarrow_table(engine="datafusion", filters=filters).to_pylist()


def daily_window(metric, today):
    end = today - timedelta(days=metric.lag)
    if metric.catalog:
        return today, today
    start = end - timedelta(days=44)
    if today.day == 1:
        month = today.year * 12 + today.month - 1 - 6
        start = today.replace(year=month // 12, month=month % 12 + 1)
    return start, end


def load_chunk(lake, metric, start, end, sql, runs, record):
    records = list(observations(metric, start, end))
    days = [row["market_day"] for row in records]
    path = f"bronze/{metric.key}"
    history = lake.read(
        path, [("market_day", ">=", min(days)), ("market_day", "<=", max(days))]
    )
    latest = {}
    for row in sorted(history, key=lambda row: row["ingested_at"]):
        if hashlib.sha256(row["response_json"].encode()).hexdigest() != row["sha256"]:
            raise ValueError("Bronze checksum mismatch")
        latest[row["market_day"]] = row
    changed = [
        row
        for row in records
        if latest.get(row["market_day"], {}).get("day_hash") != row["day_hash"]
    ]
    if changed:
        lake.append(path, pa.Table.from_pylist(changed))
        record["new_versions"] = len(changed)
    # A failed publication leaves bronze intact. Replay unpublished observations
    # in order, even if XM has changed again since the failure.
    published = {}
    for run in runs:
        if run["status"] == "success":
            for day in days:
                if run["start_day"] <= day <= run["end_day"]:
                    published[day] = max(
                        published.get(day, run["started_at"]), run["completed_at"]
                    )
    previous = {}
    pending = {}
    for row in sorted(history + changed, key=lambda row: row["ingested_at"]):
        day = row["market_day"]
        if day not in published or row["ingested_at"] > published[day]:
            batch = pending.setdefault(row["ingested_at"], [])
            if day in previous:
                batch.append(previous[day])
            batch.append(row)
        previous[day] = row
    for batch in pending.values():
        record["rows"] += publish(lake, metric, normalize(metric, batch, sql))
    record.update(status="success", latest_day=max(days))


def ingest(lake, metric, start, end, sql, resume=False):
    runs = lake.read(
        RUNS, [("metric", "=", metric.name), ("entity", "=", metric.entity)]
    )
    chunks = [(start, end)] if metric.catalog else windows(start, end)
    for first, last in chunks:
        if (
            resume
            and not metric.catalog
            and any(
                row["status"] == "success"
                and row["start_day"] == first
                and row["end_day"] == last
                for row in runs
            )
        ):
            continue
        started = time.monotonic()
        record = dict(
            run_id=str(uuid4()),
            metric=metric.name,
            entity=metric.entity,
            start_day=first,
            end_day=last,
            started_at=datetime.now(UTC),
            status="failed",
            error="",
            rows=0,
            new_versions=0,
            latest_day=None,
        )
        try:
            load_chunk(lake, metric, first, last, sql, runs, record)
        except Exception as error:
            record["error"] = type(error).__name__
            raise
        finally:
            record.update(
                completed_at=datetime.now(UTC),
                duration_seconds=time.monotonic() - started,
            )
            schema = pa.Table.from_pylist([record]).schema.set(
                list(record).index("latest_day"), pa.field("latest_day", pa.date32())
            )
            lake.append(RUNS, pa.Table.from_pylist([record], schema=schema))
            runs.append(record)
            print(
                metric.key,
                first,
                last,
                record["status"],
                record["rows"],
                f"{record['duration_seconds']:.1f}s",
                flush=True,
            )
    return runs


def today():
    return datetime.now(BOGOTA).date()
