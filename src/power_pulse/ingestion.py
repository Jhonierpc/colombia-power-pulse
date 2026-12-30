"""Load one unmodified Sinergox response per market day."""

import hashlib
import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import dlt
import requests
from deltalake import DeltaTable

DATA = Path("data")
BRONZE = DATA / "bronze" / "prices"
URL = "https://servapibi.xm.com.co/hourly"
HOURS = {f"Hour{hour:02d}" for hour in range(1, 25)}


def fetch(day: date) -> dict:
    params = {
        "MetricId": "PrecBolsNaci",
        "Entity": "Sistema",
        "StartDate": day.isoformat(),
        "EndDate": day.isoformat(),
    }
    response = requests.post(URL, json=params, timeout=30)
    response.raise_for_status()
    payload = response.json()
    items = payload["Items"]
    if (
        payload["Metric"]["Id"] != params["MetricId"]
        or len(items) != 1
        or items[0]["Date"] != day.isoformat()
        or len(items[0]["HourlyEntities"]) != 1
    ):
        raise ValueError(f"Unexpected price response for {day}")
    entity = items[0]["HourlyEntities"][0]
    if entity["Id"] != params["Entity"] or not HOURS <= entity["Values"].keys():
        raise ValueError(f"Incomplete national prices for {day}")
    return {
        "market_day": day,
        "request_json": json.dumps(params),
        "response_json": response.content.decode("utf-8"),
        "ingested_at": datetime.now(UTC),
        "sha256": hashlib.sha256(response.content).hexdigest(),
    }


def ingest(start: date, end: date) -> int:
    if end < start:
        raise ValueError("End date must be on or after start date")
    latest = {}
    if DeltaTable.is_deltatable(str(BRONZE)):
        rows = DeltaTable(str(BRONZE)).to_pyarrow_table(
            columns=["market_day", "sha256", "ingested_at"], engine="datafusion"
        )
        for row in sorted(rows.to_pylist(), key=lambda row: row["ingested_at"]):
            latest[row["market_day"]] = row["sha256"]

    changes = []
    for offset in range((end - start).days + 1):
        day = start + timedelta(days=offset)
        record = fetch(day)
        if latest.get(day) != record["sha256"]:
            changes.append(record)

    if changes:
        pipeline = dlt.pipeline(
            pipeline_name="xm_prices",
            pipelines_dir=str(DATA / "dlt"),
            destination=dlt.destinations.filesystem(bucket_url=DATA.resolve().as_uri()),
            dataset_name="bronze",
        )
        pipeline.run(
            changes,
            table_name="prices",
            table_format="delta",
            write_disposition="append",
        )
    return len(changes)
