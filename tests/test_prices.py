import json
import subprocess
from datetime import date
from decimal import Decimal
from pathlib import Path
from unittest.mock import Mock

import requests
from deltalake import DeltaTable

from power_pulse.ingestion import BRONZE, URL, ingest
from power_pulse.silver import SILVER, publish

ROOT = Path(__file__).resolve().parents[1]


def test_overlapping_windows(monkeypatch, tmp_path):
    fixture = json.loads((ROOT / "tests/fixtures/prices.json").read_text())
    items = {item["Date"]: item for item in fixture["Items"]}

    def post(url, json, timeout):
        assert url == URL
        day = json["StartDate"]
        assert day == json["EndDate"]
        metric = fixture["Metric"] | {
            "StartDate": f"{day}T00:00:00",
            "EndDate": f"{day}T00:00:00",
        }
        payload = {"Metric": metric, "Items": [items[day]]}
        response = Mock(spec=requests.Response, content=encode(payload))
        response.json.return_value = payload
        return response

    def encode(payload):
        return json.dumps(payload).encode()

    monkeypatch.setattr(requests, "post", post)
    monkeypatch.setenv("PULSE_EXTENSIONS", str(ROOT / "data/extensions"))
    monkeypatch.chdir(tmp_path)
    first, second, third = map(date.fromisoformat, sorted(items))
    for start, end, days in [(first, second, 2), (second, third, 3)]:
        ingest(start, end)
        bronze = DeltaTable(str(BRONZE)).to_pyarrow_table(engine="datafusion")
        assert bronze.num_rows == days
        assert len(set(bronze["market_day"].to_pylist())) == days
        subprocess.run(
            [
                "dbt",
                "build",
                "--project-dir",
                str(ROOT),
                "--profiles-dir",
                str(ROOT),
                "--target-path",
                str(tmp_path / "target"),
            ],
            check=True,
        )
        assert publish() == days * 24
        silver = DeltaTable(str(SILVER)).to_pyarrow_table(engine="datafusion")
        assert silver.num_rows == days * 24
        assert len(set(silver["version_key"].to_pylist())) == days * 24
        for row in silver.to_pylist():
            hour = row["market_hour"]
            prices = items[hour.date().isoformat()]["HourlyEntities"][0]["Values"]
            assert row["value"] == Decimal(prices[f"Hour{hour.hour + 1:02d}"])
