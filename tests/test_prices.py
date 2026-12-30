import json
import shutil
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import Mock

import pytest
import requests
from dlt.extract.exceptions import ResourceExtractionError

from power_pulse import pipeline
from power_pulse.ingestion import METRICS, fetch, windows
from power_pulse.pipeline import RUNS, Lake, daily_window, ingest
from power_pulse.silver import compile_models

ROOT = Path(__file__).resolve().parents[1]
FIRST = date(2026, 12, 1)


def metric(name):
    return next(m for m in METRICS if m.name == name)


@pytest.fixture(scope="module")
def project(tmp_path_factory):
    root = tmp_path_factory.mktemp("dbt")
    for name in ("profiles.yml", "dbt_project.yml"):
        shutil.copy(ROOT / name, root)
    shutil.copytree(ROOT / "models", root / "models")
    (root / "tests").mkdir()
    shutil.copy(ROOT / "tests/observation_keys.sql", root / "tests")
    return root


@pytest.fixture(scope="module")
def sql(project):
    with pytest.MonkeyPatch.context() as patch:
        patch.chdir(project)
        return compile_models()


@pytest.fixture
def lake(monkeypatch, tmp_path, project):
    monkeypatch.chdir(project)
    monkeypatch.setattr(requests, "post", Mock(side_effect=AssertionError("Network")))
    return Lake(str(tmp_path))


def fixture(name):
    return json.loads((ROOT / "tests/fixtures" / f"{name}.json").read_text())


def mock_xm(monkeypatch, data):
    def post(url, json, timeout):
        assert json["MetricId"] == data["Metric"]["Id"]
        items = data["Items"]
        if "StartDate" in json:
            items = [
                item
                for item in items
                if json["StartDate"] <= item["Date"] <= json["EndDate"]
            ]
        return Mock(json=lambda: {"Metric": data["Metric"] | json, "Items": items})

    monkeypatch.setattr(requests, "post", post)


def test_overlapping_windows_and_revisions(monkeypatch, lake, sql):
    data = fixture("prices")
    mock_xm(monkeypatch, data)
    price = metric("PrecBolsNaci")
    second, third = FIRST + timedelta(days=1), FIRST + timedelta(days=2)
    ingest(lake, price, FIRST, second, sql)
    ingest(lake, price, second, third, sql)
    data["Items"].reverse()
    ingest(lake, price, FIRST, third, sql)
    data["Items"].reverse()
    bronze = f"bronze/{price.key}"
    silver = f"silver/{price.key}"
    assert len(lake.read(bronze)) == 3
    assert len(lake.read(silver)) == 72
    values = data["Items"][1]["HourlyEntities"][0]["Values"]
    old = values["Hour01"]
    values["Hour01"] = values["Hour02"]
    assert old != values["Hour01"]
    ingest(lake, price, FIRST, third, sql)
    assert len(lake.read(bronze)) == 4
    assert sum(r["market_day"] == second for r in lake.read(bronze)) == 2
    assert len(lake.read(silver)) == 73
    values["Hour01"] = old
    ingest(lake, price, FIRST, third, sql)
    records = lake.read(silver)
    assert len(records) == 74
    revisions = sorted(
        (r["ingested_at"], r["value"])
        for r in records
        if r["market_day"] == second and r["hour_id"] == 1
    )
    assert [v for _, v in revisions] == [
        Decimal(old),
        Decimal(values["Hour02"]),
        Decimal(old),
    ]
    assert len(lake.read(bronze)) == 5
    assert sorted(row["new_versions"] for row in lake.read(RUNS)) == [0, 1, 1, 1, 2]


def test_recovery_and_resume(monkeypatch, lake, sql):
    mock_xm(monkeypatch, fixture("prices"))
    price = metric("PrecBolsNaci")
    with monkeypatch.context() as patch:
        patch.setattr(pipeline, "publish", Mock(side_effect=RuntimeError))
        with pytest.raises(RuntimeError):
            ingest(lake, price, FIRST, FIRST, sql)
    ingest(lake, price, FIRST, FIRST, sql, resume=True)
    monkeypatch.setattr(requests, "post", Mock(side_effect=AssertionError))
    ingest(lake, price, FIRST, FIRST, sql, resume=True)
    assert len(lake.read(f"bronze/{price.key}")) == 1
    assert len(lake.read(f"silver/{price.key}")) == 24
    assert sorted(row["status"] for row in lake.read(RUNS)) == ["failed", "success"]


@pytest.mark.parametrize(
    ("name", "count", "field", "expected"),
    [
        ("ListadoEmbalses", 1, "entity_id", "AGREGADO"),
        ("ListadoRecursos", 1, "technology", "SOLAR"),
        ("PorcApor", 2, "value", Decimal("59.751")),
        ("PorcVoluUtilDiar", 2, "value", Decimal("63.862")),
        ("DemaSIN", 1, "value", Decimal("259396214.55")),
        ("Gene", 24, "entity_id", "2QBW"),
        ("GeneMissing", 24, "value", None),
    ],
)
def test_normalization(monkeypatch, lake, sql, name, count, field, expected):
    data = fixture(name)
    mock_xm(monkeypatch, data)
    spec = metric(data["Metric"]["Id"])
    day = date.fromisoformat(data["Items"][0]["Date"])
    ingest(lake, spec, day, day, sql)
    rows = lake.read(f"silver/{spec.key}")
    assert len(rows) == count
    assert any(row[field] == expected for row in rows)


def test_missing_day_rejected(monkeypatch, lake, sql):
    mock_xm(monkeypatch, fixture("prices"))
    with pytest.raises(ResourceExtractionError, match="Incomplete"):
        ingest(lake, metric("PrecBolsNaci"), FIRST, FIRST + timedelta(days=3), sql)
    assert lake.read(RUNS)[0]["status"] == "failed"
    assert not lake.read("bronze/PrecBolsNaci_Sistema")


def test_windows():
    assert list(windows(date(2000, 1, 1), date(2000, 2, 1))) == [
        (date(2000, 1, 1), date(2000, 1, 31)),
        (date(2000, 2, 1), date(2000, 2, 1)),
    ]
    assert daily_window(metric("DemaSIN"), date(2026, 12, 30)) == (
        date(2026, 11, 13),
        date(2026, 12, 27),
    )
    assert daily_window(metric("AporEner"), date(2027, 1, 1)) == (
        date(2026, 7, 1),
        date(2026, 12, 31),
    )


def test_retry(monkeypatch):
    response = Mock()
    response.raise_for_status.side_effect = requests.HTTPError(
        response=Mock(status_code=503)
    )
    post = Mock(side_effect=[requests.Timeout, response, Mock()])
    monkeypatch.setattr(requests, "post", post)
    sleep = Mock()
    monkeypatch.setattr("time.sleep", sleep)
    fetch(metric("Gene"), {})
    assert [call.args[0] for call in sleep.call_args_list] == [1, 2]
