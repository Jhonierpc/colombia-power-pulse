"""Sinergox extraction and day-level observations."""

import hashlib
import json
import math
import time
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

import dlt
import requests

URL = "https://servapibi.xm.com.co"
HOURS = tuple(f"Hour{hour:02d}" for hour in range(1, 25))
BOGOTA = ZoneInfo("America/Bogota")
FIRST_DAY = date(2000, 1, 1)


@dataclass(frozen=True)
class Metric:
    name: str
    entity: str
    endpoint: str
    unit: str
    lag: int

    @property
    def key(self):
        return f"{self.name}_{self.entity}"

    @property
    def catalog(self):
        return self.endpoint == "lists"


METRICS = (
    Metric("PrecBolsNaci", "Sistema", "hourly", "COP/kWh", 3),
    Metric("DemaSIN", "Sistema", "daily", "kWh", 3),
    Metric("DemaCome", "Sistema", "hourly", "kWh", 3),
    Metric("Gene", "Recurso", "hourly", "kWh", 3),
    *(
        Metric(name, entity, "daily", unit, 1)
        for name, detail, unit in (
            ("VoluUtilDiarEner", "Embalse", "kWh"),
            ("PorcVoluUtilDiar", "Embalse", "%"),
            ("AporEner", "Rio", "kWh"),
            ("AporEnerMediHist", "Rio", "kWh"),
            ("PorcApor", "Rio", "%"),
        )
        for entity in (detail, "Sistema")
    ),
    *(
        Metric(name, "Sistema", "lists", "catalog", 0)
        for name in ("ListadoRecursos", "ListadoEmbalses", "ListadoRios")
    ),
)


def windows(start: date, end: date):
    if start < FIRST_DAY or end < start:
        raise ValueError("Expected 2000-01-01 <= start <= end")
    while start <= end:
        last = min(end, start + timedelta(days=30))
        yield start, last
        start = last + timedelta(days=1)


def fetch(metric, params):
    for attempt in range(4):
        try:
            response = requests.post(
                f"{URL}/{metric.endpoint}", json=params, timeout=(10, 120)
            )
            response.raise_for_status()
            return response.json()
        except requests.HTTPError as error:
            if error.response.status_code < 500 or attempt == 3:
                raise
        except (requests.Timeout, requests.ConnectionError):
            if attempt == 3:
                raise
        time.sleep(2**attempt)


def validate(metric, items):
    field = {
        "daily": "DailyEntities",
        "hourly": "HourlyEntities",
        "lists": "ListEntities",
    }[metric.endpoint]
    codes = set()
    for item in items:
        entities = item[field]
        if not entities:
            raise ValueError("Empty entity list")
        for entity in entities:
            if entity["Id"] != metric.entity:
                raise ValueError("Unexpected XM entity")
            if metric.catalog:
                if not entity["Values"]["Code"] or not entity["Values"]["Name"]:
                    raise ValueError("Incomplete catalog record")
                continue
            if metric.endpoint == "hourly":
                values = entity["Values"]
                code = values["code"]
                if metric.entity == "Sistema" and code != "Sistema":
                    raise ValueError("Unexpected system code")
                numbers = [values[hour] for hour in HOURS]
            else:
                code = entity["Id"] if metric.entity == "Sistema" else entity["Name"]
                numbers = [entity["Value"]]
            if not code or code in codes:
                raise ValueError(f"Invalid or duplicate entity {code}")
            codes.add(code)
            for number in numbers:
                if number == "" and metric.name == "Gene":
                    continue
                if not math.isfinite(float(number)):
                    raise ValueError("Non-finite observation")
                # XM reported system reservoir fractions above 1.4 in January 2000.
                if metric.unit == "%" and float(number) < 0:
                    raise ValueError("Invalid percentage fraction")


def encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


@dlt.resource(name="xm_observations")
def observations(metric: Metric, start: date, end: date):
    params = {"MetricId": metric.name, "Entity": metric.entity}
    if not metric.catalog:
        params.update(StartDate=start.isoformat(), EndDate=end.isoformat())
    payload = fetch(metric, params)
    timestamp = datetime.now(UTC)
    if payload["Metric"]["Id"] != metric.name:
        raise ValueError("Unexpected XM metric")
    grouped = defaultdict(list)
    for item in payload["Items"]:
        grouped[date.fromisoformat(item["Date"])].append(item)
    expected = {start + timedelta(days=n) for n in range((end - start).days + 1)}
    if not grouped or (not metric.catalog and grouped.keys() != expected):
        raise ValueError(f"Incomplete {metric.key} response for {start}..{end}")
    if metric.catalog and len(grouped) != 1:
        raise ValueError("Expected a single snapshot date")
    for day, items in sorted(grouped.items()):
        validate(metric, items)
        # Request dates and row order must not change the identity of a day.
        body = encode({"Metric": payload["Metric"], "Items": items})
        identity = encode(sorted(encode(item) for item in items))
        yield {
            "market_day": day,
            "ingested_at": timestamp,
            "request_json": encode(params),
            "response_json": body,
            "sha256": hashlib.sha256(body.encode()).hexdigest(),
            "day_hash": hashlib.sha256(identity.encode()).hexdigest(),
        }
