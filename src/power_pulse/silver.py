"""Compile dbt once and execute the model and its tests on each bounded batch."""

import json
import subprocess
from pathlib import Path

import duckdb
import pyarrow as pa


def compile_models():
    Path("data").mkdir(exist_ok=True)
    subprocess.run(
        ["dbt", "compile", "--profiles-dir", ".", "--no-introspect"], check=True
    )
    manifest = json.loads(Path("target/manifest.json").read_text())
    nodes = manifest["nodes"]
    model = nodes["model.power_pulse.observations"]["compiled_code"]
    tests = [
        node["compiled_code"]
        for node in nodes.values()
        if node["resource_type"] == "test"
    ]
    return model, tests


def normalize(metric, snapshots, sql):
    # Each day has the current observation and, for a revision, its predecessor.
    batch = pa.Table.from_pylist(
        [
            record
            | dict(
                metric=metric.name,
                entity=metric.entity,
                unit=metric.unit,
                endpoint=metric.endpoint,
            )
            for record in snapshots
        ]
    )
    with duckdb.connect("data/pulse.duckdb") as db:
        db.execute("create schema if not exists bronze")
        db.register("incoming", batch)
        db.execute("create or replace table bronze.batch as from incoming")
        model, tests = sql
        db.execute("create or replace table observations as " + model)
        for test in tests:
            if db.execute(test).fetchone():
                raise ValueError("dbt contract failed")
        return db.execute("""
            with versions as (
                select *, dense_rank() over (
                    partition by market_day order by ingested_at desc
                ) as revision
                from observations
            ),
            current_rows as (select * from versions where revision = 1),
            previous_rows as (select * from versions where revision = 2),
            changes as (
                select
                    coalesce(c.market_day, p.market_day) as market_day,
                    coalesce(c.entity_id, p.entity_id) as entity_id,
                    coalesce(c.hour_id, p.hour_id) as hour_id,
                    coalesce(c.market_hour, p.market_hour) as market_hour,
                    coalesce(c.metric, p.metric) as metric,
                    coalesce(c.entity, p.entity) as entity,
                    coalesce(c.unit, p.unit) as unit,
                    c.value, c.name, c.technology, c.hydro_region, c.details,
                    c.entity_id is null as removed
                from current_rows c
                full join previous_rows p
                    on c.market_day = p.market_day
                    and c.entity_id = p.entity_id
                    and c.hour_id is not distinct from p.hour_id
                where c.entity_id is null or p.entity_id is null
                   or c.value is distinct from p.value
                   or c.details is distinct from p.details
            )
            select changes.*, dates.ingested_at,
                strftime(market_day, '%Y-%m') as market_month
            from changes
            join (
                select market_day, max(ingested_at) as ingested_at
                from observations group by market_day
            ) dates using (market_day)
        """).to_arrow_table()


def publish(lake, metric, changes):
    if not changes.num_rows:
        return 0
    path = f"silver/{metric.key}"
    table = lake.table(path)
    if table is None:
        lake.append(path, changes, partition_by=["market_month"])
        return changes.num_rows
    months = sorted(set(changes["market_month"].to_pylist()))
    partitions = ", ".join(f"'{month}'" for month in months)
    result = (
        table.merge(
            source=changes,
            source_alias="s",
            target_alias="t",
            predicate=f"""t.market_month in ({partitions})
            and t.market_day = s.market_day and t.entity_id = s.entity_id
            and coalesce(t.hour_id, 0) = coalesce(s.hour_id, 0)
            and t.ingested_at = s.ingested_at""",
        )
        .when_not_matched_insert_all()
        .execute()
    )
    return result["num_target_rows_inserted"]
