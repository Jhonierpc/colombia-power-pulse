"""Publish the tested dbt snapshot in one Delta transaction."""

import duckdb
from deltalake import write_deltalake

from power_pulse.ingestion import DATA

SILVER = DATA / "silver" / "prices"


def publish() -> int:
    with duckdb.connect(str(DATA / "pulse.duckdb"), read_only=True) as db:
        prices = db.execute("select * from main.prices").to_arrow_table()
    write_deltalake(str(SILVER), prices, mode="overwrite")
    return prices.num_rows
