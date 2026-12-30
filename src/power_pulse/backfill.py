"""Resume a Sinergox backfill from successfully published Delta batches."""

import argparse
from datetime import date, timedelta

from power_pulse.ingestion import FIRST_DAY, METRICS
from power_pulse.pipeline import Lake, ingest, today
from power_pulse.silver import compile_models


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--metric", choices=sorted({m.name for m in METRICS}))
    parser.add_argument("--start", type=date.fromisoformat, default=FIRST_DAY)
    parser.add_argument("--end", type=date.fromisoformat)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--local", action="store_true")
    args = parser.parse_args()
    lake = Lake() if args.local else Lake.configured()
    sql = compile_models()
    for metric in METRICS:
        if args.metric and metric.name != args.metric:
            continue
        if metric.catalog:
            start = end = today()
        else:
            start = args.start
            end = args.end or today() - timedelta(days=metric.lag)
        ingest(lake, metric, start, end, sql, args.resume)


if __name__ == "__main__":
    main()
