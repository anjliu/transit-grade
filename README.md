# transit-grade

Historical reliability analysis for transit service, starting with the TTC in Toronto.

The repository name stays descriptive so the project can grow past one agency. A catchier public name can live on the website later.

## How it works

1. **Collector** (`transit-grade-collector`) polls the TTC realtime feeds every 30 seconds and archives the raw responses and GTFS schedules.
2. **Pipeline** (`transit-grade-pipeline`) decodes that archive into Parquet, then uses dbt to build a DuckDB database.

They share only the archive. The Parquet and the database can always be rebuilt from it.

## Run locally

The AWS collector is the only process that writes the archive. Download new files into one shared folder, then run the same pipeline you will later run in production:

```bash
aws s3 sync s3://transit-grade-raw-prod-2026-12-30-19-39/ ~/transit-grade-data/prod/ \
  --profile transit-grade --region us-east-2
uv run transit-grade-pipeline run
```

`aws s3 sync` copies only new or changed files. Every branch reads `~/transit-grade-data/prod`. The pipeline only reads that folder and writes this checkout's `data/lake` and `data/transit_grade.duckdb`. Only new or changed hours are decoded.

A short local collector run is only for testing collector changes:

```bash
STORAGE_MODE=local DATA_DIR=data/dev LOCAL_OUTPUT_DIR=data/dev/local-archive \
  CLOUDWATCH_ENABLED=false uv run transit-grade-collector
uv run transit-grade-pipeline run --archive data/dev/local-archive
```

This writes `data/transit_grade.duckdb`:

| Table | One row per |
| --- | --- |
| `fct_stop_events` | service date, trip and stop: last predicted arrival, schedule, delay |
| `fct_vehicle_positions` | vehicle GPS report |
| `fct_alerts` | service alert |
| `dim_routes`, `dim_stops` | route; realtime stop ID with its shared stop ID |
| `feed_coverage` | feed and hour: how complete collection was |

Things to know before analyzing:

- `estimated_arrival_at` is TTC's last published prediction, not a measured arrival. Filter on `is_final_estimate`.
- `delay_seconds` is empty for the subway, whose realtime trip IDs do not line up with scheduled times.
- Join routes and stops on `mode` as well as the ID. Surface route 1 is a shuttle bus; subway route 1 is Line 1.
- Short collection windows over-represent early vehicles. Check `feed_coverage` first.

Contains information licensed under the Open Government Licence – Toronto.
