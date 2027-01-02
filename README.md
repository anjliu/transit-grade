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

`aws s3 sync` copies only new or changed files. Every branch reads `~/transit-grade-data/prod`. The default pipeline target is `dev`. It only reads that folder and writes this checkout's `data/lake` and `data/transit_grade.duckdb`. Only new or changed hours are decoded. The Git branch never selects the target.

```bash
uv run transit-grade-pipeline run --target dev
```

`dev` is implied when `--target` is omitted. dbt uses one profile, `transit_grade`, with `dev` as the default target. Staging stays in `transit_staging` and marts stay in `transit`.

A production run is explicit. Set an absolute `TRANSIT_GRADE_PROD_ROOT`, pass `--target prod`, and pass a read-only archive. The pipeline derives `lake/`, `transit_grade.duckdb`, and dbt artifacts under that root and refuses missing or conflicting paths before it writes anything:

```bash
TRANSIT_GRADE_PROD_ROOT=/var/lib/transit-grade/prod \
  uv run transit-grade-pipeline run --target prod --archive /var/lib/transit-grade/archive
```

The future `main` release job should run that production command as its own batch process, separate from the collector. Incremental state needs persistent storage with a single writer. This repository does not provision, schedule, or deploy that job. Feature branches still merge to `dev`, then `dev` merges to `main`.

A short local collector run is only for testing collector changes:

```bash
STORAGE_MODE=local DATA_DIR=data/dev LOCAL_OUTPUT_DIR=data/dev/local-archive \
  CLOUDWATCH_ENABLED=false uv run transit-grade-collector
uv run transit-grade-pipeline run --archive data/dev/local-archive
```

This writes `data/transit_grade.duckdb`. Analysis tables live in the `transit` schema. The ERD and data-flow diagrams are in [docs/dimensional_model.md](docs/dimensional_model.md).

Generate the dbt docs from the built database, then serve them locally. `dbt docs serve` usually opens `http://localhost:8080`:

```bash
export TRANSIT_GRADE_LAKE="$PWD/data/lake"
export TRANSIT_GRADE_DB="$PWD/data/transit_grade.duckdb"
uv run dbt docs generate --project-dir dbt --profiles-dir dbt --target dev
uv run dbt docs serve --project-dir dbt --profiles-dir dbt --target dev
```

| Table | One row per |
| --- | --- |
| `transit.fct_vehicle_position` | vehicle GPS report |
| `transit.fct_alert` | service alert |
| `transit.bridge_alert_route`, `transit.bridge_alert_stop` | alert membership on a route or stop |
| `transit.fct_feed_fetch` | collector poll of one feed |
| `transit.agg_feed_coverage` | feed and hour: how complete collection was |
| `transit.dim_date`, `transit.dim_time` | calendar date; minute of day |
| `transit.dim_route`, `transit.dim_stop`, `transit.dim_trip`, `transit.dim_vehicle` | route, stop, archived trip, vehicle |
| lookup dimensions | mode, route type, location type, direction, status, occupancy, schedule relationship, feed, alert cause, alert effect |

Things to know before analyzing:

- GPS reports, alerts, and polls are the observed events. The collector still archives `trips` and `subway_trips` payloads; the pipeline records those polls and leaves the prediction entities in the raw archive.
- Join facts to dimensions on the surrogate keys. Unknown or missing values use key `-1`.
- Join routes and stops on `mode` as well as the ID. Surface route 1 is a shuttle bus; subway route 1 is Line 1.
- `dim_trip` keeps every archived schedule version. A GPS report matches the surface trip whose `valid_from`/`valid_to` covers the report's Toronto date.
- GTFS shape points stay in the lake for later visualization. Join them through `dim_trip.shape_id` and the schedule version.
- Short collection windows over-represent early vehicles. Check `agg_feed_coverage` first.
- Mart tables load incrementally. A normal pipeline run merges only newly ingested lake hours and GTFS versions. Use `--full-refresh` to rebuild them.

Contains information licensed under the Open Government Licence – Toronto.
