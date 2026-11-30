# Health Import Server

Storage backend for [Health Auto Export](https://www.healthexportapp.com)'s REST API automation.
It takes the JSON export on `POST /upload` and writes it into ClickHouse. The JSON format is
documented at https://help.healthyapps.dev/en/health-auto-export/export-format.

Written in Rust (axum + the `clickhouse` HTTP client).

## What is stored

| Export key | Tables |
|---|---|
| `metrics` | `metrics`: one row per sample, including heart rate Min/Avg/Max, blood pressure, aggregated and per-segment sleep, blood glucose meal time, nutrition food type, insulin reason. Any other numeric keys go into `extra` |
| `workouts` (v1 and v2) | `workouts`, `workout_routes`, `workout_heart_rate_data`, `workout_heart_rate_recovery`, `workout_step_count_log`, `workout_walking_running_distance`, `workout_active_energy`, and `workout_series` for every other time series (basalEnergy, cyclingPower, ...). Any other `{qty, units}` totals go into `workouts.quantities` |
| `stateOfMind` | `state_of_mind` |
| `ecg` | `ecg`, `ecg_voltage` |
| `symptoms` | `symptoms` |
| `medications` | `medications` |
| `cycleTracking` | `cycle_tracking` |
| `heartRateNotifications` | `heart_rate_notifications`, `heart_rate_notification_data` |

All timestamps are stored in UTC. Every table is a `ReplacingMergeTree` keyed on the record's
content or id, so when the app re-sends an export the rows are replaced, not duplicated.

Each table name is a `Buffer` (flushes after 10–60 s, or once it holds 1,000–100,000 rows), so
frequent small uploads don't create a part per insert. The data itself lives in `<table>_data`.
Query `<table>_data FINAL` for deduplicated results. Rows still in a buffer are lost if ClickHouse
is killed hard before the flush. Records with no id of their own (v1 workouts, ECGs, heart-rate notifications) get a
deterministic UUIDv5.

The upload is written before the response goes out. A storage failure returns `500`, so the app
retries instead of treating the data as delivered.

## Migrations

`migrations/V<n>__<name>.sql` are compiled into the binary and applied in order at startup. Each
applied version is recorded in `schema_migrations`. Table names are unqualified and resolve in
`CLICKHOUSE_DATABASE`. The server does not create the database: run `setup.sql` once as an admin
first. To add a migration, add the file and register it in
`src/migrate.rs`.

## Configuration

| Variable | Default | |
|---|---|---|
| `CLICKHOUSE_URL` | (required) | HTTP endpoint, e.g. `http://clickhouse:8123` |
| `CLICKHOUSE_USER` / `CLICKHOUSE_PASSWORD` | | |
| `CLICKHOUSE_DATABASE` | `health` | must exist, see `setup.sql` |
| `API_TOKEN` | | when set, `/upload` requires `Authorization: Bearer <token>` (add it as a header in the automation) |
| `PORT` | `8080` | |
| `MAX_BODY_MB` | `512` | |
| `RUST_LOG` | | e.g. `info` |

`GET /health` returns 200 when ClickHouse answers.

## Running

```
docker run -p 8080:8080 -e CLICKHOUSE_URL=http://clickhouse:8123 -e RUST_LOG=info \
  ghcr.io/centralhardware/health-import-server:latest
```

In Health Auto Export, create a REST API automation that points to `http://<host>:8080/upload`, with
format JSON and export version 2.

## License

MIT
