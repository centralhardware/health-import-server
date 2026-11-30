-- Health Auto Export payload as documented on 2026-10-31
-- (https://help.healthyapps.dev/en/health-auto-export/export-format).

-- metrics: the old key (timestamp, metric_name) collapsed samples from different
-- sources and unaggregated sleep segments into one row. Rebuild with source and
-- segment start in the key, then add the fields of the special-shaped metrics.
CREATE TABLE IF NOT EXISTS ${database}.metrics_v3 (
    timestamp DateTime('UTC'),
    metric_name LowCardinality(String),
    metric_unit LowCardinality(String),
    source LowCardinality(String) DEFAULT '',
    start DateTime('UTC') DEFAULT timestamp,
    end DateTime('UTC') DEFAULT timestamp,
    qty Float64 DEFAULT 0,
    min Float64 DEFAULT 0,
    avg Float64 DEFAULT 0,
    max Float64 DEFAULT 0,
    value LowCardinality(String) DEFAULT '',
    systolic Float64 DEFAULT 0,
    diastolic Float64 DEFAULT 0,
    meal_time LowCardinality(String) DEFAULT '',
    food_type String DEFAULT '',
    reason LowCardinality(String) DEFAULT '',
    total_sleep Float64 DEFAULT 0,
    asleep Float64 DEFAULT 0,
    core Float64 DEFAULT 0,
    deep Float64 DEFAULT 0,
    rem Float64 DEFAULT 0,
    awake Float64 DEFAULT 0,
    in_bed Float64 DEFAULT 0,
    sleep_start Nullable(DateTime('UTC')),
    sleep_end Nullable(DateTime('UTC')),
    in_bed_start Nullable(DateTime('UTC')),
    in_bed_end Nullable(DateTime('UTC')),
    sleep_source LowCardinality(String) DEFAULT '',
    in_bed_source LowCardinality(String) DEFAULT '',
    extra Map(String, Float64)
) ENGINE = ReplacingMergeTree()
ORDER BY (metric_name, timestamp, source, start);

INSERT INTO ${database}.metrics_v3
    (timestamp, metric_name, metric_unit, start, end, qty, min, avg, max,
     asleep, in_bed, sleep_source, in_bed_source)
SELECT timestamp, metric_name, metric_unit, timestamp, timestamp, qty, min, avg, max,
       asleep, in_bed, sleep_source, in_bed_source
FROM ${database}.metrics;

EXCHANGE TABLES ${database}.metrics AND ${database}.metrics_v3;
DROP TABLE ${database}.metrics_v3;

-- workouts: version 2 fields
ALTER TABLE ${database}.workouts
    ADD COLUMN IF NOT EXISTS duration Float64 DEFAULT 0,
    ADD COLUMN IF NOT EXISTS source_name LowCardinality(String) DEFAULT '',
    ADD COLUMN IF NOT EXISTS source_identifier LowCardinality(String) DEFAULT '',
    ADD COLUMN IF NOT EXISTS location LowCardinality(String) DEFAULT '',
    ADD COLUMN IF NOT EXISTS is_indoor Nullable(Bool),
    ADD COLUMN IF NOT EXISTS total_energy_qty Float64 DEFAULT 0,
    ADD COLUMN IF NOT EXISTS total_energy_units LowCardinality(String) DEFAULT '',
    ADD COLUMN IF NOT EXISTS elevation_up_qty Float64 DEFAULT 0,
    ADD COLUMN IF NOT EXISTS elevation_down_qty Float64 DEFAULT 0,
    ADD COLUMN IF NOT EXISTS elevation_units LowCardinality(String) DEFAULT '',
    ADD COLUMN IF NOT EXISTS heart_rate_min Float64 DEFAULT 0,
    ADD COLUMN IF NOT EXISTS heart_rate_avg Float64 DEFAULT 0,
    ADD COLUMN IF NOT EXISTS heart_rate_max Float64 DEFAULT 0,
    ADD COLUMN IF NOT EXISTS effort_score Float64 DEFAULT 0,
    ADD COLUMN IF NOT EXISTS stroke_style LowCardinality(String) DEFAULT '',
    ADD COLUMN IF NOT EXISTS salinity LowCardinality(String) DEFAULT '',
    ADD COLUMN IF NOT EXISTS swolf_score Float64 DEFAULT 0,
    -- every other {qty, units} field (speed, avgSpeed, lapLength, stepCadence, ...)
    ADD COLUMN IF NOT EXISTS quantities Map(String, Float64),
    ADD COLUMN IF NOT EXISTS quantity_units Map(String, String),
    ADD COLUMN IF NOT EXISTS metadata String DEFAULT '';

-- the remaining workout time series (basalEnergy, cyclingPower, swimStroke, ...)
CREATE TABLE IF NOT EXISTS ${database}.workout_series (
    workout_id UUID,
    series LowCardinality(String),
    timestamp DateTime('UTC'),
    qty Float64,
    units LowCardinality(String),
    source LowCardinality(String)
) ENGINE = ReplacingMergeTree()
ORDER BY (workout_id, series, timestamp);

ALTER TABLE ${database}.state_of_mind
    ADD COLUMN IF NOT EXISTS metadata Map(String, String);

CREATE TABLE IF NOT EXISTS ${database}.symptoms (
    start DateTime('UTC'),
    end DateTime('UTC'),
    name LowCardinality(String),
    severity LowCardinality(String),
    cycle_start Bool DEFAULT false,
    user_entered Bool DEFAULT false,
    source LowCardinality(String) DEFAULT ''
) ENGINE = ReplacingMergeTree()
ORDER BY (name, start, source);

CREATE TABLE IF NOT EXISTS ${database}.medications (
    display_text String,
    nickname String DEFAULT '',
    start DateTime('UTC'),
    end Nullable(DateTime('UTC')),
    scheduled_date Nullable(DateTime('UTC')),
    status LowCardinality(String),
    is_archived Bool DEFAULT false,
    dosage Nullable(Float64),
    scheduled_dosage Nullable(Float64),
    units LowCardinality(String) DEFAULT '',
    codings Array(Tuple(code String, system String, version String))
) ENGINE = ReplacingMergeTree()
ORDER BY (display_text, start);

CREATE TABLE IF NOT EXISTS ${database}.cycle_tracking (
    start DateTime('UTC'),
    end DateTime('UTC'),
    name LowCardinality(String),
    value LowCardinality(String) DEFAULT '',
    is_cycle_start Bool DEFAULT false
) ENGINE = ReplacingMergeTree()
ORDER BY (name, start);

CREATE TABLE IF NOT EXISTS ${database}.heart_rate_notifications (
    id UUID,
    notification LowCardinality(String),
    start DateTime('UTC'),
    end DateTime('UTC'),
    threshold Nullable(Float64),
    source_name LowCardinality(String) DEFAULT '',
    source_identifier LowCardinality(String) DEFAULT ''
) ENGINE = ReplacingMergeTree()
ORDER BY id;

CREATE TABLE IF NOT EXISTS ${database}.heart_rate_notification_data (
    notification_id UUID,
    start DateTime64(3, 'UTC'),
    end DateTime64(3, 'UTC'),
    qty Float64,
    units LowCardinality(String)
) ENGINE = ReplacingMergeTree()
ORDER BY (notification_id, start);
