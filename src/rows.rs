//! Payload → table rows. Pure functions, so the mapping is unit-tested without
//! a database. Entries missing the fields their table is keyed on are skipped.

use chrono::{DateTime, Utc};
use clickhouse::Row;
use serde::Serialize;
use serde_json::Value;
use uuid::Uuid;

use crate::payload::*;
use crate::time;

/// Namespace for ids derived from record content, so re-uploads replace rows.
const NS: Uuid = Uuid::from_u128(0x6c1f_3a52_9d0e_4b7a_8f21_57c4_d0a9_e3b1);

fn derive_id(parts: &[&str]) -> Uuid {
    Uuid::new_v5(&NS, parts.join("|").as_bytes())
}

/// The app's ids are UUIDs; anything else is hashed into one.
fn uuid_or_derive(id: Option<&String>, fallback: &[&str]) -> Uuid {
    match id {
        Some(s) => Uuid::parse_str(s).unwrap_or_else(|_| derive_id(&[s])),
        None => derive_id(fallback),
    }
}

fn s(v: &Option<String>) -> String {
    v.clone().unwrap_or_default()
}

fn value_to_string(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

mod dt {
    pub use clickhouse::serde::chrono::datetime;
    pub use clickhouse::serde::chrono::datetime64::{millis, nanos};
}

#[derive(Row, Serialize, Debug, PartialEq)]
pub struct MetricRow {
    #[serde(with = "dt::datetime")]
    pub timestamp: DateTime<Utc>,
    pub metric_name: String,
    pub metric_unit: String,
    pub source: String,
    #[serde(with = "dt::datetime")]
    pub start: DateTime<Utc>,
    #[serde(with = "dt::datetime")]
    pub end: DateTime<Utc>,
    pub qty: f64,
    pub min: f64,
    pub avg: f64,
    pub max: f64,
    pub value: String,
    pub systolic: f64,
    pub diastolic: f64,
    pub meal_time: String,
    pub food_type: String,
    pub reason: String,
    pub total_sleep: f64,
    pub asleep: f64,
    pub core: f64,
    pub deep: f64,
    pub rem: f64,
    pub awake: f64,
    pub in_bed: f64,
    #[serde(with = "dt::datetime::option")]
    pub sleep_start: Option<DateTime<Utc>>,
    #[serde(with = "dt::datetime::option")]
    pub sleep_end: Option<DateTime<Utc>>,
    #[serde(with = "dt::datetime::option")]
    pub in_bed_start: Option<DateTime<Utc>>,
    #[serde(with = "dt::datetime::option")]
    pub in_bed_end: Option<DateTime<Utc>>,
    pub sleep_source: String,
    pub in_bed_source: String,
    pub extra: Vec<(String, f64)>,
}

pub fn metric_rows(metrics: &[Metric]) -> Vec<MetricRow> {
    let mut rows = Vec::new();
    for m in metrics {
        for x in &m.data {
            let Some(timestamp) = time::parse_opt(x.date.as_ref()) else {
                continue;
            };
            let start =
                time::parse_opt(x.start_date.as_ref().or(x.start.as_ref())).unwrap_or(timestamp);
            let end = time::parse_opt(x.end_date.as_ref().or(x.end.as_ref())).unwrap_or(timestamp);
            let mut extra: Vec<(String, f64)> = x
                .extra
                .iter()
                .filter_map(|(k, v)| v.as_f64().map(|n| (k.clone(), n)))
                .collect();
            extra.sort_by(|a, b| a.0.cmp(&b.0));
            rows.push(MetricRow {
                timestamp,
                metric_name: m.name.clone(),
                metric_unit: m.units.clone(),
                source: s(&x.source),
                start,
                end,
                qty: x.qty.unwrap_or_default(),
                min: x.min.unwrap_or_default(),
                avg: x.avg.unwrap_or_default(),
                max: x.max.unwrap_or_default(),
                value: x.value.as_ref().map(value_to_string).unwrap_or_default(),
                systolic: x.systolic.unwrap_or_default(),
                diastolic: x.diastolic.unwrap_or_default(),
                meal_time: s(&x.meal_time),
                food_type: s(&x.food_type),
                reason: s(&x.reason),
                total_sleep: x.total_sleep.unwrap_or_default(),
                asleep: x.asleep.unwrap_or_default(),
                core: x.core.unwrap_or_default(),
                deep: x.deep.unwrap_or_default(),
                rem: x.rem.unwrap_or_default(),
                awake: x.awake.unwrap_or_default(),
                in_bed: x.in_bed.unwrap_or_default(),
                sleep_start: time::parse_opt(x.sleep_start.as_ref()),
                sleep_end: time::parse_opt(x.sleep_end.as_ref()),
                in_bed_start: time::parse_opt(x.in_bed_start.as_ref()),
                in_bed_end: time::parse_opt(x.in_bed_end.as_ref()),
                sleep_source: s(&x.sleep_source),
                in_bed_source: s(&x.in_bed_source),
                extra,
            });
        }
    }
    rows
}

#[derive(Row, Serialize, Debug)]
pub struct WorkoutRow {
    #[serde(with = "clickhouse::serde::uuid")]
    pub id: Uuid,
    pub name: String,
    #[serde(with = "dt::datetime")]
    pub start: DateTime<Utc>,
    #[serde(with = "dt::datetime")]
    pub end: DateTime<Utc>,
    pub duration: f64,
    pub source_name: String,
    pub source_identifier: String,
    pub location: String,
    pub is_indoor: Option<bool>,
    pub active_energy_qty: f64,
    pub active_energy_units: String,
    pub total_energy_qty: f64,
    pub total_energy_units: String,
    pub distance_qty: f64,
    pub distance_units: String,
    pub intensity_qty: f64,
    pub intensity_units: String,
    pub humidity_qty: f64,
    pub humidity_units: String,
    pub temperature_qty: f64,
    pub temperature_units: String,
    pub elevation_up_qty: f64,
    pub elevation_down_qty: f64,
    pub elevation_units: String,
    pub heart_rate_min: f64,
    pub heart_rate_avg: f64,
    pub heart_rate_max: f64,
    pub effort_score: f64,
    pub stroke_style: String,
    pub salinity: String,
    pub swolf_score: f64,
    pub quantities: Vec<(String, f64)>,
    pub quantity_units: Vec<(String, String)>,
    pub metadata: String,
}

#[derive(Row, Serialize, Debug)]
pub struct RouteRow {
    #[serde(with = "clickhouse::serde::uuid")]
    pub workout_id: Uuid,
    #[serde(with = "dt::datetime")]
    pub timestamp: DateTime<Utc>,
    pub lat: f64,
    pub lon: f64,
    pub altitude: f64,
    pub course: f64,
    pub vertical_accuracy: f64,
    pub horizontal_accuracy: f64,
    pub course_accuracy: f64,
    pub speed: f64,
    pub speed_accuracy: f64,
}

#[derive(Row, Serialize, Debug)]
pub struct HeartRateRow {
    #[serde(with = "clickhouse::serde::uuid")]
    pub workout_id: Uuid,
    #[serde(with = "dt::datetime")]
    pub timestamp: DateTime<Utc>,
    pub min: f64,
    pub max: f64,
    pub avg: f64,
    pub units: String,
    pub source: String,
}

#[derive(Row, Serialize, Debug)]
pub struct SeriesRow {
    #[serde(with = "clickhouse::serde::uuid")]
    pub workout_id: Uuid,
    #[serde(with = "dt::datetime")]
    pub timestamp: DateTime<Utc>,
    pub qty: f64,
    pub units: String,
    pub source: String,
}

#[derive(Row, Serialize, Debug)]
pub struct NamedSeriesRow {
    #[serde(with = "clickhouse::serde::uuid")]
    pub workout_id: Uuid,
    pub series: String,
    #[serde(with = "dt::datetime")]
    pub timestamp: DateTime<Utc>,
    pub qty: f64,
    pub units: String,
    pub source: String,
}

#[derive(Default)]
pub struct WorkoutRows {
    pub workouts: Vec<WorkoutRow>,
    pub routes: Vec<RouteRow>,
    pub heart_rate_data: Vec<HeartRateRow>,
    pub heart_rate_recovery: Vec<HeartRateRow>,
    pub step_count: Vec<SeriesRow>,
    pub walking_running_distance: Vec<SeriesRow>,
    pub active_energy: Vec<SeriesRow>,
    pub series: Vec<NamedSeriesRow>,
}

fn qty(q: &Option<QtyUnit>) -> (f64, String) {
    q.as_ref()
        .map(|q| (q.qty.unwrap_or_default(), s(&q.units)))
        .unwrap_or_default()
}

fn series_rows(id: Uuid, start: DateTime<Utc>, points: &[SeriesPoint], out: &mut Vec<SeriesRow>) {
    for p in points {
        out.push(SeriesRow {
            workout_id: id,
            timestamp: time::parse_opt(p.date.as_ref()).unwrap_or(start),
            qty: p.qty.unwrap_or_default(),
            units: s(&p.units),
            source: s(&p.source),
        });
    }
}

fn heart_rate_rows(
    id: Uuid,
    start: DateTime<Utc>,
    points: &[HeartRatePoint],
    out: &mut Vec<HeartRateRow>,
) {
    for p in points {
        // Version 1 sends one `qty` per point instead of Min/Avg/Max.
        let avg = p.avg.or(p.qty).unwrap_or_default();
        out.push(HeartRateRow {
            workout_id: id,
            timestamp: time::parse_opt(p.date.as_ref()).unwrap_or(start),
            min: p.min.or(p.qty).unwrap_or_default(),
            max: p.max.or(p.qty).unwrap_or_default(),
            avg,
            units: s(&p.units),
            source: s(&p.source),
        });
    }
}

fn is_series(v: &Value) -> bool {
    v.as_array()
        .is_some_and(|a| !a.is_empty() && a.iter().all(|p| p.get("qty").is_some()))
}

pub fn workout_rows(workouts: &[Workout]) -> WorkoutRows {
    let mut out = WorkoutRows::default();
    for w in workouts {
        let (Some(start), Some(end)) = (
            time::parse_opt(w.start.as_ref()),
            time::parse_opt(w.end.as_ref()),
        ) else {
            continue;
        };
        let name = s(&w.name);
        let id = uuid_or_derive(w.id.as_ref(), &[&name, &start.to_rfc3339()]);

        // Version 1 sends activeEnergy as a total, version 2 as a series.
        let mut active_energy_total = w.active_energy_burned.clone();
        match &w.active_energy {
            Some(v) if v.is_array() => {
                let points: Vec<SeriesPoint> =
                    serde_json::from_value(v.clone()).unwrap_or_default();
                series_rows(id, start, &points, &mut out.active_energy);
            }
            Some(v) if active_energy_total.is_none() => {
                active_energy_total = serde_json::from_value(v.clone()).ok();
            }
            _ => {}
        }

        let mut quantities = Vec::new();
        let mut quantity_units = Vec::new();
        let mut keys: Vec<&String> = w.extra.keys().collect();
        keys.sort();
        for key in keys {
            let v = &w.extra[key];
            if is_series(v) {
                let points: Vec<SeriesPoint> =
                    serde_json::from_value(v.clone()).unwrap_or_default();
                for p in points {
                    out.series.push(NamedSeriesRow {
                        workout_id: id,
                        series: key.clone(),
                        timestamp: time::parse_opt(p.date.as_ref()).unwrap_or(start),
                        qty: p.qty.unwrap_or_default(),
                        units: s(&p.units),
                        source: s(&p.source),
                    });
                }
            } else if let Some(n) = v.get("qty").and_then(Value::as_f64) {
                quantities.push((key.clone(), n));
                if let Some(u) = v.get("units").and_then(Value::as_str) {
                    quantity_units.push((key.clone(), u.to_string()));
                }
            }
        }

        let (active_energy_qty, active_energy_units) = qty(&active_energy_total);
        let (total_energy_qty, total_energy_units) = qty(&w.total_energy);
        let (distance_qty, distance_units) = qty(&w.distance);
        let (intensity_qty, intensity_units) = qty(&w.intensity);
        let (humidity_qty, humidity_units) = qty(&w.humidity);
        let (temperature_qty, temperature_units) = qty(&w.temperature);
        let (elevation_up_qty, up_units) = qty(&w.elevation_up);
        let (elevation_down_qty, down_units) = qty(&w.elevation_down);
        let hr = w.heart_rate.as_ref();
        let hr_part = |f: fn(&HeartRateSummary) -> &Option<QtyUnit>| {
            hr.and_then(|h| f(h).as_ref()).and_then(|q| q.qty)
        };
        let source = w.source.as_ref();

        out.workouts.push(WorkoutRow {
            id,
            name,
            start,
            end,
            duration: w
                .duration
                .unwrap_or_else(|| (end - start).num_milliseconds() as f64 / 1000.0),
            source_name: source.map(|x| s(&x.name)).unwrap_or_default(),
            source_identifier: source.map(|x| s(&x.identifier)).unwrap_or_default(),
            location: s(&w.location),
            is_indoor: w.is_indoor,
            active_energy_qty,
            active_energy_units,
            total_energy_qty,
            total_energy_units,
            distance_qty,
            distance_units,
            intensity_qty,
            intensity_units,
            humidity_qty,
            humidity_units,
            temperature_qty,
            temperature_units,
            elevation_up_qty,
            elevation_down_qty,
            elevation_units: if up_units.is_empty() {
                down_units
            } else {
                up_units
            },
            heart_rate_min: hr_part(|h| &h.min).unwrap_or_default(),
            heart_rate_avg: hr_part(|h| &h.avg)
                .or(w.avg_heart_rate.as_ref().and_then(|q| q.qty))
                .unwrap_or_default(),
            heart_rate_max: hr_part(|h| &h.max)
                .or(w.max_heart_rate.as_ref().and_then(|q| q.qty))
                .unwrap_or_default(),
            effort_score: qty(&w.effort_score).0,
            stroke_style: s(&w.stroke_style),
            salinity: s(&w.salinity),
            swolf_score: w.swolf_score.unwrap_or_default(),
            quantities,
            quantity_units,
            metadata: w
                .metadata
                .as_ref()
                .map(Value::to_string)
                .unwrap_or_default(),
        });

        for r in &w.route {
            out.routes.push(RouteRow {
                workout_id: id,
                timestamp: time::parse_opt(r.timestamp.as_ref()).unwrap_or(start),
                lat: r.latitude.unwrap_or_default(),
                lon: r.longitude.unwrap_or_default(),
                altitude: r.altitude.unwrap_or_default(),
                course: r.course.unwrap_or_default(),
                vertical_accuracy: r.vertical_accuracy.unwrap_or_default(),
                horizontal_accuracy: r.horizontal_accuracy.unwrap_or_default(),
                course_accuracy: r.course_accuracy.unwrap_or_default(),
                speed: r.speed.unwrap_or_default(),
                speed_accuracy: r.speed_accuracy.unwrap_or_default(),
            });
        }
        heart_rate_rows(id, start, &w.heart_rate_data, &mut out.heart_rate_data);
        heart_rate_rows(
            id,
            start,
            &w.heart_rate_recovery,
            &mut out.heart_rate_recovery,
        );
        series_rows(id, start, &w.step_count, &mut out.step_count);
        series_rows(
            id,
            start,
            &w.walking_and_running_distance,
            &mut out.walking_running_distance,
        );
    }
    out
}

#[derive(Row, Serialize, Debug)]
pub struct StateOfMindRow {
    #[serde(with = "clickhouse::serde::uuid")]
    pub id: Uuid,
    #[serde(with = "dt::datetime")]
    pub start: DateTime<Utc>,
    #[serde(with = "dt::datetime")]
    pub end: DateTime<Utc>,
    pub valence: f64,
    pub valence_classification: String,
    pub kind: String,
    pub labels: Vec<String>,
    pub associations: Vec<String>,
    pub metadata: Vec<(String, String)>,
}

pub fn state_of_mind_rows(items: &[StateOfMind]) -> Vec<StateOfMindRow> {
    items
        .iter()
        .filter_map(|x| {
            let start = time::parse_opt(x.start.as_ref())?;
            let end = time::parse_opt(x.end.as_ref()).unwrap_or(start);
            let kind = s(&x.kind);
            let mut metadata: Vec<(String, String)> = x
                .metadata
                .iter()
                .map(|(k, v)| (k.clone(), value_to_string(v)))
                .collect();
            metadata.sort();
            Some(StateOfMindRow {
                id: uuid_or_derive(x.id.as_ref(), &[&kind, &start.to_rfc3339()]),
                start,
                end,
                valence: x.valence.unwrap_or_default(),
                valence_classification: s(&x.valence_classification),
                kind,
                labels: x.labels.clone(),
                associations: x.associations.clone(),
                metadata,
            })
        })
        .collect()
}

#[derive(Row, Serialize, Debug)]
pub struct EcgRow {
    #[serde(with = "clickhouse::serde::uuid")]
    pub id: Uuid,
    pub classification: String,
    pub source: String,
    pub average_heart_rate: f64,
    #[serde(with = "dt::datetime")]
    pub start: DateTime<Utc>,
    #[serde(with = "dt::datetime")]
    pub end: DateTime<Utc>,
    pub number_of_voltage_measurements: u32,
    pub sampling_frequency: u32,
}

#[derive(Row, Serialize, Debug)]
pub struct EcgVoltageRow {
    #[serde(with = "clickhouse::serde::uuid")]
    pub ecg_id: Uuid,
    pub sample_index: u32,
    #[serde(with = "dt::nanos")]
    pub timestamp: DateTime<Utc>,
    pub voltage: f64,
    pub units: String,
}

pub fn ecg_rows(items: &[Ecg]) -> (Vec<EcgRow>, Vec<EcgVoltageRow>) {
    let mut ecg = Vec::new();
    let mut voltages = Vec::new();
    for e in items {
        let (Some(start), Some(end)) = (
            time::parse_opt(e.start.as_ref()),
            time::parse_opt(e.end.as_ref()),
        ) else {
            continue;
        };
        // An ECG has no id of its own: the recording window and device identify it.
        let id = derive_id(&[
            "ecg",
            &start.to_rfc3339(),
            &end.to_rfc3339(),
            e.source.as_deref().unwrap_or_default(),
        ]);
        ecg.push(EcgRow {
            id,
            classification: s(&e.classification),
            source: s(&e.source),
            average_heart_rate: e.average_heart_rate.unwrap_or_default(),
            start,
            end,
            number_of_voltage_measurements: e
                .number_of_voltage_measurements
                .unwrap_or(e.voltage_measurements.len() as u32),
            sampling_frequency: e.sampling_frequency.unwrap_or_default(),
        });
        let mut index = 0u32;
        for v in &e.voltage_measurements {
            let (Some(ts), Some(voltage)) = (v.date.and_then(time::from_epoch_seconds), v.voltage)
            else {
                continue;
            };
            voltages.push(EcgVoltageRow {
                ecg_id: id,
                sample_index: index,
                timestamp: ts,
                voltage,
                units: s(&v.units),
            });
            index += 1;
        }
    }
    (ecg, voltages)
}

#[derive(Row, Serialize, Debug)]
pub struct SymptomRow {
    #[serde(with = "dt::datetime")]
    pub start: DateTime<Utc>,
    #[serde(with = "dt::datetime")]
    pub end: DateTime<Utc>,
    pub name: String,
    pub severity: String,
    pub cycle_start: bool,
    pub user_entered: bool,
    pub source: String,
}

pub fn symptom_rows(items: &[Symptom]) -> Vec<SymptomRow> {
    items
        .iter()
        .filter_map(|x| {
            let start = time::parse_opt(x.start.as_ref())?;
            Some(SymptomRow {
                start,
                end: time::parse_opt(x.end.as_ref()).unwrap_or(start),
                name: x.name.clone()?,
                severity: s(&x.severity),
                cycle_start: x.cycle_start.unwrap_or_default(),
                user_entered: x.user_entered.unwrap_or_default(),
                source: s(&x.source),
            })
        })
        .collect()
}

#[derive(Row, Serialize, Debug)]
pub struct MedicationRow {
    pub display_text: String,
    pub nickname: String,
    #[serde(with = "dt::datetime")]
    pub start: DateTime<Utc>,
    #[serde(with = "dt::datetime::option")]
    pub end: Option<DateTime<Utc>>,
    #[serde(with = "dt::datetime::option")]
    pub scheduled_date: Option<DateTime<Utc>>,
    pub status: String,
    pub is_archived: bool,
    pub dosage: Option<f64>,
    pub scheduled_dosage: Option<f64>,
    pub units: String,
    pub codings: Vec<(String, String, String)>,
}

pub fn medication_rows(items: &[Medication]) -> Vec<MedicationRow> {
    items
        .iter()
        .filter_map(|x| {
            Some(MedicationRow {
                display_text: x.display_text.clone()?,
                nickname: s(&x.nickname),
                start: time::parse_opt(x.start.as_ref())?,
                end: time::parse_opt(x.end.as_ref()),
                scheduled_date: time::parse_opt(x.scheduled_date.as_ref()),
                status: s(&x.status),
                is_archived: x.is_archived.unwrap_or_default(),
                dosage: x.dosage,
                scheduled_dosage: x.scheduled_dosage,
                units: s(&x.units),
                codings: x
                    .codings
                    .iter()
                    .map(|c| (s(&c.code), s(&c.system), s(&c.version)))
                    .collect(),
            })
        })
        .collect()
}

#[derive(Row, Serialize, Debug)]
pub struct CycleTrackingRow {
    #[serde(with = "dt::datetime")]
    pub start: DateTime<Utc>,
    #[serde(with = "dt::datetime")]
    pub end: DateTime<Utc>,
    pub name: String,
    pub value: String,
    pub is_cycle_start: bool,
}

pub fn cycle_tracking_rows(items: &[CycleTracking]) -> Vec<CycleTrackingRow> {
    items
        .iter()
        .filter_map(|x| {
            let start = time::parse_opt(x.start.as_ref())?;
            Some(CycleTrackingRow {
                start,
                end: time::parse_opt(x.end.as_ref()).unwrap_or(start),
                name: x.name.clone()?,
                value: s(&x.value),
                is_cycle_start: x.is_cycle_start.unwrap_or_default(),
            })
        })
        .collect()
}

#[derive(Row, Serialize, Debug)]
pub struct HeartRateNotificationRow {
    #[serde(with = "clickhouse::serde::uuid")]
    pub id: Uuid,
    pub notification: String,
    #[serde(with = "dt::datetime")]
    pub start: DateTime<Utc>,
    #[serde(with = "dt::datetime")]
    pub end: DateTime<Utc>,
    pub threshold: Option<f64>,
    pub source_name: String,
    pub source_identifier: String,
}

#[derive(Row, Serialize, Debug)]
pub struct HeartRateNotificationDataRow {
    #[serde(with = "clickhouse::serde::uuid")]
    pub notification_id: Uuid,
    #[serde(with = "dt::millis")]
    pub start: DateTime<Utc>,
    #[serde(with = "dt::millis")]
    pub end: DateTime<Utc>,
    pub qty: f64,
    pub units: String,
}

pub fn heart_rate_notification_rows(
    items: &[HeartRateNotification],
) -> (
    Vec<HeartRateNotificationRow>,
    Vec<HeartRateNotificationDataRow>,
) {
    let mut notes = Vec::new();
    let mut data = Vec::new();
    for n in items {
        let (Some(kind), Some(start)) = (
            n.heart_notification.clone(),
            time::parse_opt(n.start.as_ref()),
        ) else {
            continue;
        };
        let id = derive_id(&["hrn", &kind, &start.to_rfc3339()]);
        let source = n.source.as_ref();
        notes.push(HeartRateNotificationRow {
            id,
            notification: kind,
            start,
            end: time::parse_opt(n.end.as_ref()).unwrap_or(start),
            threshold: n.threshold,
            source_name: source.map(|x| s(&x.name)).unwrap_or_default(),
            source_identifier: source.map(|x| s(&x.identifier)).unwrap_or_default(),
        });
        for p in &n.heart_rate_data {
            let Some(ps) = p.start.and_then(time::from_epoch_seconds) else {
                continue;
            };
            data.push(HeartRateNotificationDataRow {
                notification_id: id,
                start: ps,
                end: p.end.and_then(time::from_epoch_seconds).unwrap_or(ps),
                qty: p.qty.unwrap_or_default(),
                units: s(&p.units),
            });
        }
    }
    (notes, data)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::payload;

    fn load(name: &str) -> Export {
        let path = format!("{}/tests/fixtures/{name}", env!("CARGO_MANIFEST_DIR"));
        payload::parse(&std::fs::read(path).unwrap()).unwrap()
    }

    #[test]
    fn v2_metrics() {
        let rows = metric_rows(&load("export_v2.json").metrics);
        assert_eq!(rows.len(), 6);
        // Two sources at the same minute stay two rows (source is in the key).
        assert_ne!(rows[0].source, rows[1].source);
        assert_eq!(rows[0].timestamp, rows[1].timestamp);
        assert_eq!(rows[2].avg, 70.0);
        assert_eq!((rows[3].systolic, rows[3].diastolic), (120.0, 80.0));
        assert_eq!(rows[4].value, "Deep");
        assert_ne!(rows[4].start, rows[4].timestamp);
        assert_eq!(
            rows[5].extra,
            vec![("Protection Used".into(), 1.0), ("Unspecified".into(), 0.0)]
        );
    }

    #[test]
    fn v2_workout() {
        let w = workout_rows(&load("export_v2.json").workouts);
        let row = &w.workouts[0];
        assert_eq!(row.id.to_string(), "8f0d2e86-5d4a-4c1b-9a3b-2b0e7e1a6c11");
        assert_eq!(row.heart_rate_avg, 150.0);
        assert_eq!(row.is_indoor, Some(false));
        assert_eq!(row.quantities, vec![("avgSpeed".into(), 10.2)]);
        assert_eq!(w.active_energy.len(), 1);
        assert_eq!(w.series.len(), 1);
        assert_eq!(w.series[0].series, "basalEnergy");
        assert_eq!(w.routes[0].lat, 13.7);
        assert_eq!(w.heart_rate_data[0].avg, 110.0);
    }

    #[test]
    fn v1_workout() {
        let export = load("export_v1.json");
        let w = workout_rows(&export.workouts);
        let row = &w.workouts[0];
        assert_eq!(row.active_energy_qty, 120.0);
        assert_eq!(row.total_energy_qty, 150.0);
        assert_eq!(row.duration, 1800.0);
        assert_eq!(w.routes[0].lon, -122.4);
        assert_eq!(w.heart_rate_data[0].avg, 95.0);
        // No id in v1: derived, and stable across uploads.
        assert_eq!(row.id, workout_rows(&export.workouts).workouts[0].id);
    }

    #[test]
    fn other_types() {
        let e = load("export_v2.json");
        let som = state_of_mind_rows(&e.state_of_mind);
        assert_eq!(som[0].labels, vec!["calm", "it's fine"]);
        let (ecg, volts) = ecg_rows(&e.ecg);
        assert_eq!(ecg[0].number_of_voltage_measurements, 2);
        assert_eq!(volts[1].sample_index, 1);
        assert_eq!(symptom_rows(&e.symptoms).len(), 1);
        assert_eq!(medication_rows(&e.medications)[0].codings[0].0, "5640");
        assert!(cycle_tracking_rows(&e.cycle_tracking)[0].is_cycle_start);
        let (n, d) = heart_rate_notification_rows(&e.heart_rate_notifications);
        assert_eq!((n.len(), d.len()), (1, 1));
        assert_eq!(d[0].notification_id, n[0].id);
    }
}
