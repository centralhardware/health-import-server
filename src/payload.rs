//! Health Auto Export request body, as documented at
//! https://help.healthyapps.dev/en/health-auto-export/export-format (2026-10-31).
//! Both workout format versions are accepted. Fields the store does not map
//! explicitly land in the `extra` maps and are still kept where possible.

use std::collections::HashMap;

use serde::Deserialize;
use serde_json::Value;

#[derive(Deserialize)]
pub struct ExportWrapper {
    pub data: Export,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
pub struct Export {
    pub metrics: Vec<Metric>,
    pub workouts: Vec<Workout>,
    pub state_of_mind: Vec<StateOfMind>,
    pub ecg: Vec<Ecg>,
    pub symptoms: Vec<Symptom>,
    pub medications: Vec<Medication>,
    pub cycle_tracking: Vec<CycleTracking>,
    pub heart_rate_notifications: Vec<HeartRateNotification>,
}

impl Export {
    pub fn total_samples(&self) -> usize {
        self.metrics.iter().map(|m| m.data.len()).sum()
    }
}

#[derive(Deserialize)]
pub struct Metric {
    pub name: String,
    #[serde(default)]
    pub units: String,
    #[serde(default)]
    pub data: Vec<Sample>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
pub struct Sample {
    pub date: Option<String>,
    pub start: Option<String>,
    pub end: Option<String>,
    pub start_date: Option<String>,
    pub end_date: Option<String>,
    pub source: Option<String>,
    pub qty: Option<f64>,
    #[serde(rename = "Min")]
    pub min: Option<f64>,
    #[serde(rename = "Avg")]
    pub avg: Option<f64>,
    #[serde(rename = "Max")]
    pub max: Option<f64>,
    pub value: Option<Value>,
    pub systolic: Option<f64>,
    pub diastolic: Option<f64>,
    pub meal_time: Option<String>,
    pub food_type: Option<String>,
    pub reason: Option<String>,
    pub total_sleep: Option<f64>,
    pub asleep: Option<f64>,
    pub core: Option<f64>,
    pub deep: Option<f64>,
    pub rem: Option<f64>,
    pub awake: Option<f64>,
    pub in_bed: Option<f64>,
    pub sleep_start: Option<String>,
    pub sleep_end: Option<String>,
    pub in_bed_start: Option<String>,
    pub in_bed_end: Option<String>,
    pub sleep_source: Option<String>,
    pub in_bed_source: Option<String>,
    /// e.g. sexual_activity's "Protection Used" counts.
    #[serde(flatten)]
    pub extra: HashMap<String, Value>,
}

#[derive(Deserialize, Default, Clone)]
#[serde(default)]
pub struct QtyUnit {
    pub qty: Option<f64>,
    pub units: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
pub struct Source {
    pub name: Option<String>,
    pub identifier: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
pub struct HeartRateSummary {
    pub min: Option<QtyUnit>,
    pub avg: Option<QtyUnit>,
    pub max: Option<QtyUnit>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
pub struct SeriesPoint {
    pub date: Option<String>,
    pub qty: Option<f64>,
    pub units: Option<String>,
    pub source: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
pub struct HeartRatePoint {
    pub date: Option<String>,
    #[serde(rename = "Min")]
    pub min: Option<f64>,
    #[serde(rename = "Avg")]
    pub avg: Option<f64>,
    #[serde(rename = "Max")]
    pub max: Option<f64>,
    /// Version 1 sends a single `qty` per point.
    pub qty: Option<f64>,
    pub units: Option<String>,
    pub source: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
pub struct RoutePoint {
    #[serde(alias = "lat")]
    pub latitude: Option<f64>,
    #[serde(alias = "lon")]
    pub longitude: Option<f64>,
    pub altitude: Option<f64>,
    pub timestamp: Option<String>,
    pub course: Option<f64>,
    pub vertical_accuracy: Option<f64>,
    pub horizontal_accuracy: Option<f64>,
    pub course_accuracy: Option<f64>,
    pub speed: Option<f64>,
    pub speed_accuracy: Option<f64>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
pub struct Workout {
    pub id: Option<String>,
    pub name: Option<String>,
    pub start: Option<String>,
    pub end: Option<String>,
    pub duration: Option<f64>,
    pub source: Option<Source>,
    pub location: Option<String>,
    pub is_indoor: Option<bool>,
    pub active_energy_burned: Option<QtyUnit>,
    pub total_energy: Option<QtyUnit>,
    pub distance: Option<QtyUnit>,
    pub intensity: Option<QtyUnit>,
    pub humidity: Option<QtyUnit>,
    pub temperature: Option<QtyUnit>,
    pub elevation_up: Option<QtyUnit>,
    pub elevation_down: Option<QtyUnit>,
    pub heart_rate: Option<HeartRateSummary>,
    pub avg_heart_rate: Option<QtyUnit>,
    pub max_heart_rate: Option<QtyUnit>,
    pub effort_score: Option<QtyUnit>,
    pub stroke_style: Option<String>,
    pub salinity: Option<String>,
    pub swolf_score: Option<f64>,
    pub route: Vec<RoutePoint>,
    pub heart_rate_data: Vec<HeartRatePoint>,
    pub heart_rate_recovery: Vec<HeartRatePoint>,
    pub step_count: Vec<SeriesPoint>,
    pub walking_and_running_distance: Vec<SeriesPoint>,
    /// A time series in version 2, a `{qty, units}` total in version 1.
    pub active_energy: Option<Value>,
    pub metadata: Option<Value>,
    /// Every other `{qty, units}` total and every other `[{date, qty}]` series.
    #[serde(flatten)]
    pub extra: HashMap<String, Value>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
pub struct StateOfMind {
    pub id: Option<String>,
    pub valence: Option<f64>,
    pub valence_classification: Option<String>,
    pub labels: Vec<String>,
    pub associations: Vec<String>,
    pub start: Option<String>,
    pub end: Option<String>,
    pub kind: Option<String>,
    pub metadata: HashMap<String, Value>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
pub struct Ecg {
    pub classification: Option<String>,
    pub voltage_measurements: Vec<EcgVoltage>,
    pub source: Option<String>,
    pub average_heart_rate: Option<f64>,
    pub start: Option<String>,
    pub end: Option<String>,
    pub number_of_voltage_measurements: Option<u32>,
    pub sampling_frequency: Option<u32>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
pub struct EcgVoltage {
    /// Unix epoch seconds with a fraction.
    pub date: Option<f64>,
    pub voltage: Option<f64>,
    pub units: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
pub struct Symptom {
    pub start: Option<String>,
    pub end: Option<String>,
    pub name: Option<String>,
    pub severity: Option<String>,
    pub cycle_start: Option<bool>,
    pub user_entered: Option<bool>,
    pub source: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
pub struct Medication {
    pub display_text: Option<String>,
    pub nickname: Option<String>,
    pub start: Option<String>,
    pub end: Option<String>,
    pub scheduled_date: Option<String>,
    pub status: Option<String>,
    pub is_archived: Option<bool>,
    pub dosage: Option<f64>,
    pub scheduled_dosage: Option<f64>,
    pub units: Option<String>,
    pub codings: Vec<Coding>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
pub struct Coding {
    pub code: Option<String>,
    pub system: Option<String>,
    pub version: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
pub struct CycleTracking {
    pub start: Option<String>,
    pub end: Option<String>,
    pub name: Option<String>,
    pub value: Option<String>,
    pub is_cycle_start: Option<bool>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", default)]
pub struct HeartRateNotification {
    pub heart_notification: Option<String>,
    pub start: Option<String>,
    pub end: Option<String>,
    pub threshold: Option<f64>,
    pub source: Option<Source>,
    pub heart_rate_data: Vec<NotificationPoint>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
pub struct NotificationPoint {
    pub qty: Option<f64>,
    pub units: Option<String>,
    /// Unix epoch seconds.
    pub start: Option<f64>,
    pub end: Option<f64>,
}

pub fn parse(body: &[u8]) -> Result<Export, serde_json::Error> {
    serde_json::from_slice::<ExportWrapper>(body).map(|w| w.data)
}
