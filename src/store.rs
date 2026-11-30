use clickhouse::{Client, Row};
use serde::Serialize;

use crate::payload::Export;
use crate::rows::*;

#[derive(Clone)]
pub struct Store {
    client: Client,
}

#[derive(Default, Debug)]
pub struct Saved {
    pub rows: usize,
    /// Tables that received rows, to be deduplicated afterwards.
    pub tables: Vec<&'static str>,
}

impl Store {
    pub fn new(client: Client) -> Self {
        Self { client }
    }

    async fn insert<T>(
        &self,
        table: &'static str,
        rows: &[T],
        saved: &mut Saved,
    ) -> clickhouse::error::Result<()>
    where
        T: Row + Serialize,
        for<'a> T: Row<Value<'a> = T>,
    {
        if rows.is_empty() {
            return Ok(());
        }
        let mut insert = self.client.insert::<T>(table).await?;
        for row in rows {
            insert.write(row).await?;
        }
        insert.end().await?;
        log::info!("{table}: {} rows", rows.len());
        saved.rows += rows.len();
        saved.tables.push(table);
        Ok(())
    }

    /// One insert for all metrics, each sample parsed and written as it goes,
    /// so memory stays flat however large the export is.
    async fn insert_metrics(
        &self,
        export: &Export,
        saved: &mut Saved,
    ) -> clickhouse::error::Result<()> {
        let mut insert: Option<clickhouse::insert::Insert<MetricRow>> = None;
        let mut count = 0;
        for m in &export.metrics {
            for raw in &m.data {
                let Some(row) = metric_row(m, raw) else {
                    continue;
                };
                if insert.is_none() {
                    insert = Some(self.client.insert::<MetricRow>("metrics").await?);
                }
                insert.as_mut().unwrap().write(&row).await?;
                count += 1;
            }
        }
        if let Some(insert) = insert {
            insert.end().await?;
            log::info!("metrics: {count} rows");
            saved.rows += count;
            saved.tables.push("metrics");
        }
        Ok(())
    }

    /// Merges the given ReplacingMergeTree tables so re-uploaded rows collapse
    /// right away instead of whenever ClickHouse gets to it.
    pub async fn optimize(&self, tables: &[&'static str]) {
        for table in tables {
            if let Err(err) = self
                .client
                .query(&format!("OPTIMIZE TABLE {table} FINAL"))
                .execute()
                .await
            {
                log::error!("OPTIMIZE {table} failed: {err}");
            }
        }
        log::info!("optimized {}", tables.join(", "));
    }

    /// Writes the whole export, one insert per table. Tables are
    /// ReplacingMergeTree keyed on content, so a retried upload replaces rows.
    pub async fn save(&self, export: &Export) -> clickhouse::error::Result<Saved> {
        let mut saved = Saved::default();

        self.insert_metrics(export, &mut saved).await?;

        let w = workout_rows(&export.workouts);
        self.insert("workouts", &w.workouts, &mut saved).await?;
        self.insert("workout_routes", &w.routes, &mut saved).await?;
        self.insert("workout_heart_rate_data", &w.heart_rate_data, &mut saved)
            .await?;
        self.insert(
            "workout_heart_rate_recovery",
            &w.heart_rate_recovery,
            &mut saved,
        )
        .await?;
        self.insert("workout_step_count_log", &w.step_count, &mut saved)
            .await?;
        self.insert(
            "workout_walking_running_distance",
            &w.walking_running_distance,
            &mut saved,
        )
        .await?;
        self.insert("workout_active_energy", &w.active_energy, &mut saved)
            .await?;
        self.insert("workout_series", &w.series, &mut saved).await?;

        self.insert(
            "state_of_mind",
            &state_of_mind_rows(&export.state_of_mind),
            &mut saved,
        )
        .await?;

        let (ecg, voltages) = ecg_rows(&export.ecg);
        self.insert("ecg", &ecg, &mut saved).await?;
        self.insert("ecg_voltage", &voltages, &mut saved).await?;

        self.insert("symptoms", &symptom_rows(&export.symptoms), &mut saved)
            .await?;
        self.insert(
            "medications",
            &medication_rows(&export.medications),
            &mut saved,
        )
        .await?;

        let (notes, data) = heart_rate_notification_rows(&export.heart_rate_notifications);
        self.insert("heart_rate_notifications", &notes, &mut saved)
            .await?;
        self.insert("heart_rate_notification_data", &data, &mut saved)
            .await?;

        Ok(saved)
    }
}
