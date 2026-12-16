//! Posts each newly finished workout to Telegram: a stats caption, and a map of
//! the route when it has one. Enabled when `TELEGRAM_BOT_TOKEN` and
//! `TELEGRAM_CHAT_ID` are set. Sent workouts are recorded in
//! `workout_notifications`, so a re-sent export does not post again.

use std::io::Cursor;

use chrono::{DateTime, FixedOffset, Utc};
use clickhouse::{Client, Row};
use image::{ImageFormat, Rgba, RgbaImage};
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::payload::{QtyUnit, Workout};
use crate::rows::uuid_or_derive;
use crate::time;

const MAP_W: u32 = 800;
const MAP_H: u32 = 500;
const MAP_PAD: f64 = 40.0;
const TILE: f64 = 256.0;

pub struct Notifier {
    client: Client,
    http: reqwest::Client,
    token: String,
    chat_id: String,
    thread_id: Option<String>,
    max_age: chrono::Duration,
    /// Serializes runs so two quick re-sends cannot both post one workout.
    lock: Mutex<()>,
}

#[derive(Row, Serialize, Deserialize)]
struct Sent {
    workout_id: String,
}

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

impl Notifier {
    pub fn from_env(client: Client) -> Option<Self> {
        let token = env("TELEGRAM_BOT_TOKEN")?;
        let chat_id = env("TELEGRAM_CHAT_ID")?;
        let hours: i64 = env("NOTIFY_MAX_AGE_HOURS")
            .and_then(|v| v.parse().ok())
            .unwrap_or(24);
        let http = reqwest::Client::builder()
            .user_agent("health-import-server (workout map)")
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .ok()?;
        Some(Self {
            client,
            http,
            token,
            chat_id,
            thread_id: env("TELEGRAM_THREAD_ID"),
            max_age: chrono::Duration::hours(hours),
            lock: Mutex::new(()),
        })
    }

    pub async fn run(&self, workouts: &[Workout]) {
        let _guard = self.lock.lock().await;
        let now = Utc::now();
        for w in workouts {
            let (Some(start), Some(end)) = (
                time::parse_opt(w.start.as_ref()),
                time::parse_opt(w.end.as_ref()),
            ) else {
                continue;
            };
            // Old workouts arrive on backfills; only fresh ones are news.
            if now - end > self.max_age {
                continue;
            }
            let name = w.name.clone().unwrap_or_default();
            let id = uuid_or_derive(w.id.as_ref(), &[&name, &start.to_rfc3339()]).to_string();
            match self.already_sent(&id).await {
                Ok(true) => continue,
                Ok(false) => {}
                Err(err) => {
                    log::warn!("workout notification check failed: {err}");
                    continue;
                }
            }
            if let Err(err) = self.send(w).await {
                log::warn!("workout {id}: Telegram post failed: {err}");
                continue;
            }
            if let Err(err) = self.mark_sent(&id).await {
                log::warn!("workout {id}: could not record notification: {err}");
            }
            log::info!("workout {id} posted to Telegram");
        }
    }

    async fn already_sent(&self, id: &str) -> clickhouse::error::Result<bool> {
        let n: u64 = self
            .client
            .query("SELECT count() FROM workout_notifications WHERE workout_id = ?")
            .bind(id)
            .fetch_one()
            .await?;
        Ok(n > 0)
    }

    async fn mark_sent(&self, id: &str) -> clickhouse::error::Result<()> {
        let mut insert = self.client.insert::<Sent>("workout_notifications").await?;
        insert
            .write(&Sent {
                workout_id: id.to_string(),
            })
            .await?;
        insert.end().await
    }

    async fn send(&self, w: &Workout) -> Result<(), String> {
        let caption = caption(w);
        let points: Vec<(f64, f64)> = w
            .route
            .iter()
            .filter_map(|p| Some((p.latitude?, p.longitude?)))
            .collect();
        let map = if points.len() >= 2 {
            match self.render_map(&points).await {
                Ok(png) => Some(png),
                Err(err) => {
                    log::warn!("route map failed, posting text only: {err}");
                    None
                }
            }
        } else {
            None
        };

        let base = format!("https://api.telegram.org/bot{}", self.token);
        let resp = if let Some(png) = map {
            let mut form = reqwest::multipart::Form::new()
                .text("chat_id", self.chat_id.clone())
                .text("caption", caption)
                .text("parse_mode", "HTML")
                .part(
                    "photo",
                    reqwest::multipart::Part::bytes(png)
                        .file_name("route.png")
                        .mime_str("image/png")
                        .map_err(|e| e.to_string())?,
                );
            if let Some(t) = &self.thread_id {
                form = form.text("message_thread_id", t.clone());
            }
            self.http
                .post(format!("{base}/sendPhoto"))
                .multipart(form)
                .send()
                .await
        } else {
            let mut body = serde_json::json!({
                "chat_id": self.chat_id,
                "text": caption,
                "parse_mode": "HTML",
            });
            if let Some(t) = &self.thread_id {
                body["message_thread_id"] = serde_json::Value::String(t.clone());
            }
            self.http
                .post(format!("{base}/sendMessage"))
                .json(&body)
                .send()
                .await
        }
        .map_err(|e| e.without_url().to_string())?;
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(format!("{status}: {text}"));
        }
        Ok(())
    }

    async fn render_map(&self, points: &[(f64, f64)]) -> Result<Vec<u8>, String> {
        let (zoom, ox, oy) = fit(points);
        let mut img = RgbaImage::from_pixel(MAP_W, MAP_H, Rgba([230, 230, 230, 255]));
        let n = 1i64 << zoom;
        let tx0 = (ox / TILE).floor() as i64;
        let ty0 = (oy / TILE).floor() as i64;
        let tx1 = ((ox + MAP_W as f64) / TILE).floor() as i64;
        let ty1 = ((oy + MAP_H as f64) / TILE).floor() as i64;
        for ty in ty0..=ty1 {
            if ty < 0 || ty >= n {
                continue;
            }
            for tx in tx0..=tx1 {
                let url = format!(
                    "https://tile.openstreetmap.org/{zoom}/{}/{ty}.png",
                    tx.rem_euclid(n)
                );
                let bytes = self
                    .http
                    .get(&url)
                    .send()
                    .await
                    .and_then(|r| r.error_for_status())
                    .map_err(|e| e.to_string())?
                    .bytes()
                    .await
                    .map_err(|e| e.to_string())?;
                let tile = image::load_from_memory(&bytes)
                    .map_err(|e| e.to_string())?
                    .to_rgba8();
                let x = (tx as f64 * TILE - ox).round() as i64;
                let y = (ty as f64 * TILE - oy).round() as i64;
                image::imageops::overlay(&mut img, &tile, x, y);
            }
        }
        draw_route(&mut img, points, zoom, ox, oy);
        let mut out = Cursor::new(Vec::new());
        img.write_to(&mut out, ImageFormat::Png)
            .map_err(|e| e.to_string())?;
        Ok(out.into_inner())
    }
}

/// World pixel coordinates (Web Mercator) at `zoom`.
fn project(lat: f64, lon: f64, zoom: u32) -> (f64, f64) {
    let n = TILE * (1u64 << zoom) as f64;
    let lat = lat.clamp(-85.0511, 85.0511).to_radians();
    let x = (lon + 180.0) / 360.0 * n;
    let y = (1.0 - (lat.tan() + 1.0 / lat.cos()).ln() / std::f64::consts::PI) / 2.0 * n;
    (x, y)
}

/// The largest zoom at which the route fits, and the map's top-left corner.
fn fit(points: &[(f64, f64)]) -> (u32, f64, f64) {
    for zoom in (1..=17).rev() {
        let (mut x0, mut y0, mut x1, mut y1) = (f64::MAX, f64::MAX, f64::MIN, f64::MIN);
        for &(lat, lon) in points {
            let (x, y) = project(lat, lon, zoom);
            x0 = x0.min(x);
            y0 = y0.min(y);
            x1 = x1.max(x);
            y1 = y1.max(y);
        }
        if x1 - x0 <= MAP_W as f64 - 2.0 * MAP_PAD && y1 - y0 <= MAP_H as f64 - 2.0 * MAP_PAD
            || zoom == 1
        {
            let cx = (x0 + x1) / 2.0;
            let cy = (y0 + y1) / 2.0;
            return (zoom, cx - MAP_W as f64 / 2.0, cy - MAP_H as f64 / 2.0);
        }
    }
    unreachable!()
}

fn draw_route(img: &mut RgbaImage, points: &[(f64, f64)], zoom: u32, ox: f64, oy: f64) {
    use imageproc::drawing::{draw_filled_circle_mut, draw_line_segment_mut};
    let px: Vec<(f32, f32)> = points
        .iter()
        .map(|&(lat, lon)| {
            let (x, y) = project(lat, lon, zoom);
            ((x - ox) as f32, (y - oy) as f32)
        })
        .collect();
    let line = Rgba([220, 40, 40, 255]);
    for pair in px.windows(2) {
        for dx in -2..=2 {
            for dy in -2..=2 {
                if dx * dx + dy * dy > 5 {
                    continue;
                }
                let (dx, dy) = (dx as f32, dy as f32);
                draw_line_segment_mut(
                    img,
                    (pair[0].0 + dx, pair[0].1 + dy),
                    (pair[1].0 + dx, pair[1].1 + dy),
                    line,
                );
            }
        }
    }
    let dot = |img: &mut RgbaImage, p: (f32, f32), c: Rgba<u8>| {
        let p = (p.0.round() as i32, p.1.round() as i32);
        draw_filled_circle_mut(img, p, 9, Rgba([255, 255, 255, 255]));
        draw_filled_circle_mut(img, p, 7, c);
    };
    dot(img, px[0], Rgba([40, 170, 60, 255]));
    dot(img, px[px.len() - 1], Rgba([30, 30, 30, 255]));
}

fn esc(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn qty(q: &Option<QtyUnit>, decimals: usize) -> Option<String> {
    let q = q.as_ref()?;
    let v = q.qty?;
    if v == 0.0 {
        return None;
    }
    let units = q.units.clone().unwrap_or_default();
    Some(esc(&format!("{v:.decimals$} {units}").trim().to_string()))
}

fn local(value: Option<&String>) -> Option<DateTime<FixedOffset>> {
    let v = value?.trim();
    DateTime::parse_from_str(v, "%Y-%m-%d %H:%M:%S %z")
        .or_else(|_| DateTime::parse_from_rfc3339(v))
        .ok()
}

pub fn caption(w: &Workout) -> String {
    let name = w.name.clone().unwrap_or_else(|| "Workout".to_string());
    let mut lines = vec![format!("🏁 <b>{}</b>", esc(&name))];

    let start = local(w.start.as_ref());
    let end = local(w.end.as_ref());
    if let (Some(s), Some(e)) = (start, end) {
        lines.push(format!(
            "🕒 {} – {}",
            s.format("%a %d %b, %H:%M"),
            e.format("%H:%M")
        ));
    }
    let secs = match (
        time::parse_opt(w.start.as_ref()),
        time::parse_opt(w.end.as_ref()),
    ) {
        (Some(s), Some(e)) => Some((e - s).num_seconds()),
        _ => w.duration.map(|d| d as i64),
    };
    if let Some(secs) = secs.filter(|s| *s > 0) {
        lines.push(format!(
            "⏱ {}:{:02}:{:02}",
            secs / 3600,
            secs / 60 % 60,
            secs % 60
        ));
    }
    if let Some(d) = qty(&w.distance, 2) {
        let mut line = format!("📏 {d}");
        if let (Some(q), Some(secs)) = (&w.distance, secs) {
            let km = match q.units.as_deref() {
                Some("km") => q.qty,
                Some("mi") => q.qty.map(|v| v * 1.609_344),
                Some("m") => q.qty.map(|v| v / 1000.0),
                _ => None,
            };
            if let Some(km) = km.filter(|k| *k > 0.05) {
                let pace = secs as f64 / km;
                line.push_str(&format!(
                    " · {}:{:02} /km · {:.1} km/h",
                    pace as i64 / 60,
                    pace as i64 % 60,
                    km / (secs as f64 / 3600.0)
                ));
            }
        }
        lines.push(line);
    }
    let energy = w.active_energy_burned.clone().or_else(|| {
        w.active_energy
            .as_ref()
            .filter(|v| v.is_object())
            .and_then(|v| serde_json::from_value(v.clone()).ok())
    });
    if let Some(e) = qty(&energy, 0) {
        lines.push(format!("🔥 {e} active"));
    }
    let hr = w.heart_rate.as_ref();
    let avg = hr.and_then(|h| h.avg.clone()).or(w.avg_heart_rate.clone());
    let max = hr.and_then(|h| h.max.clone()).or(w.max_heart_rate.clone());
    match (qty(&avg, 0), qty(&max, 0)) {
        (Some(a), Some(m)) => lines.push(format!("❤️ avg {a} · max {m}")),
        (Some(a), None) => lines.push(format!("❤️ avg {a}")),
        (None, Some(m)) => lines.push(format!("❤️ max {m}")),
        _ => {}
    }
    match (qty(&w.elevation_up, 0), qty(&w.elevation_down, 0)) {
        (Some(u), Some(d)) => lines.push(format!("⛰ ↑{u} ↓{d}")),
        (Some(u), None) => lines.push(format!("⛰ ↑{u}")),
        _ => {}
    }
    let weather: Vec<String> = [qty(&w.temperature, 0), qty(&w.humidity, 0)]
        .into_iter()
        .flatten()
        .collect();
    if !weather.is_empty() {
        lines.push(format!("🌡 {}", weather.join(" · ")));
    }
    if let Some(src) = w.source.as_ref().and_then(|s| s.name.clone()) {
        lines.push(format!("<i>{}</i>", esc(&src)));
    }
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn caption_has_stats() {
        let w: Workout = serde_json::from_value(serde_json::json!({
            "name": "Outdoor Run",
            "start": "2026-12-16 07:00:00 +0700",
            "end": "2026-12-16 07:30:00 +0700",
            "distance": {"qty": 5.0, "units": "km"},
            "activeEnergyBurned": {"qty": 320.4, "units": "kcal"},
            "heartRate": {"avg": {"qty": 150.2, "units": "bpm"}, "max": {"qty": 172.0, "units": "bpm"}}
        }))
        .unwrap();
        let c = caption(&w);
        assert!(c.contains("<b>Outdoor Run</b>"));
        assert!(c.contains("Wed 16 Dec, 07:00 – 07:30"));
        assert!(c.contains("0:30:00"));
        assert!(c.contains("5.00 km · 6:00 /km · 10.0 km/h"));
        assert!(c.contains("320 kcal"));
        assert!(c.contains("avg 150 bpm · max 172 bpm"));
    }

    #[test]
    fn fit_keeps_route_inside() {
        let pts = [(13.75, 100.50), (13.76, 100.52)];
        let (z, ox, oy) = fit(&pts);
        for &(lat, lon) in &pts {
            let (x, y) = project(lat, lon, z);
            assert!(x - ox >= MAP_PAD - 1.0 && x - ox <= MAP_W as f64 - MAP_PAD + 1.0);
            assert!(y - oy >= MAP_PAD - 1.0 && y - oy <= MAP_H as f64 - MAP_PAD + 1.0);
        }
        assert!(z >= 13);
    }
}
