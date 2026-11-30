use std::net::SocketAddr;
use std::sync::Arc;

use axum::{
    Router,
    body::Bytes,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, StatusCode, header},
    routing::{get, post},
};
use clickhouse::Client;

mod migrate;
mod payload;
mod rows;
mod store;
mod time;

struct App {
    store: store::Store,
    client: Client,
    token: Option<String>,
}

fn env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

#[tokio::main]
async fn main() {
    // The clickhouse crate logs a span per query/response at info, which buries
    // the server's own lines; keep it at warn unless RUST_LOG says otherwise.
    let filter = env("RUST_LOG").unwrap_or_else(|| "info,clickhouse=warn".to_string());
    pretty_env_logger::formatted_timed_builder()
        .parse_filters(&filter)
        .init();
    let port: u16 = env("PORT").and_then(|p| p.parse().ok()).unwrap_or(8080);

    // Used by the Dockerfile HEALTHCHECK: the runtime image has no curl.
    if std::env::args().nth(1).as_deref() == Some("healthcheck") {
        let ok = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .is_ok();
        std::process::exit(if ok { 0 } else { 1 });
    }

    let url = env("CLICKHOUSE_URL").expect("CLICKHOUSE_URL must be set");
    let database = env("CLICKHOUSE_DATABASE").unwrap_or_else(|| "health".to_string());
    let mut client = Client::default().with_url(url);
    if let Some(u) = env("CLICKHOUSE_USER") {
        client = client.with_user(u);
    }
    if let Some(p) = env("CLICKHOUSE_PASSWORD") {
        client = client.with_password(p);
    }

    let client = client.with_database(&database);
    migrate::run(&client).await.expect("migrations failed");

    let token = env("API_TOKEN");
    if token.is_none() {
        log::warn!("API_TOKEN not set: /upload accepts unauthenticated requests");
    }
    let max_body_mb: usize = env("MAX_BODY_MB")
        .and_then(|v| v.parse().ok())
        .unwrap_or(512);

    let app = Arc::new(App {
        store: store::Store::new(client.clone()),
        client,
        token,
    });
    let router = Router::new()
        .route("/upload", post(upload))
        .route("/health", get(health))
        .layer(DefaultBodyLimit::max(max_body_mb * 1024 * 1024))
        .with_state(app);

    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    log::info!("listening on {addr}");
    let listener = tokio::net::TcpListener::bind(addr).await.expect("bind");
    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await
        .expect("server");
}

fn authorized(headers: &HeaderMap, token: &Option<String>) -> bool {
    let Some(token) = token else { return true };
    headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .is_some_and(|v| v == token)
}

async fn upload(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    body: Bytes,
) -> (StatusCode, String) {
    if !authorized(&headers, &app.token) {
        return (StatusCode::UNAUTHORIZED, "unauthorized".into());
    }
    let export = match payload::parse(&body) {
        Ok(e) => e,
        Err(err) => {
            log::warn!("rejected upload of {} bytes: {err}", body.len());
            return (StatusCode::BAD_REQUEST, format!("invalid payload: {err}"));
        }
    };
    let summary = format!(
        "{} metrics ({} samples), {} workouts, {} state of mind, {} ECG, {} symptoms, \
         {} medications, {} cycle tracking, {} heart rate notifications",
        export.metrics.len(),
        export.total_samples(),
        export.workouts.len(),
        export.state_of_mind.len(),
        export.ecg.len(),
        export.symptoms.len(),
        export.medications.len(),
        export.cycle_tracking.len(),
        export.heart_rate_notifications.len(),
    );
    // Stored before answering: a failure returns 500 so the app retries the
    // export instead of believing it was saved.
    match app.store.save(&export).await {
        Ok(saved) => {
            log::info!("saved {} rows from {summary}", saved.rows);
            let store = app.store.clone();
            tokio::spawn(async move { store.optimize(&saved.tables).await });
            (
                StatusCode::OK,
                format!("Saved {} rows: {summary}", saved.rows),
            )
        }
        Err(err) => {
            log::error!("ClickHouse insert failed: {err}");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("storage error: {err}"),
            )
        }
    }
}

async fn health(State(app): State<Arc<App>>) -> StatusCode {
    match app.client.query("SELECT 1").fetch_one::<u8>().await {
        Ok(_) => StatusCode::OK,
        Err(err) => {
            log::warn!("health check failed: {err}");
            StatusCode::SERVICE_UNAVAILABLE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bearer_auth() {
        let mut h = HeaderMap::new();
        assert!(authorized(&h, &None));
        assert!(!authorized(&h, &Some("t".into())));
        h.insert(header::AUTHORIZATION, "Bearer t".parse().unwrap());
        assert!(authorized(&h, &Some("t".into())));
        assert!(!authorized(&h, &Some("x".into())));
    }
}
