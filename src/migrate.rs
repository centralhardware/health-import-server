//! Minimal Flyway-style runner: `migrations/V<n>__<name>.sql` are embedded at
//! build time and applied in order once each, recorded in `schema_migrations`.
//! Table names are unqualified: they resolve in the client's database
//! (`CLICKHOUSE_DATABASE`), which must already exist.

use clickhouse::{Client, Row};
use serde::{Deserialize, Serialize};

pub struct Migration {
    pub version: u32,
    pub name: &'static str,
    pub sql: &'static str,
}

pub const MIGRATIONS: &[Migration] = &[
    Migration {
        version: 1,
        name: "create_tables",
        sql: include_str!("../migrations/V1__create_tables.sql"),
    },
    Migration {
        version: 2,
        name: "remove_qty_from_heart_rate",
        sql: include_str!("../migrations/V2__remove_qty_from_heart_rate.sql"),
    },
    Migration {
        version: 3,
        name: "updated_schema",
        sql: include_str!("../migrations/V3__updated_schema.sql"),
    },
    Migration {
        version: 4,
        name: "buffers",
        sql: include_str!("../migrations/V4__buffers.sql"),
    },
    Migration {
        version: 5,
        name: "drop_buffers",
        sql: include_str!("../migrations/V5__drop_buffers.sql"),
    },
    Migration {
        version: 6,
        name: "drop_symptoms_medications",
        sql: include_str!("../migrations/V6__drop_symptoms_medications.sql"),
    },
    Migration {
        version: 7,
        name: "workout_notifications",
        sql: include_str!("../migrations/V7__workout_notifications.sql"),
    },
];

/// Splits a script into statements: `--` comment lines dropped, `;` at a line end ends one.
pub fn statements(sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut current = String::new();
    for line in sql.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("--") || trimmed.is_empty() {
            continue;
        }
        current.push_str(line);
        current.push('\n');
        if trimmed.ends_with(';') {
            out.push(current.trim().trim_end_matches(';').to_string());
            current.clear();
        }
    }
    if !current.trim().is_empty() {
        out.push(current.trim().to_string());
    }
    out
}

#[derive(Row, Serialize, Deserialize)]
struct Applied {
    version: u32,
    name: String,
}

pub async fn run(client: &Client) -> clickhouse::error::Result<()> {
    client
        .query(
            "CREATE TABLE IF NOT EXISTS schema_migrations \
             (version UInt32, name String, applied_at DateTime DEFAULT now()) \
             ENGINE = MergeTree ORDER BY version",
        )
        .execute()
        .await?;
    let applied: Vec<u32> = client
        .query("SELECT version FROM schema_migrations")
        .fetch_all::<u32>()
        .await?;

    for m in MIGRATIONS.iter().filter(|m| !applied.contains(&m.version)) {
        log::info!("applying migration V{}__{}", m.version, m.name);
        for stmt in statements(m.sql) {
            client.query(&stmt).execute().await?;
        }
        let mut insert = client.insert::<Applied>("schema_migrations").await?;
        insert
            .write(&Applied {
                version: m.version,
                name: m.name.to_string(),
            })
            .await?;
        insert.end().await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions_are_ordered() {
        for (i, m) in MIGRATIONS.iter().enumerate() {
            assert_eq!(m.version as usize, i + 1);
        }
    }

    #[test]
    fn splits_and_substitutes() {
        let all: Vec<String> = MIGRATIONS.iter().flat_map(|m| statements(m.sql)).collect();
        assert!(all.iter().all(|s| !s.contains("${")));
        assert!(all.iter().all(|s| !s.ends_with(';')));
        assert!(
            all.iter()
                .any(|s| s.starts_with("EXCHANGE TABLES metrics AND metrics_v3"))
        );
    }
}
