//! Minimal Flyway-style runner: `migrations/V<n>__<name>.sql` are embedded at
//! build time and applied in order once each, recorded in `schema_migrations`.
//! `${database}` in the scripts is replaced with the configured database.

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
];

/// Splits a script into statements: `--` comment lines dropped, `;` at a line end ends one.
pub fn statements(sql: &str, database: &str) -> Vec<String> {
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
    out.into_iter()
        .map(|s| s.replace("${database}", database))
        .collect()
}

#[derive(Row, Serialize, Deserialize)]
struct Applied {
    version: u32,
    name: String,
}

pub async fn run(client: &Client, database: &str) -> clickhouse::error::Result<()> {
    client
        .query(&format!("CREATE DATABASE IF NOT EXISTS `{database}`"))
        .execute()
        .await?;
    client
        .query(&format!(
            "CREATE TABLE IF NOT EXISTS `{database}`.schema_migrations \
             (version UInt32, name String, applied_at DateTime DEFAULT now()) \
             ENGINE = MergeTree ORDER BY version"
        ))
        .execute()
        .await?;
    let applied: Vec<u32> = client
        .query(&format!(
            "SELECT version FROM `{database}`.schema_migrations"
        ))
        .fetch_all::<u32>()
        .await?;

    for m in MIGRATIONS.iter().filter(|m| !applied.contains(&m.version)) {
        log::info!("applying migration V{}__{}", m.version, m.name);
        for stmt in statements(m.sql, database) {
            client.query(&stmt).execute().await?;
        }
        let mut insert = client
            .insert::<Applied>(&format!("{database}.schema_migrations"))
            .await?;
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
        let all: Vec<String> = MIGRATIONS
            .iter()
            .flat_map(|m| statements(m.sql, "health"))
            .collect();
        assert!(all.iter().all(|s| !s.contains("${database}")));
        assert!(all.iter().all(|s| !s.ends_with(';')));
        assert!(
            all.iter()
                .any(|s| s.starts_with("EXCHANGE TABLES health.metrics"))
        );
    }
}
