-- One-time setup, run as a ClickHouse admin. The server creates and migrates
-- every table itself on startup; it only needs the database and this user.
CREATE DATABASE IF NOT EXISTS health;

CREATE USER IF NOT EXISTS health_import
    IDENTIFIED WITH sha256_password BY 'CHANGE_ME'
    DEFAULT DATABASE health;

-- Migrations create/alter/drop tables (V3 rebuilds metrics via EXCHANGE TABLES, V4/V5 rename);
-- uploads insert and then OPTIMIZE ... FINAL; /health and the migration log select.
GRANT SELECT, INSERT, CREATE TABLE, ALTER, DROP TABLE, OPTIMIZE ON health.* TO health_import;
