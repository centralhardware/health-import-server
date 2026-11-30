-- Buffer in front of every table, so frequent small uploads don't create a
-- part per insert. The data moves to <table>_data (MergeTree); the app keeps
-- writing to <table>, now a Buffer that flushes after 10-60 s or 1000-100000
-- rows. Read <table>_data FINAL for deduplicated results; <table> also shows
-- rows not yet flushed but without FINAL.

RENAME TABLE metrics TO metrics_data;
CREATE TABLE metrics AS metrics_data
    ENGINE = Buffer(currentDatabase(), 'metrics_data', 1, 10, 60, 1000, 100000, 1048576, 104857600);

RENAME TABLE workouts TO workouts_data;
CREATE TABLE workouts AS workouts_data
    ENGINE = Buffer(currentDatabase(), 'workouts_data', 1, 10, 60, 1000, 100000, 1048576, 104857600);

RENAME TABLE workout_routes TO workout_routes_data;
CREATE TABLE workout_routes AS workout_routes_data
    ENGINE = Buffer(currentDatabase(), 'workout_routes_data', 1, 10, 60, 1000, 100000, 1048576, 104857600);

RENAME TABLE workout_heart_rate_data TO workout_heart_rate_data_data;
CREATE TABLE workout_heart_rate_data AS workout_heart_rate_data_data
    ENGINE = Buffer(currentDatabase(), 'workout_heart_rate_data_data', 1, 10, 60, 1000, 100000, 1048576, 104857600);

RENAME TABLE workout_heart_rate_recovery TO workout_heart_rate_recovery_data;
CREATE TABLE workout_heart_rate_recovery AS workout_heart_rate_recovery_data
    ENGINE = Buffer(currentDatabase(), 'workout_heart_rate_recovery_data', 1, 10, 60, 1000, 100000, 1048576, 104857600);

RENAME TABLE workout_step_count_log TO workout_step_count_log_data;
CREATE TABLE workout_step_count_log AS workout_step_count_log_data
    ENGINE = Buffer(currentDatabase(), 'workout_step_count_log_data', 1, 10, 60, 1000, 100000, 1048576, 104857600);

RENAME TABLE workout_walking_running_distance TO workout_walking_running_distance_data;
CREATE TABLE workout_walking_running_distance AS workout_walking_running_distance_data
    ENGINE = Buffer(currentDatabase(), 'workout_walking_running_distance_data', 1, 10, 60, 1000, 100000, 1048576, 104857600);

RENAME TABLE workout_active_energy TO workout_active_energy_data;
CREATE TABLE workout_active_energy AS workout_active_energy_data
    ENGINE = Buffer(currentDatabase(), 'workout_active_energy_data', 1, 10, 60, 1000, 100000, 1048576, 104857600);

RENAME TABLE workout_series TO workout_series_data;
CREATE TABLE workout_series AS workout_series_data
    ENGINE = Buffer(currentDatabase(), 'workout_series_data', 1, 10, 60, 1000, 100000, 1048576, 104857600);

RENAME TABLE ecg TO ecg_data;
CREATE TABLE ecg AS ecg_data
    ENGINE = Buffer(currentDatabase(), 'ecg_data', 1, 10, 60, 1000, 100000, 1048576, 104857600);

RENAME TABLE ecg_voltage TO ecg_voltage_data;
CREATE TABLE ecg_voltage AS ecg_voltage_data
    ENGINE = Buffer(currentDatabase(), 'ecg_voltage_data', 1, 10, 60, 1000, 100000, 1048576, 104857600);

RENAME TABLE state_of_mind TO state_of_mind_data;
CREATE TABLE state_of_mind AS state_of_mind_data
    ENGINE = Buffer(currentDatabase(), 'state_of_mind_data', 1, 10, 60, 1000, 100000, 1048576, 104857600);

RENAME TABLE symptoms TO symptoms_data;
CREATE TABLE symptoms AS symptoms_data
    ENGINE = Buffer(currentDatabase(), 'symptoms_data', 1, 10, 60, 1000, 100000, 1048576, 104857600);

RENAME TABLE medications TO medications_data;
CREATE TABLE medications AS medications_data
    ENGINE = Buffer(currentDatabase(), 'medications_data', 1, 10, 60, 1000, 100000, 1048576, 104857600);

RENAME TABLE cycle_tracking TO cycle_tracking_data;
CREATE TABLE cycle_tracking AS cycle_tracking_data
    ENGINE = Buffer(currentDatabase(), 'cycle_tracking_data', 1, 10, 60, 1000, 100000, 1048576, 104857600);

RENAME TABLE heart_rate_notifications TO heart_rate_notifications_data;
CREATE TABLE heart_rate_notifications AS heart_rate_notifications_data
    ENGINE = Buffer(currentDatabase(), 'heart_rate_notifications_data', 1, 10, 60, 1000, 100000, 1048576, 104857600);

RENAME TABLE heart_rate_notification_data TO heart_rate_notification_data_data;
CREATE TABLE heart_rate_notification_data AS heart_rate_notification_data_data
    ENGINE = Buffer(currentDatabase(), 'heart_rate_notification_data_data', 1, 10, 60, 1000, 100000, 1048576, 104857600);
