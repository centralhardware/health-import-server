-- The server writes each upload in one insert per table, so the buffers from
-- V4 add nothing. Back to plain tables; dedup is done by OPTIMIZE ... FINAL
-- after each upload.

DROP TABLE metrics;
RENAME TABLE metrics_data TO metrics;

DROP TABLE workouts;
RENAME TABLE workouts_data TO workouts;

DROP TABLE workout_routes;
RENAME TABLE workout_routes_data TO workout_routes;

DROP TABLE workout_heart_rate_data;
RENAME TABLE workout_heart_rate_data_data TO workout_heart_rate_data;

DROP TABLE workout_heart_rate_recovery;
RENAME TABLE workout_heart_rate_recovery_data TO workout_heart_rate_recovery;

DROP TABLE workout_step_count_log;
RENAME TABLE workout_step_count_log_data TO workout_step_count_log;

DROP TABLE workout_walking_running_distance;
RENAME TABLE workout_walking_running_distance_data TO workout_walking_running_distance;

DROP TABLE workout_active_energy;
RENAME TABLE workout_active_energy_data TO workout_active_energy;

DROP TABLE workout_series;
RENAME TABLE workout_series_data TO workout_series;

DROP TABLE ecg;
RENAME TABLE ecg_data TO ecg;

DROP TABLE ecg_voltage;
RENAME TABLE ecg_voltage_data TO ecg_voltage;

DROP TABLE state_of_mind;
RENAME TABLE state_of_mind_data TO state_of_mind;

DROP TABLE symptoms;
RENAME TABLE symptoms_data TO symptoms;

DROP TABLE medications;
RENAME TABLE medications_data TO medications;

DROP TABLE cycle_tracking;
-- cycle tracking is not stored any more
DROP TABLE cycle_tracking_data;

DROP TABLE heart_rate_notifications;
RENAME TABLE heart_rate_notifications_data TO heart_rate_notifications;

DROP TABLE heart_rate_notification_data;
RENAME TABLE heart_rate_notification_data_data TO heart_rate_notification_data;
