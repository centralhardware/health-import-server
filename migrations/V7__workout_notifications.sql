-- workouts already posted to Telegram, so re-sent exports don't post twice
CREATE TABLE IF NOT EXISTS workout_notifications
(
    workout_id String,
    sent_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree
ORDER BY workout_id;
