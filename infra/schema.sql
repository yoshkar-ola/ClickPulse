CREATE TABLE IF NOT EXISTS clickpulse.events
(
    project LowCardinality(String),
    event_id UUID,
    name LowCardinality(String),
    user_id String,
    occurred_at DateTime64(3, 'UTC'),
    path String
)
ENGINE = ReplacingMergeTree
ORDER BY (project, event_id);
