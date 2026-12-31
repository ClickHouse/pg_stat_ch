-- Add parent_query_id to events_raw: links nested SPI-issued queries (e.g.
-- statements a plpgsql function runs internally) to query_id of their
-- immediate caller, so aggregations can exclude nested events
-- and avoid double-counting CPU/duration.

-- +goose Up

-- +goose StatementBegin
ALTER TABLE pg_stat_ch.events_raw
    ADD COLUMN IF NOT EXISTS parent_query_id Int64 DEFAULT 0
    COMMENT 'query_id of the calling query (e.g. the plpgsql function that issued this SPI statement). 0 for top-level queries. Use WHERE parent_query_id = 0 to restrict aggregations to top-level queries and avoid double-counting CPU and duration. Signedness matches query_id so the two columns compare/join without explicit casts.'
    AFTER query_id;
-- +goose StatementEnd

-- Duration of nested queries is already part of their caller. Keep nested log
-- events, they have no duration and feed errors_sum_state
-- +goose StatementBegin
ALTER TABLE pg_stat_ch.db_app_user_1m MODIFY QUERY
SELECT
    toStartOfMinute(toDateTime(ts)) AS bucket,
    instance_ubid,
    db_name,
    app,
    db_user,
    db_operation,

    countState() AS calls_state,
    sumState(duration_us) AS duration_sum_state,
    quantilesTDigestState(0.95, 0.99)(duration_us) AS duration_q_state,
    sumState(toUInt64(err_elevel > 0)) AS errors_sum_state
FROM pg_stat_ch.events_raw
WHERE parent_query_id = 0 OR err_elevel > 0
GROUP BY bucket, instance_ubid, db_name, app, db_user, db_operation;
-- +goose StatementEnd

-- +goose Down

-- +goose StatementBegin
ALTER TABLE pg_stat_ch.db_app_user_1m MODIFY QUERY
SELECT
    toStartOfMinute(toDateTime(ts)) AS bucket,
    instance_ubid,
    db_name,
    app,
    db_user,
    db_operation,

    countState() AS calls_state,
    sumState(duration_us) AS duration_sum_state,
    quantilesTDigestState(0.95, 0.99)(duration_us) AS duration_q_state,
    sumState(toUInt64(err_elevel > 0)) AS errors_sum_state
FROM pg_stat_ch.events_raw
GROUP BY bucket, instance_ubid, db_name, app, db_user, db_operation;
-- +goose StatementEnd

-- Keep column on rollback: ClickHouse refuses to drop it while
-- events_recent_1h's SELECT * depends on it
