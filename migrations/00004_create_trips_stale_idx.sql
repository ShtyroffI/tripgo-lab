-- +goose NO TRANSACTION
-- +goose Up
-- Частичный индекс под выборку активных поездок с устаревшими координатами:
-- ускоряет WHERE status = 'active' AND COALESCE(last_position_at, started_at) < ...
-- и ORDER BY COALESCE(last_position_at, started_at) ASC
CREATE INDEX CONCURRENTLY trips_active_stale_idx
    ON trips (COALESCE(last_position_at, started_at))
    WHERE status = 'active';

-- +goose Down
DROP INDEX CONCURRENTLY IF EXISTS trips_active_stale_idx;
