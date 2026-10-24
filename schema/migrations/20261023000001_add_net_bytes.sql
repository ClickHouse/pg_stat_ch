-- Add per-query client egress columns to events_raw.
--
-- DEFAULT 0 keeps the migration safe on an existing table and lets exporters
-- that don't send these columns (e.g. the OTel path) keep inserting.

-- +goose Up
-- +goose StatementBegin
ALTER TABLE pg_stat_ch.events_raw
    ADD COLUMN IF NOT EXISTS net_bytes_sent Int64 DEFAULT 0
        COMMENT 'Bytes sent to the client for this query, counted by the kernel (after TLS, including TCP retransmits). HIGH: large result sets driving network egress. Zero for non-TCP clients and platforms without TCP_INFO. Subtract net_bytes_retrans for unique bytes.' AFTER cpu_sys_time_us,
    ADD COLUMN IF NOT EXISTS net_bytes_retrans Int64 DEFAULT 0
        COMMENT 'Of net_bytes_sent, the bytes that were TCP retransmissions. HIGH: packet loss or a congested link to the client.' AFTER net_bytes_sent;
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
ALTER TABLE pg_stat_ch.events_raw
    DROP COLUMN IF EXISTS net_bytes_retrans,
    DROP COLUMN IF EXISTS net_bytes_sent;
-- +goose StatementEnd
