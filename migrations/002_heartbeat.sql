-- Debezium updates this row every few seconds. Without it, Debezium confirms its
-- log position only after a change to products. While other tables are written
-- and products is quiet, Postgres would keep all their WAL until it passes
-- max_slot_wal_keep_size, and then drop the slot.
--
-- setup-cdc.sh applies this file on every "make up", so that databases created
-- before it existed get it too. It must stay safe to repeat.
CREATE TABLE IF NOT EXISTS debezium_heartbeat (
    id      integer     PRIMARY KEY CHECK (id = 1),
    beat_at timestamptz NOT NULL
);

DO $$
BEGIN
    ALTER PUBLICATION products_pub ADD TABLE debezium_heartbeat;
EXCEPTION
    WHEN duplicate_object THEN NULL; -- already in it
END
$$;
