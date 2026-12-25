-- The accounts of "make up SECURE=1". setup-cdc.sh runs this on every start, with the
-- passwords as variables. It must stay safe to repeat.
\set ON_ERROR_STOP 1

SELECT format('CREATE ROLE %I LOGIN', name)
FROM unnest(ARRAY['connect', 'indexer', 'fanout', 'reconciler', 'reindexer', 'monitoring', 'backup']) AS name
WHERE to_regrole(name) IS NULL
\gexec
ALTER ROLE postgres PASSWORD :'postgres';
ALTER ROLE connect PASSWORD :'connect' REPLICATION;
ALTER ROLE indexer PASSWORD :'indexer';
ALTER ROLE fanout PASSWORD :'fanout';
ALTER ROLE reconciler PASSWORD :'reconciler';
ALTER ROLE reindexer PASSWORD :'reindexer';
ALTER ROLE monitoring PASSWORD :'monitoring';
ALTER ROLE backup PASSWORD :'backup' REPLICATION;

REVOKE ALL ON DATABASE catalog FROM PUBLIC;
GRANT CONNECT ON DATABASE catalog TO connect, indexer, fanout, reconciler, reindexer, monitoring;

GRANT SELECT ON products, categories, brands TO connect, indexer, fanout, reconciler, reindexer;
GRANT SELECT, INSERT, UPDATE ON debezium_heartbeat TO connect;
-- To touch a product, which changes nothing in it.
GRANT UPDATE (id) ON products TO fanout, reconciler;
-- Without this Postgres hides how far it has sent its log to Debezium, and the check would
-- take that for no progress.
GRANT pg_read_all_stats TO reconciler, reindexer;
GRANT pg_monitor TO monitoring;
