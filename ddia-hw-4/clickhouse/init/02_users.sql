CREATE USER IF NOT EXISTS analyst_ro IDENTIFIED WITH sha256_hash BY 'efdec4f5f2515aa126da0e5e28ca8336d24efe4f57ff8a9e94da039a7584740a';

GRANT SELECT ON default.events TO analyst_ro;

CREATE SETTINGS PROFILE IF NOT EXISTS analyst_limits
SETTINGS readonly = 1, max_memory_usage = 2147483648, max_execution_time = 30
TO analyst_ro;

CREATE QUOTA IF NOT EXISTS analyst_hourly
FOR INTERVAL 1 HOUR MAX QUERIES = 100
TO analyst_ro;
