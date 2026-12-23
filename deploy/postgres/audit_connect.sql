-- Which databases are still open to every role, and which connections would be refused if they
-- opened now (OPERATIONS "One database per client"). Run as the administrator, from any database;
-- on a server holding one database per client, both lists are empty.
--
--   psql "<admin url>" -f audit_connect.sql
\set ON_ERROR_STOP 1
\echo 'databases open to PUBLIC (datacl NULL is the default, which grants CONNECT to PUBLIC):'
SELECT datname FROM pg_database
WHERE NOT datistemplate AND datname <> 'postgres'
  AND (datacl IS NULL OR EXISTS (SELECT 1 FROM aclexplode(datacl) a
                                 WHERE a.grantee = 0 AND a.privilege_type = 'CONNECT'))
ORDER BY 1;
\echo 'connections opened before a revoke (end them with lock_database.sql):'
SELECT datname, usename, count(*) FROM pg_stat_activity
WHERE datname IS NOT NULL AND usename IS NOT NULL
  AND NOT has_database_privilege(usename, datname, 'CONNECT')
GROUP BY 1, 2 ORDER BY 1, 2;
