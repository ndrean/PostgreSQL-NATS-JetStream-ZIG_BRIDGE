-- Lock a client's database on a shared PostgreSQL server (OPERATIONS "One database per client").
--
-- Roles belong to the server and CONNECT is granted to PUBLIC by default: without this, another
-- client's login connects to the database and reads its catalogue (table and function names).
-- Run as the administrator, on creation and whenever the database's roles change; repeating it
-- is harmless.
--
--   psql "<admin url>" -v db=client_b -v roles='client_b_portal, client_b_writer' -f lock_database.sql
--
-- A revoke does not close connections already open, and a pooler (Supavisor, PgBouncer) keeps
-- them: the last statement ends every connection to the database whose role may no longer open
-- one, so the pool reconnects and is refused.
\set ON_ERROR_STOP 1
REVOKE CONNECT ON DATABASE :"db" FROM PUBLIC;
GRANT CONNECT ON DATABASE :"db" TO :roles;
SELECT usename, pg_terminate_backend(pid) AS ended
FROM pg_stat_activity
WHERE datname = :'db' AND usename IS NOT NULL
  AND NOT has_database_privilege(usename, datname, 'CONNECT');
