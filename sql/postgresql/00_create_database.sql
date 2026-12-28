-- Run as a superuser / createdb role, connected to the default postgres database.
-- Example:
--   psql -U postgres -f sql/postgresql/00_create_database.sql

SELECT 'CREATE DATABASE gp WITH ENCODING = ''UTF8'' TEMPLATE = template0'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'gp')
\gexec
