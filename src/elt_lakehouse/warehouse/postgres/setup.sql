-- ELT Lakehouse Postgres Warehouse Setup Script
-- This script creates the roles and gold schema required by the ELT Lakehouse.

-- Create the non-login schema owner. Login roles and their passwords are
-- provisioned and rotated by configure.py from environment variables.
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'gold_owner') THEN
        CREATE ROLE gold_owner NOLOGIN;
    END IF;
END
$$;

-- Grant database connection access to the loader and reader roles.
DO $$
BEGIN
    EXECUTE format(
        'GRANT CONNECT ON DATABASE %I TO gold_loader, gold_reader;',
        current_database()
    );
END
$$;

-- Create the gold schema and assign ownership to gold_owner.
CREATE SCHEMA IF NOT EXISTS gold AUTHORIZATION gold_owner;
ALTER SCHEMA gold OWNER TO gold_owner;

-- Grant the loader permission to use and create objects in the gold schema.
GRANT USAGE, CREATE ON SCHEMA gold
    TO gold_loader;

-- The loader must be able to see, truncate, and refill the pre-created tables.
-- This also repairs privileges when setup.sql is rerun after table creation.
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA gold
    TO gold_loader;

-- Grant the reader permission to use the gold schema.
GRANT USAGE ON SCHEMA gold
    TO gold_reader;

-- Grant SELECT permission on all existing tables in the gold schema
-- to gold_reader.
GRANT SELECT ON ALL TABLES IN SCHEMA gold
    TO gold_reader;

-- Grant SELECT permission on future tables created by gold_loader
-- in the gold schema.
ALTER DEFAULT PRIVILEGES FOR ROLE gold_loader
    IN SCHEMA gold
    GRANT SELECT ON TABLES TO gold_reader;
