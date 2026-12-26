-- Repair table privileges after create_tables.sql and create_indexes.sql.
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA gold TO gold_loader;
GRANT SELECT ON ALL TABLES IN SCHEMA gold TO gold_reader;

ALTER DEFAULT PRIVILEGES FOR ROLE gold_loader
    IN SCHEMA gold
    GRANT SELECT ON TABLES TO gold_reader;
