-- Opt-in migration; never mounted in docker-entrypoint-initdb.d.
-- Run as DB administrator via cdc-init after migrations 012 and 014.
-- Existing business rows and the db-producer are not modified.
-- S5.03: one explicitly approved technical heartbeat table in the INSERT-only publication.
\getenv cdc_password CDC_POSTGRES_PASSWORD
\getenv db_name POSTGRES_DB
BEGIN;

DO $$
BEGIN
    IF current_setting('wal_level') <> 'logical'
       OR current_setting('max_replication_slots')::int < 1
       OR current_setting('max_wal_senders')::int < 1 THEN
        RAISE EXCEPTION 'PostgreSQL logical decoding is not configured';
    END IF;
    IF (SELECT count(*) FROM information_schema.columns
        WHERE table_schema='public' AND table_name='outbox_events'
          AND column_name IN ('id','aggregatetype','aggregateid','type','event_seq','payload','created_at','published')) <> 8 THEN
        RAISE EXCEPTION 'V2 Outbox schema not ready; apply prior migrations first';
    END IF;
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname='fleet_cdc') THEN
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname='fleet_cdc'
                   AND (rolsuper OR rolcreatedb OR rolcreaterole OR rolbypassrls
                        OR NOT rolreplication OR NOT rolcanlogin))
           OR EXISTS (SELECT 1 FROM pg_auth_members m
                      JOIN pg_roles r ON r.oid=m.member WHERE r.rolname='fleet_cdc') THEN
            RAISE EXCEPTION 'Existing fleet_cdc role is not the expected dedicated role; audit manually';
        END IF;
    ELSE
        CREATE ROLE fleet_cdc LOGIN REPLICATION NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;
    END IF;
END $$;

-- psql variable quoting safely handles special characters; no secret in source.
ALTER ROLE fleet_cdc PASSWORD :'cdc_password';
GRANT CONNECT ON DATABASE :"db_name" TO fleet_cdc;
GRANT USAGE ON SCHEMA public TO fleet_cdc;
GRANT SELECT ON TABLE public.outbox_events TO fleet_cdc;

-- Heartbeat action replaces the previous technical row using DELETE + INSERT.
-- The publication emits only the INSERT, so no DELETE/tombstone reaches Kafka.
CREATE TABLE IF NOT EXISTS technical.cdc_heartbeat (
    beat_at timestamptz PRIMARY KEY
);

DO $$
BEGIN
    IF (SELECT count(*) FROM pg_attribute
        WHERE attrelid='technical.cdc_heartbeat'::regclass AND attnum > 0 AND NOT attisdropped) <> 1
       OR NOT EXISTS (SELECT 1 FROM pg_attribute
        WHERE attrelid='technical.cdc_heartbeat'::regclass AND attname='beat_at'
          AND atttypid='timestamptz'::regtype AND attnotnull)
       OR NOT EXISTS (SELECT 1 FROM pg_constraint
        WHERE conrelid='technical.cdc_heartbeat'::regclass AND contype='p'
          AND conkey = ARRAY[(SELECT attnum FROM pg_attribute
            WHERE attrelid='technical.cdc_heartbeat'::regclass AND attname='beat_at')])
       OR NOT EXISTS (SELECT 1 FROM pg_class WHERE oid='technical.cdc_heartbeat'::regclass
                      AND relkind='r' AND relpersistence='p') THEN
        RAISE EXCEPTION 'Unexpected existing heartbeat table; audit manually';
    END IF;
END $$;

GRANT USAGE ON SCHEMA technical TO fleet_cdc;
GRANT SELECT, INSERT, DELETE ON TABLE technical.cdc_heartbeat TO fleet_cdc;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname='fleet_outbox_pub') THEN
        CREATE PUBLICATION fleet_outbox_pub FOR TABLE public.outbox_events
            WITH (publish = 'insert');
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_publication WHERE pubname='fleet_outbox_pub'
          AND pubinsert AND NOT pubupdate AND NOT pubdelete AND NOT pubtruncate AND NOT puballtables
    ) OR (SELECT count(*) FROM pg_publication_tables WHERE pubname='fleet_outbox_pub') NOT IN (1,2)
      OR EXISTS (SELECT 1 FROM pg_publication_tables WHERE pubname='fleet_outbox_pub'
                   AND NOT ((schemaname='public' AND tablename='outbox_events')
                         OR (schemaname='technical' AND tablename='cdc_heartbeat')))
      OR NOT EXISTS (SELECT 1 FROM pg_publication_tables WHERE pubname='fleet_outbox_pub'
                   AND schemaname='public' AND tablename='outbox_events' AND rowfilter IS NULL
                   AND cardinality(attnames) = (SELECT count(*) FROM pg_attribute
                       WHERE attrelid='public.outbox_events'::regclass AND attnum > 0 AND NOT attisdropped)) THEN
        RAISE EXCEPTION 'Existing fleet_outbox_pub differs from expected INSERT-only publication';
    END IF;
    -- Upgrade the original S5.01 publication in place, without dropping the slot.
    IF NOT EXISTS (SELECT 1 FROM pg_publication_tables WHERE pubname='fleet_outbox_pub'
                   AND schemaname='technical' AND tablename='cdc_heartbeat') THEN
        ALTER PUBLICATION fleet_outbox_pub ADD TABLE technical.cdc_heartbeat;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_publication_tables WHERE pubname='fleet_outbox_pub'
                   AND schemaname='technical' AND tablename='cdc_heartbeat' AND rowfilter IS NULL
                   AND cardinality(attnames)=1 AND 'beat_at'=ANY(attnames)) THEN
        RAISE EXCEPTION 'Existing heartbeat publication configuration differs; audit manually';
    END IF;
    IF has_table_privilege('fleet_cdc','public.outbox_events','INSERT,UPDATE,DELETE,TRUNCATE')
       OR has_table_privilege('fleet_cdc','technical.cdc_heartbeat','UPDATE,TRUNCATE')
       OR has_schema_privilege('fleet_cdc','public','CREATE')
       OR has_schema_privilege('fleet_cdc','technical','CREATE')
       OR EXISTS (SELECT 1 FROM pg_tables
                  WHERE schemaname='technical' AND tablename <> 'cdc_heartbeat'
                    AND has_table_privilege('fleet_cdc', format('%I.%I',schemaname,tablename), 'SELECT,INSERT,UPDATE,DELETE,TRUNCATE'))
       OR EXISTS (SELECT 1 FROM pg_tables
                  WHERE schemaname='public' AND tablename <> 'outbox_events'
                    AND has_table_privilege('fleet_cdc', format('%I.%I',schemaname,tablename), 'SELECT,INSERT,UPDATE,DELETE,TRUNCATE')) THEN
        RAISE EXCEPTION 'CDC role has unexpected privileges; audit manually';
    END IF;
END $$;
COMMIT;
