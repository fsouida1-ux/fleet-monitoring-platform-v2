BEGIN;

-- Technical measurements are append-only; no changes to operational history.
CREATE SCHEMA technical;

CREATE TABLE technical.pipeline_metrics (
    metric_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    metric_name text NOT NULL CHECK (btrim(metric_name) <> ''),
    value double precision CHECK (
        value IS NULL OR value NOT IN ('NaN'::double precision,
            'Infinity'::double precision, '-Infinity'::double precision)),
    tags jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(tags) = 'object'),
    severity text NOT NULL DEFAULT 'INFO' CHECK (severity IN ('INFO','WARNING','ERROR','ALERT')),
    measured_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX pipeline_metrics_time_idx ON technical.pipeline_metrics(measured_at,metric_id);
CREATE INDEX pipeline_metrics_name_time_idx ON technical.pipeline_metrics(metric_name,measured_at DESC,metric_id DESC);
COMMIT;
