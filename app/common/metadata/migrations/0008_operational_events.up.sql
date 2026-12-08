CREATE TABLE operational_event (
    id uuid PRIMARY KEY,
    event_key text NOT NULL UNIQUE CHECK (btrim(event_key) <> ''),
    trace_id uuid NOT NULL,
    event_type text NOT NULL CHECK (event_type IN (
        'task_succeeded', 'task_retrying', 'task_failed',
        'recovery_started', 'recovery_succeeded', 'recovery_failed'
    )),
    severity text NOT NULL CHECK (severity IN ('info', 'warning', 'error')),
    source text NOT NULL CHECK (btrim(source) <> ''),
    ingestion_run_id uuid REFERENCES ingestion_run(id) ON DELETE RESTRICT,
    batch_id uuid REFERENCES batch_manifest(id) ON DELETE RESTRICT,
    dag_id text,
    dag_run_id text,
    task_id text,
    try_number integer CHECK (try_number IS NULL OR try_number > 0),
    context jsonb NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(context) = 'object'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX operational_event_batch_idx
    ON operational_event(batch_id, created_at DESC);
CREATE INDEX operational_event_trace_idx
    ON operational_event(trace_id, created_at DESC);
CREATE INDEX operational_event_type_idx
    ON operational_event(event_type, created_at DESC);
