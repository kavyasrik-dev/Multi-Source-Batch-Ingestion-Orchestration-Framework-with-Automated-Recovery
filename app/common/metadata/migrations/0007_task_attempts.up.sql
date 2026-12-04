CREATE TABLE task_attempt (
    id uuid PRIMARY KEY,
    dag_id text NOT NULL CHECK (btrim(dag_id) <> ''),
    dag_run_id text NOT NULL CHECK (btrim(dag_run_id) <> ''),
    task_id text NOT NULL CHECK (btrim(task_id) <> ''),
    try_number integer NOT NULL CHECK (try_number > 0),
    ingestion_run_id uuid REFERENCES ingestion_run(id) ON DELETE RESTRICT,
    batch_id uuid REFERENCES batch_manifest(id) ON DELETE RESTRICT,
    status text NOT NULL CHECK (status IN ('succeeded', 'retrying', 'failed')),
    error_category text CHECK (error_category IN ('transient', 'permanent', 'data_quality')),
    error_type text,
    error_message text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (dag_id, dag_run_id, task_id, try_number),
    CHECK (
        (status = 'succeeded' AND error_category IS NULL
            AND error_type IS NULL AND error_message IS NULL)
        OR
        (status IN ('retrying', 'failed') AND error_category IS NOT NULL
            AND error_type IS NOT NULL AND error_message IS NOT NULL)
    )
);

CREATE TRIGGER task_attempt_touch BEFORE UPDATE ON task_attempt
    FOR EACH ROW EXECUTE FUNCTION touch_updated_at();

CREATE INDEX task_attempt_batch_idx ON task_attempt(batch_id, created_at DESC);
CREATE INDEX task_attempt_run_idx ON task_attempt(ingestion_run_id, created_at DESC);
CREATE INDEX task_attempt_category_idx ON task_attempt(error_category, created_at DESC)
    WHERE error_category IS NOT NULL;
