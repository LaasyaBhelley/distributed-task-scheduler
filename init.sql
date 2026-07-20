CREATE EXTENSION IF NOT EXISTS "pgcrypto";

CREATE TABLE jobs (

    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    task_name TEXT NOT NULL,

    args JSONB NOT NULL DEFAULT '{}',

    status TEXT NOT NULL DEFAULT 'queued'
        CHECK (
            status IN (
                'queued',
                'running',
                'succeeded',
                'failed',
                'dead_letter',
                'blocked'
            )
        ),

    priority INTEGER NOT NULL DEFAULT 0,

    retry_count INTEGER NOT NULL DEFAULT 0,

    max_retries INTEGER NOT NULL DEFAULT 3,

    depends_on UUID[] DEFAULT ARRAY[]::UUID[],

    created_at TIMESTAMP NOT NULL DEFAULT NOW(),

    started_at TIMESTAMP,

    finished_at TIMESTAMP,

    error_message TEXT
);

CREATE INDEX idx_jobs_status
ON jobs(status);

CREATE INDEX idx_jobs_priority
ON jobs(priority DESC);

CREATE INDEX idx_jobs_created
ON jobs(created_at);

CREATE INDEX idx_jobs_queue
ON jobs(status, priority DESC, created_at ASC);

-- Trigger to notify WebSocket listeners on job creation or status update
CREATE OR REPLACE FUNCTION notify_job_status_change()
RETURNS trigger AS $$
BEGIN
    PERFORM pg_notify('job_status_change', json_build_object(
        'id', NEW.id,
        'task_name', NEW.task_name,
        'status', NEW.status,
        'priority', NEW.priority,
        'retry_count', NEW.retry_count,
        'max_retries', NEW.max_retries,
        'depends_on', NEW.depends_on,
        'created_at', NEW.created_at,
        'started_at', NEW.started_at,
        'finished_at', NEW.finished_at,
        'error_message', NEW.error_message
    )::text);
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS job_status_notify ON jobs;

CREATE TRIGGER job_status_notify
AFTER INSERT OR UPDATE OF status ON jobs
FOR EACH ROW
EXECUTE FUNCTION notify_job_status_change();