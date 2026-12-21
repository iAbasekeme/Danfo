CREATE TABLE IF NOT EXISTS "jobs" (
  "id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
  "queue" text DEFAULT 'default' NOT NULL,
  "name" text NOT NULL,
  "payload" jsonb NOT NULL,
  "state" text DEFAULT 'queued' NOT NULL,
  "priority" text DEFAULT 'default' NOT NULL,
  "idempotency_key" text,
  "attempt" integer DEFAULT 0 NOT NULL,
  "max_attempts" integer DEFAULT 1 NOT NULL,
  "run_at" timestamp with time zone DEFAULT now() NOT NULL,
  "result" jsonb,
  "last_error" text,
  "created_at" timestamp with time zone DEFAULT now() NOT NULL,
  "updated_at" timestamp with time zone DEFAULT now() NOT NULL,
  "completed_at" timestamp with time zone
);

CREATE UNIQUE INDEX IF NOT EXISTS "jobs_idempotency_key_uidx"
  ON "jobs" ("idempotency_key")
  WHERE "idempotency_key" IS NOT NULL;

CREATE INDEX IF NOT EXISTS "jobs_state_run_at_idx"
  ON "jobs" ("state", "run_at");

CREATE INDEX IF NOT EXISTS "jobs_queue_state_idx"
  ON "jobs" ("queue", "state");

CREATE TABLE IF NOT EXISTS "job_attempts" (
  "id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
  "job_id" uuid NOT NULL REFERENCES "jobs"("id") ON DELETE CASCADE,
  "attempt_number" integer NOT NULL,
  "worker_id" text NOT NULL,
  "status" text DEFAULT 'running' NOT NULL,
  "started_at" timestamp with time zone DEFAULT now() NOT NULL,
  "finished_at" timestamp with time zone,
  "error" text
);

CREATE UNIQUE INDEX IF NOT EXISTS "job_attempts_job_attempt_uidx"
  ON "job_attempts" ("job_id", "attempt_number");

CREATE TABLE IF NOT EXISTS "outbox_events" (
  "id" bigserial PRIMARY KEY NOT NULL,
  "job_id" uuid NOT NULL REFERENCES "jobs"("id") ON DELETE CASCADE,
  "queue" text NOT NULL,
  "routing_key" text NOT NULL,
  "payload" jsonb NOT NULL,
  "created_at" timestamp with time zone DEFAULT now() NOT NULL,
  "published_at" timestamp with time zone
);

CREATE INDEX IF NOT EXISTS "outbox_events_unpublished_idx"
  ON "outbox_events" ("id")
  WHERE "published_at" IS NULL;
