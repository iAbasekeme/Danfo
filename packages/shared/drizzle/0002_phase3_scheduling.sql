CREATE TABLE IF NOT EXISTS "cron_schedules" (
  "id" uuid PRIMARY KEY DEFAULT gen_random_uuid() NOT NULL,
  "name" text NOT NULL,
  "queue" text DEFAULT 'default' NOT NULL,
  "job_name" text NOT NULL,
  "payload" jsonb NOT NULL,
  "cron_expr" text NOT NULL,
  "timezone" text DEFAULT 'UTC' NOT NULL,
  "priority" text DEFAULT 'default' NOT NULL,
  "max_attempts" integer DEFAULT 3 NOT NULL,
  "backoff_base_ms" integer DEFAULT 1000 NOT NULL,
  "lease_duration_ms" integer DEFAULT 30000 NOT NULL,
  "enabled" boolean DEFAULT true NOT NULL,
  "next_run_at" timestamp with time zone NOT NULL,
  "last_run_at" timestamp with time zone,
  "created_at" timestamp with time zone DEFAULT now() NOT NULL,
  "updated_at" timestamp with time zone DEFAULT now() NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS "cron_schedules_name_uidx"
  ON "cron_schedules" ("name");

CREATE INDEX IF NOT EXISTS "cron_schedules_enabled_next_run_idx"
  ON "cron_schedules" ("next_run_at")
  WHERE "enabled" = true;
