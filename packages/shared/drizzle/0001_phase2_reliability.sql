ALTER TABLE "jobs"
  ADD COLUMN IF NOT EXISTS "leased_by" text,
  ADD COLUMN IF NOT EXISTS "lease_expires_at" timestamp with time zone,
  ADD COLUMN IF NOT EXISTS "lease_duration_ms" integer DEFAULT 30000 NOT NULL,
  ADD COLUMN IF NOT EXISTS "backoff_base_ms" integer DEFAULT 1000 NOT NULL;

ALTER TABLE "jobs"
  ALTER COLUMN "max_attempts" SET DEFAULT 3;

CREATE INDEX IF NOT EXISTS "jobs_active_lease_expires_idx"
  ON "jobs" ("lease_expires_at")
  WHERE "state" = 'active' AND "lease_expires_at" IS NOT NULL;

CREATE INDEX IF NOT EXISTS "jobs_scheduled_run_at_idx"
  ON "jobs" ("run_at")
  WHERE "state" = 'scheduled';
