ALTER TABLE "jobs"
  ADD COLUMN IF NOT EXISTS "tenant_id" text,
  ADD COLUMN IF NOT EXISTS "concurrency_key" text,
  ADD COLUMN IF NOT EXISTS "concurrency_limit" integer;

ALTER TABLE "cron_schedules"
  ADD COLUMN IF NOT EXISTS "tenant_id" text,
  ADD COLUMN IF NOT EXISTS "concurrency_key" text,
  ADD COLUMN IF NOT EXISTS "concurrency_limit" integer;

CREATE INDEX IF NOT EXISTS "jobs_tenant_state_idx"
  ON "jobs" ("tenant_id", "state")
  WHERE "tenant_id" IS NOT NULL;
