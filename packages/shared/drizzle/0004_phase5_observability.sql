ALTER TABLE "jobs"
  ADD COLUMN IF NOT EXISTS "traceparent" text;
