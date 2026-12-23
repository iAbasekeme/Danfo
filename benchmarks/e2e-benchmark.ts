import { DanfoClient, DanfoWorker } from '@danfo/sdk';

const apiUrl = process.env.API_URL ?? 'http://localhost:3000';
const rabbitUrl = process.env.RABBITMQ_URL ?? 'amqp://danfo:danfo@localhost:5672';
const databaseUrl =
  process.env.DATABASE_URL ?? 'postgres://danfo:danfo@localhost:5439/danfo';
const redisUrl = process.env.REDIS_URL ?? 'redis://localhost:6389';

const totalJobs = Number(process.env.BENCH_JOBS ?? 500);
const submitConcurrency = Number(process.env.BENCH_SUBMIT_CONCURRENCY ?? 25);
const workerCount = Number(process.env.BENCH_WORKERS ?? 4);
const workerPrefetch = Number(process.env.BENCH_PREFETCH ?? 10);

function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.min(
    sorted.length - 1,
    Math.max(0, Math.ceil((p / 100) * sorted.length) - 1),
  );
  return sorted[idx];
}

async function main() {
  const client = new DanfoClient({ apiUrl });
  const queue = `bench-${Date.now()}`;
  const priorities = ['critical', 'default', 'default', 'default', 'low'] as const;

  let completedCount = 0;
  const e2eLatenciesMs: number[] = [];
  const submittedAtById = new Map<string, number>();

  let resolveAllDone: () => void = () => {};
  const allDone = new Promise<void>((resolve) => {
    resolveAllDone = resolve;
  });

  // 1. Start N SDK workers
  const workers = Array.from({ length: workerCount }, (_, idx) =>
    new DanfoWorker({
      queue,
      rabbitUrl,
      databaseUrl,
      redisUrl,
      prefetch: workerPrefetch,
      workerId: `bench-worker-${idx + 1}`,
      handler: async (job) => {
        const started = submittedAtById.get(job.id);
        if (started !== undefined) {
          e2eLatenciesMs.push(Date.now() - started);
        }
        completedCount++;
        if (completedCount >= totalJobs) {
          resolveAllDone();
        }
        return { ok: true };
      },
    }),
  );

  await Promise.all(workers.map((w) => w.start()));

  console.log(
    `\n=== Danfo End-to-End Benchmark (jobs=${totalJobs}, submitConcurrency=${submitConcurrency}, workers=${workerCount}x${workerPrefetch}) ===`,
  );

  const apiLatenciesMs: number[] = [];
  let apiErrors = 0;
  let nextIdx = 0;

  const benchStart = Date.now();

  try {
    // 2. Blast POST /jobs with bounded concurrency
    const runners = Array.from({ length: submitConcurrency }, async () => {
      while (true) {
        const idx = nextIdx++;
        if (idx >= totalJobs) break;
        const priority = priorities[idx % priorities.length];
        const t0 = Date.now();
        try {
          const res = await client.queue(queue).add(
            'publish_post',
            { postId: `bench_${idx}`, platform: 'x' },
            { priority, tenantId: `tenant-${idx % 10}` },
          );
          apiLatenciesMs.push(Date.now() - t0);
          submittedAtById.set(res.job.id, t0);
        } catch {
          apiErrors++;
        }
      }
    });

    await Promise.all(runners);
    const submitDurationMs = Date.now() - benchStart;

    // 3. Wait for all workers to finish draining
    await Promise.race([
      allDone,
      new Promise<never>((_, reject) =>
        setTimeout(
          () =>
            reject(
              new Error(
                `Timed out waiting for completion (${completedCount}/${totalJobs} completed)`,
              ),
            ),
          60_000,
        ),
      ),
    ]);
    const totalDurationMs = Date.now() - benchStart;

    apiLatenciesMs.sort((a, b) => a - b);
    e2eLatenciesMs.sort((a, b) => a - b);

    const apiRps = ((totalJobs - apiErrors) / (submitDurationMs / 1000)).toFixed(1);
    const e2eJps = (completedCount / (totalDurationMs / 1000)).toFixed(1);

    console.log('\n--- Benchmark Results ---');
    console.log(`API Ingress (POST /jobs, PG + outbox txn):`);
    console.log(`  Requests     : ${totalJobs} (errors: ${apiErrors})`);
    console.log(`  Throughput   : ${apiRps} req/s (wall: ${submitDurationMs}ms)`);
    console.log(
      `  Latency (ms) : p50=${percentile(apiLatenciesMs, 50)}ms  p95=${percentile(apiLatenciesMs, 95)}ms  p99=${percentile(apiLatenciesMs, 99)}ms`,
    );
    console.log(`End-to-End Pipeline (API -> PG -> Outbox -> Rabbit -> Worker -> PG ack):`);
    console.log(`  Completed    : ${completedCount}/${totalJobs}`);
    console.log(`  Throughput   : ${e2eJps} jobs/s (wall: ${totalDurationMs}ms)`);
    console.log(
      `  Latency (ms) : p50=${percentile(e2eLatenciesMs, 50)}ms  p95=${percentile(e2eLatenciesMs, 95)}ms  p99=${percentile(e2eLatenciesMs, 99)}ms`,
    );
  } finally {
    await Promise.all(workers.map((w) => w.stop()));
  }
}

main().catch((err) => {
  console.error('[bench] Failed:', err);
  process.exit(1);
});
