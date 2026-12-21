import assert from 'node:assert/strict';
import { DanfoClient, DanfoWorker } from '@danfo/sdk';

const apiUrl = process.env.API_URL ?? 'http://localhost:3000';
const rabbitUrl = process.env.RABBITMQ_URL ?? 'amqp://danfo:danfo@localhost:5672';
const databaseUrl =
  process.env.DATABASE_URL ?? 'postgres://danfo:danfo@localhost:5439/danfo';
const redisUrl = process.env.REDIS_URL ?? 'redis://localhost:6389';

async function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitForAllCompleted(
  client: DanfoClient,
  jobIds: string[],
  timeoutMs = 20_000,
) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const statuses = await Promise.all(jobIds.map((id) => client.getJob(id)));
    if (statuses.every((s) => s.job.state === 'completed')) {
      return statuses;
    }
    await sleep(150);
  }
  throw new Error('Timed out waiting for all jobs to complete');
}

async function testWeightedPriorityBands(client: DanfoClient) {
  console.log('\n=== Scenario 1: Priority bands + weighted consume (6:3:1) ===');
  const queueName = `phase4-prio-${Date.now()}`;
  const jobIds: string[] = [];

  // Enqueue low, default, and critical BEFORE starting the worker so all 3 bands are backlogged
  for (let i = 0; i < 6; i++) {
    const res = await client
      .queue(queueName)
      .add('batch_job', { idx: i, band: 'low' }, { priority: 'low' });
    jobIds.push(res.job.id);
  }
  for (let i = 0; i < 6; i++) {
    const res = await client
      .queue(queueName)
      .add('batch_job', { idx: i, band: 'default' }, { priority: 'default' });
    jobIds.push(res.job.id);
  }
  for (let i = 0; i < 6; i++) {
    const res = await client
      .queue(queueName)
      .add('batch_job', { idx: i, band: 'critical' }, { priority: 'critical' });
    jobIds.push(res.job.id);
  }

  // Wait briefly so outbox relay publishes all 18 messages into RabbitMQ bands
  await sleep(600);

  const executionOrder: string[] = [];
  const worker = new DanfoWorker({
    queue: queueName,
    rabbitUrl,
    databaseUrl,
    redisUrl,
    prefetch: 1,
    priorityWeights: { critical: 6, default: 3, low: 1 },
    workerId: 'prio-worker',
    handler: async (job) => {
      executionOrder.push(job.priority);
      await sleep(30);
      return { order: executionOrder.length, priority: job.priority };
    },
  });

  await worker.start();
  try {
    await waitForAllCompleted(client, jobIds);
    assert.equal(executionOrder.length, 18);

    const firstTen = executionOrder.slice(0, 10);
    const critInFirstTen = firstTen.filter((p) => p === 'critical').length;
    const defInFirstTen = firstTen.filter((p) => p === 'default').length;
    const lowInFirstTen = firstTen.filter((p) => p === 'low').length;

    console.log(
      `[INFO] First 10 executed: [${firstTen.join(', ')}] (critical=${critInFirstTen}, default=${defInFirstTen}, low=${lowInFirstTen})`,
    );
    assert.ok(
      critInFirstTen >= 5,
      `Expected >=5 critical jobs in first 10, got ${critInFirstTen}`,
    );
    assert.ok(
      lowInFirstTen >= 1,
      `Expected >=1 low job in first 10 (no starvation), got ${lowInFirstTen}`,
    );
    console.log('[PASS] Weighted priority bands prioritized critical jobs without starving low');
  } finally {
    await worker.stop();
  }
}

async function testConcurrencySemaphore(client: DanfoClient) {
  console.log('\n=== Scenario 2: Redis concurrency semaphore (limit=2 across 2 workers) ===');
  const queueName = `phase4-sem-${Date.now()}`;
  const concurrencyKey = `x-account:${Date.now()}`;

  let active = 0;
  let maxObservedActive = 0;

  const makeWorker = (workerId: string) =>
    new DanfoWorker({
      queue: queueName,
      rabbitUrl,
      databaseUrl,
      redisUrl,
      prefetch: 5,
      workerId,
      handler: async (job) => {
        active++;
        if (active > maxObservedActive) maxObservedActive = active;
        await sleep(300);
        active--;
        return { workerId, idx: job.payload.idx };
      },
    });

  const w1 = makeWorker('sem-worker-1');
  const w2 = makeWorker('sem-worker-2');
  await Promise.all([w1.start(), w2.start()]);

  try {
    const submitted = await Promise.all(
      Array.from({ length: 6 }, (_, idx) =>
        client.queue(queueName).add(
          'publish_post',
          { idx },
          { concurrencyKey, concurrencyLimit: 2 },
        ),
      ),
    );
    const jobIds = submitted.map((r) => r.job.id);
    const results = await waitForAllCompleted(client, jobIds);

    assert.ok(
      maxObservedActive <= 2,
      `Expected max concurrent active <= 2, observed ${maxObservedActive}`,
    );
    for (const res of results) {
      assert.equal(
        res.job.attempt,
        1,
        'Semaphore deferral should not consume retry attempts',
      );
    }
    console.log(
      `[PASS] 6 jobs completed with maxObservedActive=${maxObservedActive} (limit=2) and 0 wasted attempts`,
    );
  } finally {
    await Promise.all([w1.stop(), w2.stop()]);
  }
}

async function testPerTenantRateLimit(client: DanfoClient) {
  console.log('\n=== Scenario 3: Per-tenant sliding-window rate limit (2 jobs / 1200ms) ===');
  const queueName = `phase4-rl-${Date.now()}`;
  const tenantId = `tenant-acme-${Date.now()}`;
  const startTimes: number[] = [];

  const worker = new DanfoWorker({
    queue: queueName,
    rabbitUrl,
    databaseUrl,
    redisUrl,
    prefetch: 5,
    tenantRateLimit: { maxJobs: 2, windowMs: 1_200 },
    workerId: 'rl-worker',
    handler: async (job) => {
      startTimes.push(Date.now());
      await sleep(50);
      return { tenantId: job.tenantId, idx: job.payload.idx };
    },
  });

  await worker.start();
  try {
    const submitted = await Promise.all(
      Array.from({ length: 4 }, (_, idx) =>
        client.queue(queueName).add('send_webhook', { idx }, { tenantId }),
      ),
    );
    const jobIds = submitted.map((r) => r.job.id);
    const results = await waitForAllCompleted(client, jobIds);

    startTimes.sort((a, b) => a - b);
    const spanMs = startTimes[startTimes.length - 1] - startTimes[0];
    console.log(
      `[INFO] 4 jobs for ${tenantId} started across ${spanMs}ms (limit: 2 per 1200ms)`,
    );
    assert.ok(
      spanMs >= 1_000,
      `Expected 4 jobs at 2/1200ms to span >=1000ms, spanned ${spanMs}ms`,
    );
    for (const res of results) {
      assert.equal(
        res.job.attempt,
        1,
        'Rate-limit deferral should not consume retry attempts',
      );
    }
    console.log(
      `[PASS] Per-tenant rate limit throttled smoothly over ${spanMs}ms with 0 failed attempts`,
    );
  } finally {
    await worker.stop();
  }
}

async function main() {
  const client = new DanfoClient({ apiUrl });
  await testWeightedPriorityBands(client);
  await testConcurrencySemaphore(client);
  await testPerTenantRateLimit(client);
  console.log('\nAll Phase 4 control scenarios passed!');
}

main().catch((err) => {
  console.error('[phase4-demo] Failed:', err);
  process.exit(1);
});
