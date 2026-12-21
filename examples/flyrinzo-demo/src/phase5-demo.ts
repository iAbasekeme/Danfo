import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { DanfoClient, DanfoWorker } from '@danfo/sdk';

const apiUrl = process.env.API_URL ?? 'http://localhost:3000';
const rabbitUrl = process.env.RABBITMQ_URL ?? 'amqp://danfo:danfo@localhost:5672';
const databaseUrl =
  process.env.DATABASE_URL ?? 'postgres://danfo:danfo@localhost:5439/danfo';
const redisUrl = process.env.REDIS_URL ?? 'redis://localhost:6389';

async function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitForCompleted(
  client: DanfoClient,
  jobId: string,
  timeoutMs = 15_000,
) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const res = await client.getJob(jobId);
    if (res.job.state === 'completed' || res.job.state === 'dead') {
      return res;
    }
    await sleep(150);
  }
  throw new Error(`Timed out waiting for job ${jobId}`);
}

async function testObservability() {
  const client = new DanfoClient({ apiUrl });
  const queueName = `phase5-obs-${Date.now()}`;
  const workerId = `obs-worker-${Date.now()}`;

  console.log('\n=== Scenario 1: Queue lag metrics before worker connects ===');
  const expectedTraceId = randomBytes(16).toString('hex');
  const rootSpanId = randomBytes(8).toString('hex');
  const incomingTraceparent = `00-${expectedTraceId}-${rootSpanId}-01`;

  const { job } = await client.queue(queueName).add(
    'publish_post',
    { postId: 'obs_post_1' },
    { traceparent: incomingTraceparent },
  );

  assert.ok(job.traceparent, 'API must persist traceparent on job');
  assert.ok(
    job.traceparent.startsWith(`00-${expectedTraceId}-`),
    `Job traceparent should preserve traceId ${expectedTraceId}, got ${job.traceparent}`,
  );
  assert.notEqual(
    job.traceparent,
    incomingTraceparent,
    'API span should create a new child spanId under the incoming traceparent',
  );

  // Let a little queue lag accumulate before starting worker
  await sleep(350);
  const queueMetrics = await client.getQueueMetrics();
  const q = queueMetrics.queues.find((item) => item.queue === queueName);
  assert.ok(q, `Queue "${queueName}" should appear in /metrics/queues`);
  assert.equal(q.counts.queued, 1);
  assert.ok(
    q.oldestQueuedAgeMs !== null && q.oldestQueuedAgeMs >= 200,
    `Expected oldestQueuedAgeMs >= 200, got ${q.oldestQueuedAgeMs}`,
  );
  console.log(
    `[PASS] /metrics/queues reported queue="${queueName}" queued=${q.counts.queued} oldestQueuedAgeMs=${q.oldestQueuedAgeMs}ms`,
  );

  console.log('\n=== Scenario 2: Worker heartbeats + OpenTelemetry trace API -> Worker ===');
  let workerTraceId: string | null = null;
  let workerTraceparent: string | null = null;

  const worker = new DanfoWorker({
    queue: queueName,
    rabbitUrl,
    databaseUrl,
    redisUrl,
    workerId,
    prefetch: 4,
    heartbeatIntervalMs: 500,
    heartbeatTtlMs: 5_000,
    handler: async (ctx) => {
      workerTraceId = ctx.traceId;
      workerTraceparent = ctx.traceparent;
      await sleep(100);
      return { traced: true, traceId: ctx.traceId };
    },
  });

  await worker.start();
  try {
    const completed = await waitForCompleted(client, job.id);
    assert.equal(completed.job.state, 'completed');

    // Verify end-to-end trace propagation: API -> PG -> Scheduler -> RabbitMQ -> Worker
    assert.equal(
      workerTraceId,
      expectedTraceId,
      `Worker traceId (${workerTraceId}) must match API root traceId (${expectedTraceId})`,
    );
    assert.ok(
      workerTraceparent && workerTraceparent !== job.traceparent,
      'Worker should execute inside a child span distinct from the API span',
    );
    console.log(
      `[PASS] OTel trace propagated end-to-end:\n  root   = ${incomingTraceparent}\n  api    = ${job.traceparent}\n  worker = ${workerTraceparent}`,
    );

    // Wait for next heartbeat tick so processedCount=1 is reflected in Redis
    await sleep(650);
    const overview = await client.getOverviewMetrics();
    assert.ok(overview.schedulerLeader, 'Overview should report active schedulerLeader');
    const health = overview.workers.workers.find((w) => w.workerId === workerId);
    assert.ok(health, `Worker ${workerId} should be listed in /metrics/workers`);
    assert.equal(health.status, 'healthy');
    assert.equal(health.queue, queueName);
    assert.equal(health.processedCount, 1);
    console.log(
      `[PASS] /metrics/overview reported leader="${overview.schedulerLeader}" and healthy worker="${health.workerId}" (processed=${health.processedCount}, ageMs=${health.ageMs}ms)`,
    );
  } finally {
    await worker.stop();
  }

  // Verify worker deregisters cleanly on stop
  const afterStop = await client.getWorkerHealth();
  assert.ok(
    !afterStop.workers.some((w) => w.workerId === workerId),
    'Stopped worker should no longer appear in healthy workers list',
  );
  console.log('[PASS] Worker heartbeat deregistered cleanly on shutdown');
  console.log('\nAll Phase 5 observability scenarios passed!');
}

testObservability().catch((err) => {
  console.error('[phase5-demo] Failed:', err);
  process.exit(1);
});
