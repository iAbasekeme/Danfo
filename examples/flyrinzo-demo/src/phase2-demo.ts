import assert from 'node:assert/strict';
import { DanfoClient, DanfoWorker } from '@danfo/sdk';

const apiUrl = process.env.API_URL ?? 'http://localhost:3000';
const rabbitUrl = process.env.RABBITMQ_URL ?? 'amqp://danfo:danfo@localhost:5672';
const databaseUrl =
  process.env.DATABASE_URL ?? 'postgres://danfo:danfo@localhost:5439/danfo';

async function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitForState(
  client: DanfoClient,
  jobId: string,
  targetStates: string[],
  timeoutMs = 15_000,
) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const res = await client.getJob(jobId);
    if (targetStates.includes(res.job.state)) {
      return res;
    }
    await sleep(150);
  }
  const latest = await client.getJob(jobId);
  throw new Error(
    `Timed out waiting for job ${jobId} to reach [${targetStates.join(', ')}] (current: ${latest.job.state})`,
  );
}

async function testRetriesAndBackoff(client: DanfoClient) {
  console.log('\n=== Scenario 1: Retries + exponential backoff ===');
  const queueName = 'phase2-retries';

  const worker = new DanfoWorker({
    queue: queueName,
    rabbitUrl,
    databaseUrl,
    workerId: 'retry-worker',
    handler: async (job) => {
      if (job.attempt < 3) {
        throw new Error(`Transient X API 503 on attempt ${job.attempt}`);
      }
      return { ok: true, succeededOnAttempt: job.attempt };
    },
  });

  await worker.start();
  try {
    const { job } = await client.queue(queueName).add(
      'publish_post',
      { postId: 'flaky_1' },
      { maxAttempts: 3, backoffBaseMs: 200 },
    );

    const final = await waitForState(client, job.id, ['completed', 'dead']);
    assert.equal(final.job.state, 'completed');
    assert.equal(final.job.attempt, 3);
    assert.equal(final.attempts.length, 3);
    assert.deepEqual(final.job.result, { ok: true, succeededOnAttempt: 3 });
    console.log(
      `[PASS] Job ${job.id} failed twice and succeeded on attempt #3 (${final.attempts.length} attempts recorded)`,
    );
  } finally {
    await worker.stop();
  }
}

async function testDlqAndReplay(client: DanfoClient) {
  console.log('\n=== Scenario 2: DLQ + Replay endpoint ===');
  const queueName = 'phase2-dlq';
  let allowSuccess = false;

  const worker = new DanfoWorker({
    queue: queueName,
    rabbitUrl,
    databaseUrl,
    workerId: 'dlq-worker',
    handler: async (job) => {
      if (!allowSuccess) {
        throw new Error(`Invalid OAuth token (attempt ${job.attempt})`);
      }
      return { replayed: true, attempt: job.attempt };
    },
  });

  await worker.start();
  try {
    const { job } = await client.queue(queueName).add(
      'publish_post',
      { postId: 'dlq_1' },
      { maxAttempts: 2, backoffBaseMs: 150 },
    );

    const dead = await waitForState(client, job.id, ['dead']);
    assert.equal(dead.job.state, 'dead');
    assert.equal(dead.job.attempt, 2);
    assert.equal(dead.attempts.length, 2);

    const dlqList = await client.listDeadJobs({ queue: queueName });
    assert.ok(
      dlqList.items.some((item) => item.job.id === job.id),
      'Dead job should appear in GET /jobs?state=dead',
    );
    console.log(
      `[INFO] Job ${job.id} landed in DLQ after ${dead.attempts.length} failed attempts; triggering replay...`,
    );

    // Fix the upstream issue and replay
    allowSuccess = true;
    const replayed = await client.replayJob(job.id, { additionalAttempts: 1 });
    assert.equal(replayed.job.state, 'scheduled');
    assert.equal(replayed.job.maxAttempts, 3);

    const completed = await waitForState(client, job.id, ['completed', 'dead']);
    assert.equal(completed.job.state, 'completed');
    assert.equal(completed.job.attempt, 3);
    assert.equal(completed.attempts.length, 3);
    assert.deepEqual(completed.job.result, { replayed: true, attempt: 3 });
    console.log(
      `[PASS] Replayed job ${job.id} completed on attempt #3 with full 3-attempt history preserved`,
    );
  } finally {
    await worker.stop();
  }
}

async function testLeaseReaperAndFencing(client: DanfoClient) {
  console.log('\n=== Scenario 3: Lease reaper + Zombie worker fencing ===');
  const queueName = 'phase2-fencing';
  let zombieDone: () => void = () => {};
  const zombieFinishedPromise = new Promise<void>((resolve) => {
    zombieDone = resolve;
  });

  // Zombie worker: disables lease renewal and stalls longer than leaseDurationMs
  const zombieWorker = new DanfoWorker({
    queue: queueName,
    rabbitUrl,
    databaseUrl,
    workerId: 'zombie-worker',
    autoRenewLease: false,
    prefetch: 1,
    handler: async (job) => {
      if (job.attempt === 1) {
        console.log(
          `[INFO] Zombie worker claimed attempt #1 of ${job.id}; stalling 2500ms without renewing 800ms lease...`,
        );
        await sleep(2500);
        zombieDone();
        return { from: 'zombie-attempt-1' };
      }
      return { from: 'unexpected-zombie' };
    },
  });

  // Healthy worker: only started after zombie claims attempt 1
  const healthyWorker = new DanfoWorker({
    queue: queueName,
    rabbitUrl,
    databaseUrl,
    workerId: 'healthy-worker',
    prefetch: 1,
    handler: async (job) => {
      console.log(
        `[INFO] Healthy worker claimed reaped job ${job.id} on attempt #${job.attempt}`,
      );
      await sleep(100);
      return { from: 'healthy-attempt-2', attempt: job.attempt };
    },
  });

  await zombieWorker.start();
  try {
    const { job } = await client.queue(queueName).add(
      'publish_post',
      { postId: 'zombie_1' },
      { maxAttempts: 2, backoffBaseMs: 150, leaseDurationMs: 800 },
    );

    // Wait until zombie claims attempt #1, then start healthy worker
    await waitForState(client, job.id, ['active']);
    await healthyWorker.start();

    // Wait for healthy worker to complete attempt #2 after reaper reaps attempt #1
    const completed = await waitForState(client, job.id, ['completed'], 15_000);
    assert.equal(completed.job.attempt, 2);
    assert.deepEqual(completed.job.result, {
      from: 'healthy-attempt-2',
      attempt: 2,
    });

    // Now wait until the zombie finishes its stall and attempts its late write
    await zombieFinishedPromise;
    await sleep(400);

    // Verify zombie's late completion was fenced out and did NOT overwrite Postgres
    const afterZombie = await client.getJob(job.id);
    assert.equal(afterZombie.job.state, 'completed');
    assert.equal(afterZombie.job.attempt, 2);
    assert.deepEqual(afterZombie.job.result, {
      from: 'healthy-attempt-2',
      attempt: 2,
    });
    assert.equal(afterZombie.attempts.length, 2);
    const attempt1 = afterZombie.attempts.find((a) => a.attemptNumber === 1);
    assert.equal(attempt1?.status, 'failed');
    assert.match(attempt1?.error ?? '', /Lease expired/);

    console.log(
      `[PASS] Lease reaper recovered job ${job.id} onto attempt #2 and fenced out zombie worker's late result`,
    );
  } finally {
    await Promise.all([zombieWorker.stop(), healthyWorker.stop()]);
  }
}

async function main() {
  const client = new DanfoClient({ apiUrl });
  await testRetriesAndBackoff(client);
  await testDlqAndReplay(client);
  await testLeaseReaperAndFencing(client);
  console.log('\nAll Phase 2 reliability scenarios passed!');
}

main().catch((err) => {
  console.error('[phase2-demo] Failed:', err);
  process.exit(1);
});
