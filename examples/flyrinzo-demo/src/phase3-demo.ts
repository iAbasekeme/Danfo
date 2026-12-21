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

async function testDelayedJob(client: DanfoClient) {
  console.log('\n=== Scenario 1: Delayed job (shared scheduled -> queued path) ===');
  const queueName = 'phase3-delayed';
  let executedAt = 0;

  const worker = new DanfoWorker({
    queue: queueName,
    rabbitUrl,
    databaseUrl,
    workerId: 'delayed-worker',
    handler: async (job) => {
      executedAt = Date.now();
      return { delayed: true, postId: job.payload.postId };
    },
  });

  await worker.start();
  try {
    const submittedAt = Date.now();
    const { job } = await client.queue(queueName).add(
      'publish_scheduled_post',
      { postId: 'post_delayed_1' },
      { delayMs: 1_500 },
    );

    assert.equal(job.state, 'scheduled', 'Delayed job must start in scheduled state');
    console.log(
      `[INFO] Enqueued delayed job=${job.id} state=${job.state} runAt=${job.runAt}`,
    );

    const final = await waitForState(client, job.id, ['completed', 'dead']);
    const elapsedMs = executedAt - submittedAt;
    assert.equal(final.job.state, 'completed');
    assert.ok(
      elapsedMs >= 1_400,
      `Expected delayed job to wait ~1500ms, ran after ${elapsedMs}ms`,
    );
    console.log(
      `[PASS] Delayed job ${job.id} executed after ${elapsedMs}ms and completed`,
    );
  } finally {
    await worker.stop();
  }
}

async function testCronSchedule(client: DanfoClient) {
  console.log('\n=== Scenario 2: Cron schedule (every 2 seconds) ===');
  const queueName = 'phase3-cron';
  const firedSlots: string[] = [];

  const worker = new DanfoWorker({
    queue: queueName,
    rabbitUrl,
    databaseUrl,
    workerId: 'cron-worker',
    handler: async (job) => {
      const meta = job.payload._cron as { scheduledFor?: string } | undefined;
      if (meta?.scheduledFor) {
        firedSlots.push(meta.scheduledFor);
        console.log(
          `[INFO] Cron worker executed job=${job.id} slot=${meta.scheduledFor}`,
        );
      }
      return { ok: true, slot: meta?.scheduledFor };
    },
  });

  await worker.start();
  const scheduleName = `flyrinzo-cron-${Date.now()}`;
  let scheduleId: string | null = null;

  try {
    const { schedule } = await client.createSchedule({
      name: scheduleName,
      queue: queueName,
      jobName: 'sync_analytics',
      payload: { workspace: 'flyrinzo' },
      cronExpr: '*/2 * * * * *', // 6-field cron: every 2 seconds
      timezone: 'UTC',
    });
    scheduleId = schedule.id;
    console.log(
      `[INFO] Created cron schedule=${schedule.id} expr="${schedule.cronExpr}" nextRunAt=${schedule.nextRunAt}`,
    );

    const deadline = Date.now() + 10_000;
    while (firedSlots.length < 2 && Date.now() < deadline) {
      await sleep(200);
    }

    assert.ok(
      firedSlots.length >= 2,
      `Expected at least 2 cron firings, got ${firedSlots.length}`,
    );
    assert.notEqual(
      firedSlots[0],
      firedSlots[1],
      'Cron firings should have distinct scheduledFor slots',
    );

    const paused = await client.updateSchedule(schedule.id, { enabled: false });
    assert.equal(paused.schedule.enabled, false);

    console.log(
      `[PASS] Cron schedule "${scheduleName}" fired ${firedSlots.length} distinct ticks and paused cleanly`,
    );
  } finally {
    if (scheduleId) {
      await client.deleteSchedule(scheduleId);
    }
    await worker.stop();
  }
}

async function main() {
  const client = new DanfoClient({ apiUrl });
  await testDelayedJob(client);
  await testCronSchedule(client);
  console.log('\nAll Phase 3 scheduling scenarios passed!');
}

main().catch((err) => {
  console.error('[phase3-demo] Failed:', err);
  process.exit(1);
});
