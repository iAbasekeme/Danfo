import { DanfoClient, DanfoWorker } from '@danfo/sdk';

const apiUrl = process.env.API_URL ?? 'http://localhost:3000';
const rabbitUrl = process.env.RABBITMQ_URL ?? 'amqp://danfo:danfo@localhost:5672';
const databaseUrl =
  process.env.DATABASE_URL ?? 'postgres://danfo:danfo@localhost:5432/danfo';

async function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function main() {
  const client = new DanfoClient({ apiUrl });

  // 1. Start a Flyrinzo SDK worker
  const worker = new DanfoWorker({
    queue: 'default',
    rabbitUrl,
    databaseUrl,
    prefetch: 5,
    workerId: 'flyrinzo-worker-1',
    handler: async (job) => {
      console.log(
        `[flyrinzo] Executing ${job.name} (job=${job.id}, attempt=${job.attempt})`,
        job.payload,
      );
      await sleep(150);
      return {
        published: true,
        platform: job.payload.platform,
        postId: job.payload.postId,
        publishedAt: new Date().toISOString(),
      };
    },
  });

  await worker.start();

  try {
    // 2. Submit a scheduled post job with an idempotency key
    const idempotencyKey = `flyrinzo-post-${Date.now()}`;
    const first = await client.queue('default').add(
      'publish_post',
      {
        postId: 'post_9842',
        platform: 'x',
        body: 'Danfo Phase 1 core loop is live!',
      },
      { idempotencyKey },
    );
    console.log(
      `[flyrinzo] Enqueued job=${first.job.id} state=${first.job.state} deduplicated=${first.deduplicated}`,
    );

    // 3. Re-submit with the same idempotency key to prove deduplication
    const duplicate = await client.queue('default').add(
      'publish_post',
      {
        postId: 'post_9842',
        platform: 'x',
        body: 'Danfo Phase 1 core loop is live!',
      },
      { idempotencyKey },
    );
    console.log(
      `[flyrinzo] Duplicate submit returned job=${duplicate.job.id} deduplicated=${duplicate.deduplicated}`,
    );

    // 4. Poll API until job reaches terminal state
    const deadline = Date.now() + 10_000;
    while (Date.now() < deadline) {
      const status = await client.getJob(first.job.id);
      if (status.job.state === 'completed' || status.job.state === 'dead') {
        console.log('[flyrinzo] Final job state:', JSON.stringify(status, null, 2));
        return;
      }
      await sleep(200);
    }

    throw new Error(`Timed out waiting for job ${first.job.id} to complete`);
  } finally {
    await worker.stop();
  }
}

main().catch((err) => {
  console.error('[flyrinzo] Demo failed:', err);
  process.exit(1);
});
