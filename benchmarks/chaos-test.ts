import assert from 'node:assert/strict';
import { spawn, type ChildProcess } from 'node:child_process';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { DanfoClient } from '@danfo/sdk';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(__dirname, '..');

const apiUrl = process.env.API_URL ?? 'http://localhost:3000';
const totalJobs = Number(process.env.CHAOS_JOBS ?? 20);
const workMs = Number(process.env.CHAOS_WORK_MS ?? 700);
const leaseDurationMs = Number(process.env.CHAOS_LEASE_MS ?? 1_500);

async function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function spawnWorker(queue: string, workerId: string, prefetch = 3): Promise<ChildProcess> {
  return new Promise((resolve, reject) => {
    const tsxBin = path.join(__dirname, 'node_modules', '.bin', 'tsx');
    let stderrBuf = '';
    const child = spawn(tsxBin, [path.join(__dirname, 'chaos-worker.ts')], {
      cwd: __dirname,
      env: {
        ...process.env,
        CHAOS_QUEUE: queue,
        WORKER_ID: workerId,
        WORK_MS: String(workMs),
        PREFETCH: String(prefetch),
      },
      stdio: ['ignore', 'pipe', 'pipe'],
    });

    const timer = setTimeout(() => {
      reject(new Error(`Timed out waiting for worker ${workerId} to become READY`));
    }, 10_000);

    child.stderr?.on('data', (chunk: Buffer) => {
      stderrBuf += chunk.toString('utf8');
    });

    child.stdout?.on('data', (chunk: Buffer) => {
      const text = chunk.toString('utf8');
      if (text.includes(`READY:${workerId}`)) {
        clearTimeout(timer);
        resolve(child);
      }
    });

    child.on('exit', (code, signal) => {
      clearTimeout(timer);
      if (code !== null && code !== 0 && signal !== 'SIGKILL') {
        reject(
          new Error(
            `Worker ${workerId} exited unexpectedly (code=${code}): ${stderrBuf}`,
          ),
        );
      }
    });
  });
}

async function main() {
  const client = new DanfoClient({ apiUrl });
  const queue = `chaos-${Date.now()}`;
  const victims: ChildProcess[] = [];
  const survivors: ChildProcess[] = [];

  console.log(
    `\n=== Danfo Chaos Test (jobs=${totalJobs}, workMs=${workMs}ms, leaseMs=${leaseDurationMs}ms) ===`,
  );

  try {
    // 1. Spawn 3 victim workers and 1 survivor worker
    const w1 = await spawnWorker(queue, 'chaos-victim-1', 4);
    const w2 = await spawnWorker(queue, 'chaos-victim-2', 4);
    const w3 = await spawnWorker(queue, 'chaos-victim-3', 4);
    const s1 = await spawnWorker(queue, 'chaos-survivor-1', 6);
    victims.push(w1, w2, w3);
    survivors.push(s1);
    console.log('[chaos] Spawned 4 OS worker processes (3 victims, 1 survivor)');

    // 2. Enqueue batch of jobs
    const submitted = await Promise.all(
      Array.from({ length: totalJobs }, (_, idx) =>
        client.queue(queue).add(
          'chaos_job',
          { idx },
          {
            maxAttempts: 4,
            backoffBaseMs: 200,
            leaseDurationMs,
          },
        ),
      ),
    );
    const jobIds = submitted.map((r) => r.job.id);
    console.log(`[chaos] Enqueued ${jobIds.length} jobs into queue "${queue}"`);

    // 3. Wait until jobs are actively in-flight on victim workers, then SIGKILL all 3 victims!
    await sleep(450);
    const killTime = Date.now();
    for (const v of victims) {
      v.kill('SIGKILL');
    }
    console.log('[chaos] Sent SIGKILL (-9) to 3 worker processes mid-job!');

    // Spawn 1 replacement worker to simulate autoscaling/restart
    const s2 = await spawnWorker(queue, 'chaos-survivor-2', 6);
    survivors.push(s2);

    // 4. Wait until every single job completes (0 lost, 0 dead)
    const deadline = Date.now() + 30_000;
    let finalStatuses = await Promise.all(jobIds.map((id) => client.getJob(id)));
    while (
      !finalStatuses.every((s) => s.job.state === 'completed' || s.job.state === 'dead') &&
      Date.now() < deadline
    ) {
      await sleep(250);
      finalStatuses = await Promise.all(jobIds.map((id) => client.getJob(id)));
    }

    const recoveryMs = Date.now() - killTime;
    const completed = finalStatuses.filter((s) => s.job.state === 'completed');
    const dead = finalStatuses.filter((s) => s.job.state === 'dead');
    const reapedJobs = finalStatuses.filter((s) =>
      s.attempts.some((a) => (a.error ?? '').includes('Lease expired')),
    );

    // Verify killed workers disappeared from Redis heartbeat registry
    await sleep(2_200);
    const health = await client.getWorkerHealth();
    const stillListedVictims = health.workers.filter((w) =>
      w.workerId.startsWith('chaos-victim-'),
    );

    assert.equal(completed.length, totalJobs, `Expected all ${totalJobs} jobs completed`);
    assert.equal(dead.length, 0, 'Expected 0 dead jobs');
    assert.ok(
      reapedJobs.length >= 1,
      'Expected at least 1 mid-flight job to be reaped after SIGKILL and recovered',
    );
    assert.equal(
      stillListedVictims.length,
      0,
      'Killed victim workers should expire from Redis heartbeat registry',
    );

    console.log('\n--- Chaos Test Results ---');
    console.log(`Total jobs submitted : ${totalJobs}`);
    console.log(`Jobs completed       : ${completed.length}/${totalJobs} (0 lost, 0 dead)`);
    console.log(`Jobs reaped & retried: ${reapedJobs.length}`);
    console.log(`Recovery wall time   : ${recoveryMs}ms`);
    console.log(`Stale victims in Redis: ${stillListedVictims.length}`);
    console.log('[PASS] Chaos test passed: 100% job completion under mid-job SIGKILL!');
  } finally {
    for (const child of [...victims, ...survivors]) {
      if (!child.killed) {
        child.kill('SIGTERM');
      }
    }
  }
}

main().catch((err) => {
  console.error('[chaos] Failed:', err);
  process.exit(1);
});
