import { randomBytes } from 'node:crypto';
import { DispatchClient, ClientHttpError } from './client.js';
import { sleep } from './util.js';

/**
 * 独立工作进程：只通过 HTTP 与派工服务交互，与其他 worker 进程竞争领活。
 *
 * 环境变量：
 *   SERVER_URL        服务地址（默认 http://127.0.0.1:8787）
 *   WORKER_ID         进程标识（默认 worker-<pid>-<随机>）
 *   POLL_INTERVAL_MS  无活时轮询间隔（默认 150）
 *   WORK_MS           模拟单个作业的执行耗时基数（默认 120）
 *   CLAIM_TTL_MS      向服务申请的回执期限（默认 30000）
 */
const SERVER_URL = process.env.SERVER_URL ?? 'http://127.0.0.1:8787';
const WORKER_ID = process.env.WORKER_ID ?? `worker-${process.pid}-${randomBytes(3).toString('hex')}`;
const POLL_INTERVAL_MS = Number(process.env.POLL_INTERVAL_MS ?? 150);
const WORK_MS = Number(process.env.WORK_MS ?? 120);
const CLAIM_TTL_MS = Number(process.env.CLAIM_TTL_MS ?? 30_000);

const client = new DispatchClient(SERVER_URL);
let stopping = false;
for (const sig of ['SIGINT', 'SIGTERM'] as const) {
  process.on(sig, () => {
    stopping = true;
  });
}

let claimed = 0;
let completed = 0;
let expired = 0;
let failed = 0;

async function main(): Promise<void> {
  console.log(`[${WORKER_ID}] 启动，服务=${SERVER_URL}，轮询=${POLL_INTERVAL_MS}ms，模拟工时≈${WORK_MS}ms，回执期限=${CLAIM_TTL_MS}ms`);

  // 等待服务就绪（验证脚本也会做健康检查，这里让 worker 可独立先启动）。
  await client.waitFor('服务健康检查', async () => {
    try {
      await client.health();
      return true;
    } catch {
      return false;
    }
  }, { timeoutMs: 30_000, intervalMs: 200 });
  console.log(`[${WORKER_ID}] 服务已就绪，开始竞争领活`);

  while (!stopping) {
    let claim;
    try {
      ({ claim } = await client.claimNext({ workerId: WORKER_ID, ttlMs: CLAIM_TTL_MS }));
    } catch (err) {
      failed += 1;
      console.error(`[${WORKER_ID}] 领取请求失败: ${(err as Error).message}；${POLL_INTERVAL_MS * 4}ms 后重试`);
      await sleep(POLL_INTERVAL_MS * 4);
      continue;
    }

    if (!claim) {
      await sleep(POLL_INTERVAL_MS + Math.random() * POLL_INTERVAL_MS);
      continue;
    }

    claimed += 1;
    console.log(
      `[${WORKER_ID}] ▶ 领取作业 ${claim.jobId}（${claim.priority === 'urgent' ? '🔴紧急' : '⚪普通'}）` +
        ` 回执=${claim.claimId} 原定期限=${claim.expiresAt}`,
    );

    // 模拟实际地图发布作业执行；耗时带抖动。
    await sleep(WORK_MS + Math.floor(Math.random() * Math.max(1, Math.floor(WORK_MS * 0.6))));

    if (stopping) {
      // 收到退出信号：不再确认；回执到期后服务会让其他进程接手（或本进程重启后重新竞争）。
      console.log(`[${WORKER_ID}] 收到停止信号，放弃确认 ${claim.claimId}（回执仍以原期限为准）`);
      break;
    }

    try {
      const { claim: done } = await client.completeClaim(claim.claimId, WORKER_ID);
      if (done.status === 'done') {
        completed += 1;
        console.log(`[${WORKER_ID}] ✔ 完成作业 ${claim.jobId} 回执=${claim.claimId}`);
      } else {
        console.warn(`[${WORKER_ID}] 作业 ${claim.jobId} 确认后状态=${done.status}`);
      }
    } catch (err) {
      if (err instanceof ClientHttpError && err.code === 'claim_expired') {
        expired += 1;
        console.warn(`[${WORKER_ID}] ⏳ 回执 ${claim.claimId} 已过原定期限失效，作业 ${claim.jobId} 由其他进程接手`);
      } else {
        failed += 1;
        console.error(`[${WORKER_ID}] 确认完成失败 ${claim.claimId}: ${(err as Error).message}`);
      }
    }
  }

  console.log(`[${WORKER_ID}] 退出统计: 领取=${claimed} 完成=${completed} 到期失效=${expired} 失败=${failed}`);
  process.exit(0);
}

main().catch((err) => {
  console.error(`[${WORKER_ID}] 致命错误:`, err);
  process.exit(1);
});
