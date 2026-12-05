import { randomBytes } from 'node:crypto';
import { resolve } from 'node:path';
import { DispatchClient, ClientHttpError } from './client.js';
import type { ClaimDto } from './service.js';
import { newId, sleep } from './util.js';
import { WorkerStateStore, type AssignmentRecord, type PendingRecord } from './worker-state.js';

/**
 * 独立工作进程：只通过 HTTP 与派工服务交互，与其他 worker 进程竞争领活。
 *
 * 响应丢失恢复协议（本文件核心）：
 *   1. 每次领取前生成随机 claimKey，并把“领取意图”原子写入本地唯一状态文件；
 *   2. 拿到回执后立刻把 {claimId, jobId, expiresAtEpochMs} 持久化为分配记录，再执行作业；
 *   3. 确认完成前把阶段置为 complete-sent；
 *   4. 任何“已提交但响应丢失”（连接重置/超时/无响应）都不猜测结果：
 *      - 进程内：退避后用同一 claimKey 幂等重试领取，或 GET 原回执查清；
 *      - 进程被 SIGKILL 重启后：启动即读本地状态，先恢复上一笔，恢复期间绝不领取新作业；
 *   5. 查清后的处置：
 *      - 回执 done → 作业已提交完成，直接记为完成并跳过重跑（不再执行/不再确认）；
 *      - 回执 active 且仍在原绝对期限内 → 沿用原作业/原回执/原期限继续执行并确认；
 *      - 回执 expired 或已过原期限 → 清除本地记录，回到独立竞争；作业可由其他 worker 接手；
 *   6. 空轮询不落任何持久记录（意图文件在拿到 null 后立即删除），状态文件恒为 0/1 个、
 *      数百字节，不随轮询次数增长。
 *
 * 环境变量：
 *   SERVER_URL             服务地址（默认 http://127.0.0.1:8787）
 *   WORKER_ID              进程稳定标识（重启恢复必须复用同一 ID 与同一状态目录）
 *   WORKER_STATE_DIR       本地恢复状态目录（默认 <cwd>/data/worker-state）
 *   POLL_INTERVAL_MS       无活时轮询间隔（默认 150）
 *   WORK_MS                模拟单个作业执行耗时基数（默认 120）
 *   CLAIM_TTL_MS           申请的回执期限（默认 30000）
 *   RECOVERY_BACKOFF_MS    结果未明时恢复查询前的退避（默认 500；验证脚本用它制造强杀窗口）
 */
const SERVER_URL = process.env.SERVER_URL ?? 'http://127.0.0.1:8787';
const WORKER_ID = process.env.WORKER_ID ?? `worker-${process.pid}-${randomBytes(3).toString('hex')}`;
const POLL_INTERVAL_MS = Number(process.env.POLL_INTERVAL_MS ?? 150);
const WORK_MS = Number(process.env.WORK_MS ?? 120);
const CLAIM_TTL_MS = Number(process.env.CLAIM_TTL_MS ?? 30_000);
const RECOVERY_BACKOFF_MS = (() => {
  const n = Number(process.env.RECOVERY_BACKOFF_MS ?? 500);
  return Number.isFinite(n) && n >= 0 ? n : 500;
})();
const STATE_DIR = process.env.WORKER_STATE_DIR
  ? resolve(process.env.WORKER_STATE_DIR)
  : resolve(process.cwd(), 'data', 'worker-state');

const client = new DispatchClient(SERVER_URL);
const store = new WorkerStateStore(STATE_DIR, WORKER_ID);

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
let recoveredActive = 0;
let recoveredDone = 0;
let recoveredExpired = 0;
let recoveredMissing = 0;

function log(msg: string): void {
  console.log(`[${WORKER_ID}] ${msg}`);
}

function errText(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

interface AdoptedClaim {
  claim: ClaimDto;
  claimKey: string;
}

/** 构造并持久化一条 assignment 记录（claimed / complete-sent 共用）。 */
function persistAssignment(claim: ClaimDto, claimKey: string, phase: 'claimed' | 'complete-sent'): AssignmentRecord {
  const prev = store.load()?.pending;
  const createdAt =
    prev && prev.kind === 'assignment' && prev.claimId === claim.claimId
      ? prev.createdAtEpochMs
      : Date.parse(claim.createdAt) || Date.now();
  const record: AssignmentRecord = {
    kind: 'assignment',
    claimKey,
    claimId: claim.claimId,
    jobId: claim.jobId,
    expiresAtEpochMs: claim.expiresAtEpochMs,
    phase,
    createdAtEpochMs: createdAt,
    updatedAtEpochMs: Date.now(),
  };
  store.savePending(record);
  return record;
}

/**
 * 查清一笔未决操作的权威结果。结果持续未明（网络错误/5xx）时按退避重试，
 * 调用方在拿到终态或有效回执前不会领取新作业。
 */
async function resolvePending(pending: PendingRecord): Promise<AdoptedClaim | null> {
  let attempt = 0;
  while (!stopping) {
    try {
      let claim: ClaimDto | null;
      if (pending.kind === 'claim-intent') {
        // 迟到的领取重试：同一 claimKey 幂等回放。原领取若已提交，服务端返回同一回执，
        // 不选新作业、不插新回执；若原请求根本没到服务端，才会正常领取一项。
        const resp = await client.claimNext({
          workerId: WORKER_ID,
          ttlMs: pending.ttlMs,
          claimKey: pending.claimKey,
        });
        claim = resp.claim;
        if (!claim) {
          store.clear();
          log(`RECOVERY_RESULT=empty claimKey=${pending.claimKey}（该领取意图未产生回执，清除本地记录）`);
          return null;
        }
      } else {
        const resp = await client.getClaim(pending.claimId);
        claim = resp.claim;
      }

      // 已提交完成且响应丢失：作业/回执已是 done —— 直接记完成，跳过重跑与再次确认。
      if (claim.status === 'done') {
        recoveredDone += 1;
        store.clear();
        log(
          `RECOVERY_RESULT=done claimId=${claim.claimId} jobId=${claim.jobId} ` +
            `expiresAtEpochMs=${claim.expiresAtEpochMs} SKIP_RERUN=1（完成已提交，直接记为完成并跳过重跑）`,
        );
        return null;
      }

      // 原回执已过期（或已过写入时的绝对期限）：立即失效语义，作业由其他 worker 接手。
      if (claim.status === 'expired' || claim.expired || claim.expiresAtEpochMs <= Date.now()) {
        recoveredExpired += 1;
        store.clear();
        log(
          `RECOVERY_RESULT=expired claimId=${claim.claimId} jobId=${claim.jobId} ` +
            `expiresAtEpochMs=${claim.expiresAtEpochMs}（原回执超过绝对期限，作业可由其他 worker 接手）`,
        );
        return null;
      }

      // 仍在原期限内：找回的是同一个作业、同一张回执、同一个绝对到期时间。
      recoveredActive += 1;
      persistAssignment(claim, pending.claimKey, 'claimed');
      log(
        `RECOVERY_RESULT=active claimId=${claim.claimId} jobId=${claim.jobId} ` +
          `expiresAtEpochMs=${claim.expiresAtEpochMs} workerId=${claim.workerId} ` +
          `REPLAY_VIA=${pending.kind === 'claim-intent' ? 'claim-key' : 'claim-id'}`,
      );
      return { claim, claimKey: pending.claimKey };
    } catch (err) {
      if (err instanceof ClientHttpError && err.status === 404 && err.code === 'claim_not_found' && pending.kind === 'assignment') {
        recoveredMissing += 1;
        store.clear();
        log(`RECOVERY_RESULT=missing claimId=${pending.claimId}（服务端已无此回执，按终态处理并恢复竞争）`);
        return null;
      }
      attempt += 1;
      const backoff = Math.min(RECOVERY_BACKOFF_MS * Math.min(attempt, 5), 4000);
      console.error(
        `[${WORKER_ID}] 恢复查询结果未明: ${errText(err)}；上一笔未查清前暂停领取，${backoff}ms 后重试 #${attempt}`,
      );
      await sleep(backoff);
    }
  }
  return null;
}

/** 执行一次已确定归属的作业，并用原回执确认；确认响应丢失时保留记录交主循环恢复。 */
async function runAssignment(adopted: AdoptedClaim, viaRecovery: boolean): Promise<void> {
  const { claim, claimKey } = adopted;
  persistAssignment(claim, claimKey, 'claimed');
  claimed += 1;
  log(
    `▶ 领取作业 ${claim.jobId}（${claim.priority === 'urgent' ? '🔴紧急' : '⚪普通'}）` +
      ` 回执=${claim.claimId} 原定期限=${claim.expiresAt}${viaRecovery ? '（强杀重启后恢复沿用原回执）' : ''}`,
  );

  // 模拟实际地图发布作业执行；耗时带抖动。
  await sleep(WORK_MS + Math.floor(Math.random() * Math.max(1, Math.floor(WORK_MS * 0.6))));

  if (stopping) {
    // 收到退出信号：不再确认；assignment 记录留在磁盘，重启后按原期限恢复或到期被接手。
    log(`收到停止信号，放弃确认 ${claim.claimId}（本地记录已持久化，重启可恢复；回执仍以原期限为准）`);
    return;
  }

  persistAssignment(claim, claimKey, 'complete-sent');
  try {
    const { claim: done } = await client.completeClaim(claim.claimId, WORKER_ID);
    if (done.status === 'done') {
      completed += 1;
      store.clear();
      log(`✔ 完成作业 ${claim.jobId} 回执=${claim.claimId}`);
    } else if (done.status === 'expired') {
      expired += 1;
      store.clear();
      log(`⏳ 回执 ${claim.claimId} 已过原定期限失效，作业 ${claim.jobId} 由其他进程接手`);
    } else {
      console.warn(`[${WORKER_ID}] 作业 ${claim.jobId} 确认后状态=${done.status}；保留本地未决记录，下一轮先恢复`);
    }
  } catch (err) {
    if (err instanceof ClientHttpError && err.code === 'claim_expired') {
      expired += 1;
      store.clear();
      log(`⏳ 回执 ${claim.claimId} 已过原定期限失效，作业 ${claim.jobId} 由其他进程接手`);
      return;
    }
    failed += 1;
    // 响应可能已被服务端提交（完成已落库）也可能未到达：不猜结果，保留 complete-sent，
    // 退避后回到主循环顶部走权威恢复——在查清前不会推进/领取任何新作业。
    console.error(
      `[${WORKER_ID}] COMPLETE_RESPONSE_LOST claimId=${claim.claimId} jobId=${claim.jobId} ` +
        `确认结果未明: ${errText(err)}；保留持久记录，暂停领取并恢复`,
    );
    await sleep(RECOVERY_BACKOFF_MS);
  }
}

async function main(): Promise<void> {
  log(
    `启动，服务=${SERVER_URL}，状态目录=${STATE_DIR}，轮询=${POLL_INTERVAL_MS}ms，` +
      `模拟工时≈${WORK_MS}ms，回执期限=${CLAIM_TTL_MS}ms，恢复退避=${RECOVERY_BACKOFF_MS}ms`,
  );

  // 等待服务就绪（验证脚本也会做健康检查，这里让 worker 可独立先启动；服务强杀重启期间会在此等待）。
  await client.waitFor('服务健康检查', async () => {
    try {
      await client.health();
      return true;
    } catch {
      return false;
    }
  }, { timeoutMs: 60_000, intervalMs: 200 });
  log('服务已就绪');

  while (!stopping) {
    // ① 任何未决本地记录（启动残留 / 上一轮响应丢失）都优先恢复；未查清前不领取新作业。
    const onDisk = store.load();
    if (onDisk?.pending) {
      const p = onDisk.pending;
      log(`发现本地未决记录 kind=${p.kind}${'claimId' in p ? ` claimId=${p.claimId}` : ` claimKey=${p.claimKey}`}；先查清上一笔结果，恢复期间暂停领取`);
      const adopted = await resolvePending(p);
      if (stopping) break;
      if (adopted) await runAssignment(adopted, true);
      continue;
    }

    // ② 正常竞争领取：先持久化本次领取意图（含幂等键），再发请求。
    const claimKey = newId('ck');
    store.savePending({
      kind: 'claim-intent',
      claimKey,
      ttlMs: CLAIM_TTL_MS,
      createdAtEpochMs: Date.now(),
    });

    let claim: ClaimDto | null = null;
    try {
      const resp = await client.claimNext({ workerId: WORKER_ID, ttlMs: CLAIM_TTL_MS, claimKey });
      claim = resp.claim;
    } catch (err) {
      failed += 1;
      console.error(
        `[${WORKER_ID}] CLAIM_RESPONSE_LOST claimKey=${claimKey} 领取结果未明: ${errText(err)}；` +
          `暂停领取，${RECOVERY_BACKOFF_MS}ms 后按同一 claimKey 恢复`,
      );
      await sleep(RECOVERY_BACKOFF_MS);
      // 意图记录仍在磁盘：下一轮顶部 resolvePending 用同一 key 幂等重试。
      continue;
    }

    if (!claim) {
      // 空轮询：删除意图记录——空轮询不留下任何持久记录，更不会线性增长。
      store.clear();
      await sleep(POLL_INTERVAL_MS + Math.random() * POLL_INTERVAL_MS);
      continue;
    }

    await runAssignment({ claim, claimKey }, false);
  }

  log(
    `退出统计: 领取=${claimed} 完成=${completed} 到期失效=${expired} 失败=${failed} | ` +
      `恢复: 有效回执=${recoveredActive} 已完成跳过=${recoveredDone} 过期=${recoveredExpired} 缺失=${recoveredMissing}`,
  );
  process.exit(0);
}

main().catch((err) => {
  console.error(`[${WORKER_ID}] 致命错误:`, err);
  process.exit(1);
});
