import { randomBytes } from 'node:crypto';
import { mkdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DispatchClient, ClientHttpError } from './client.js';
import { sleep } from './util.js';
import { artifactContent, expectedSha256 } from './artifact-content.js';

/**
 * 独立工作进程：只通过 HTTP 与派工服务交互，与其他 worker 进程竞争领活。
 *
 * 环境变量：
 *   SERVER_URL        服务地址（默认 http://127.0.0.1:8787）
 *   WORKER_ID         进程标识（默认 worker-<pid>-<随机>）
 *   POLL_INTERVAL_MS  无活时轮询间隔（默认 150）
 *   WORK_MS           模拟单个作业的执行耗时基数（默认 120）
 *   CLAIM_TTL_MS      向服务申请的回执期限（默认 30000）
 *   ARTIFACT_SIZE     有产物作业每个输出文件的字节数（默认 65536；验证可设为 64MiB）
 *   WORK_DIR          下载前置产物的本地工作目录（默认系统临时目录下子目录）
 */
const SERVER_URL = process.env.SERVER_URL ?? 'http://127.0.0.1:8787';
const WORKER_ID = process.env.WORKER_ID ?? `worker-${process.pid}-${randomBytes(3).toString('hex')}`;
const POLL_INTERVAL_MS = Number(process.env.POLL_INTERVAL_MS ?? 150);
const WORK_MS = Number(process.env.WORK_MS ?? 120);
const CLAIM_TTL_MS = Number(process.env.CLAIM_TTL_MS ?? 30_000);
const ARTIFACT_SIZE = Number(process.env.ARTIFACT_SIZE ?? 64 * 1024);
const WORK_DIR = process.env.WORK_DIR ?? join(tmpdir(), `map-dispatch-worker-${process.pid}`);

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
let artifactsUploaded = 0;
let artifactsDownloaded = 0;

/** 读取各直接前置“获准完成的那次执行”所交的文件（流式落到本地工作目录并复核哈希）。 */
async function fetchPredecessorArtifacts(jobId: string, dependencyIds: string[]): Promise<void> {
  if (dependencyIds.length === 0) return;
  const jobDir = join(WORK_DIR, jobId);
  await mkdir(jobDir, { recursive: true });
  for (const depId of dependencyIds) {
    const { artifacts } = await client.listJobArtifacts(depId);
    for (const art of artifacts) {
      const dest = join(jobDir, `${depId}__${art.name}`);
      const got = await client.downloadJobArtifact(depId, art.name, dest);
      if (got.sha256 !== art.sha256 || got.bytes !== art.sizeBytes || got.headerSha256 !== art.sha256) {
        throw new Error(
          `前置 ${depId}/${art.name} 下载校验失败：本地=${got.sha256} 回执=${art.sha256} 大小=${got.bytes}/${art.sizeBytes}`,
        );
      }
      artifactsDownloaded += 1;
      console.log(
        `[${WORKER_ID}]   ⤓ 读取前置产物 ${depId}/${art.name}（${got.bytes} 字节，${got.chunks} 块，sha256 一致）`,
      );
    }
  }
}

/** 把作业声明的每个产物以流式上传交齐（生成即发送，不整文件缓冲）。 */
async function produceArtifacts(
  claimId: string,
  jobId: string,
  specs: { name: string }[],
): Promise<void> {
  for (const spec of specs) {
    const source = artifactContent(jobId, spec.name, ARTIFACT_SIZE);
    const up = await client.uploadArtifact(claimId, jobId, spec.name, source);
    const want = await expectedSha256(jobId, spec.name, ARTIFACT_SIZE);
    if (up.artifact.sha256 !== want || up.clientSha256 !== want || up.artifact.sizeBytes !== ARTIFACT_SIZE) {
      throw new Error(
        `产物 ${jobId}/${spec.name} 上传校验失败：服务端=${up.artifact.sha256} 客户端=${up.clientSha256} 期望=${want}`,
      );
    }
    artifactsUploaded += 1;
    console.log(
      `[${WORKER_ID}]   ⤒ 已交产物 ${jobId}/${spec.name}（${up.bytes} 字节，${up.chunks} 块，单块峰值 ${up.maxChunkBytes} 字节，sha256 一致）`,
    );
  }
}

async function main(): Promise<void> {
  await mkdir(WORK_DIR, { recursive: true });
  console.log(
    `[${WORKER_ID}] 启动，服务=${SERVER_URL}，轮询=${POLL_INTERVAL_MS}ms，模拟工时≈${WORK_MS}ms，` +
      `回执期限=${CLAIM_TTL_MS}ms，产物大小=${ARTIFACT_SIZE} 字节，工作目录=${WORK_DIR}`,
  );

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
        ` 回执=${claim.claimId} 原定期限=${claim.expiresAt}` +
        (claim.artifactSpecs.length ? ` 待交产物=${claim.artifactSpecs.map((a) => a.name).join(',')}` : '（无产物作业）'),
    );

    try {
      // 1) 读取各直接前置获准完成的那次执行所交的文件。
      const job = (await client.getJob(claim.jobId)).job;
      await fetchPredecessorArtifacts(claim.jobId, job.dependencies.map((d) => d.id));

      // 2) 模拟实际地图发布作业执行；耗时带抖动。
      await sleep(WORK_MS + Math.floor(Math.random() * Math.max(1, Math.floor(WORK_MS * 0.6))));
      if (stopping) {
        console.log(`[${WORKER_ID}] 收到停止信号，放弃确认 ${claim.claimId}（回执仍以原期限为准）`);
        break;
      }

      // 3) 交齐声明产物（无产物作业跳过）。
      await produceArtifacts(claim.claimId, claim.jobId, claim.artifactSpecs);

      // 4) 持有效回执确认完成；服务端闸门校验产物交齐后才放行作业与后继。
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
      } else if (err instanceof ClientHttpError && err.code === 'artifacts_incomplete') {
        expired += 1;
        console.warn(`[${WORKER_ID}] 🧩 作业 ${claim.jobId} 产物未交齐被服务端闸门拒绝: ${err.message}`);
      } else {
        failed += 1;
        console.error(`[${WORKER_ID}] 作业 ${claim.jobId} 执行失败: ${(err as Error).message}`);
      }
    }
  }

  await rm(WORK_DIR, { recursive: true, force: true }).catch(() => undefined);
  console.log(
    `[${WORKER_ID}] 退出统计: 领取=${claimed} 完成=${completed} 到期/未交齐=${expired} 失败=${failed} ` +
      `上传产物=${artifactsUploaded} 下载前置产物=${artifactsDownloaded}`,
  );
  process.exit(0);
}

main().catch((err) => {
  console.error(`[${WORKER_ID}] 致命错误:`, err);
  process.exit(1);
});
