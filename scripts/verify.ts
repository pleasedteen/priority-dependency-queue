/**
 * 一键端到端验证：
 *   npm install && npm run verify
 *
 * 脚本会自动：
 *   1. 在 data/verify/<时间戳>/ 下为三个阶段各建一个独立 SQLite 库；
 *   2. 每个阶段启动一个真实的 `tsx src/server.ts` 服务子进程（独立端口）；
 *   3. A 阶段额外启动 4 个真实 worker 子进程竞争领活；
 *   4. 覆盖：20 路并发领取突发、多进程竞争、共享依赖的优先级传播/调级/撤回、
 *      回执到期失效与接手、已完成作业复用、SIGKILL 强杀后重启恢复（原到期时间不变）、
 *      2 万无关普通可领作业下三个热操作的耗时与 EXPLAIN QUERY PLAN 取证；
 *   5. 打印可读中文结果，全部通过退出码 0，否则 1；75s 全局硬超时退出 2。
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { createServer as createNetServer, connect as netConnect, type AddressInfo } from 'node:net';
import { createWriteStream, mkdirSync, writeFileSync, readFileSync, readdirSync, rmSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { performance } from 'node:perf_hooks';
import { DispatchClient, ClientHttpError } from '../src/client.js';
import type { ClaimDto } from '../src/service.js';
import { artifactContent, expectedSha256, hashFileStream } from '../src/artifact-content.js';
import { createReadStream } from 'node:fs';
import { sleep } from '../src/util.js';

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..');
// 直接用 tsx 的 loader 参数启动目标脚本：spawn 出的子进程就是真实服务/worker，
// 这样 SIGKILL/SIGTERM 精确作用于被测进程（不能走 tsx CLI 外壳——它会再派生一层，
// 杀外壳会留下孤儿服务，使“强杀重启”测试失真）。
const TSX_PREFLIGHT = resolve(ROOT, 'node_modules/tsx/dist/preflight.cjs');
const TSX_LOADER_URL = pathToFileURL(resolve(ROOT, 'node_modules/tsx/dist/loader.mjs')).href;
function tsxLaunchArgs(scriptRelative: string): string[] {
  return ['--require', TSX_PREFLIGHT, '--import', TSX_LOADER_URL, resolve(ROOT, scriptRelative)];
}
const RUN_DIR = resolve(ROOT, 'data', 'verify', new Date().toISOString().replace(/[:.]/g, '-'));
mkdirSync(RUN_DIR, { recursive: true });
const LOG_DIR = resolve(RUN_DIR, 'logs');
mkdirSync(LOG_DIR, { recursive: true });

const STARTED_AT = Date.now();
const TRANSCRIPT: string[] = [];
let checkTotal = 0;
let checkPassed = 0;
const failures: { phase: string; name: string; detail: string }[] = [];
const timings: Record<string, number> = {};

function emit(line = ''): void {
  console.log(line);
  TRANSCRIPT.push(line);
}

function section(title: string): void {
  emit('');
  emit('======================================================================');
  emit(` ${title}`);
  emit('======================================================================');
}

function info(msg: string): void {
  emit(`   · ${msg}`);
}

function check(phase: string, name: string, cond: boolean, detail = ''): void {
  checkTotal += 1;
  if (cond) {
    checkPassed += 1;
    emit(`   ✅ [${phase}] ${name}${detail ? `  —— ${detail}` : ''}`);
  } else {
    failures.push({ phase, name, detail });
    emit(`   ❌ [${phase}] ${name}${detail ? `  —— ${detail}` : ''}`);
  }
}

async function timed<T>(key: string, fn: () => Promise<T>): Promise<{ ms: number; value: T }> {
  const t0 = performance.now();
  const value = await fn();
  const ms = performance.now() - t0;
  timings[key] = ms;
  return { ms, value };
}

// ---------------------------------------------------------------- 子进程管理

interface ProcHandle {
  name: string;
  child: ChildProcess;
  logs: string[];
  exitPromise: Promise<{ code: number | null; signal: NodeJS.Signals | null }>;
}

const allProcs: ProcHandle[] = [];

function spawnProc(
  name: string,
  args: string[],
  opts: { env?: NodeJS.ProcessEnv; forward?: boolean; prefix?: string } = {},
): ProcHandle {
  const child = spawn(process.execPath, args, {
    cwd: ROOT,
    env: { ...process.env, ...opts.env },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  const logs: string[] = [];
  const logStream = createWriteStream(resolve(LOG_DIR, `${name.replace(/[^A-Za-z0-9_.-]/g, '_')}.log`), {
    flags: 'a',
  });
  let pendingOut = '';
  let pendingErr = '';
  const ingest = (chunk: Buffer, stream: 'out' | 'err'): void => {
    let pending = stream === 'out' ? pendingOut : pendingErr;
    pending += chunk.toString();
    const lines = pending.split(/\r?\n/);
    pending = lines.pop() ?? '';
    if (stream === 'out') pendingOut = pending;
    else pendingErr = pending;
    for (const line of lines) {
      if (!line) continue;
      logs.push(line);
      if (logs.length > 500) logs.shift();
      logStream.write(`${line}\n`);
      if (opts.forward) emit(`       ${opts.prefix ?? ''}${line}`);
    }
  };
  child.stdout?.on('data', (chunk: Buffer) => ingest(chunk, 'out'));
  child.stderr?.on('data', (chunk: Buffer) => ingest(chunk, 'err'));
  child.on('exit', () => logStream.end());
  const exitPromise = new Promise<{ code: number | null; signal: NodeJS.Signals | null }>((resolveExit) => {
    child.on('exit', (code, signal) => resolveExit({ code, signal }));
  });
  const handle: ProcHandle = { name, child, logs, exitPromise };
  allProcs.push(handle);
  return handle;
}

async function stopGracefully(handle: ProcHandle, timeoutMs = 5000): Promise<void> {
  if (handle.child.exitCode !== null || handle.child.signalCode !== null) return;
  handle.child.kill('SIGTERM');
  const result = await Promise.race([
    handle.exitPromise.then((e) => ({ exited: true as const, ...e })),
    sleep(timeoutMs).then(() => ({ exited: false as const })),
  ]);
  if (!result.exited) {
    handle.child.kill('SIGKILL');
    await handle.exitPromise;
  }
}

async function killHard(handle: ProcHandle): Promise<{ code: number | null; signal: NodeJS.Signals | null }> {
  if (handle.child.exitCode === null && handle.child.signalCode === null) {
    handle.child.kill('SIGKILL');
  }
  return handle.exitPromise;
}

async function cleanupAll(): Promise<void> {
  await Promise.all(
    allProcs.map(async (h) => {
      try {
        if (h.child.exitCode === null && h.child.signalCode === null) h.child.kill('SIGKILL');
      } catch {
        /* already gone */
      }
    }),
  );
  await Promise.all(allProcs.map((h) => h.exitPromise.catch(() => undefined)));
}

function getFreePort(): Promise<number> {
  return new Promise((resolvePort, rejectPort) => {
    const server = createNetServer();
    server.listen(0, '127.0.0.1', () => {
      const { port } = server.address() as AddressInfo;
      server.close(() => resolvePort(port));
    });
    server.on('error', rejectPort);
  });
}

interface StartedServer {
  phase: string;
  port: number;
  url: string;
  proc: ProcHandle;
  client: DispatchClient;
  reconcileLine: string;
}

async function startServer(phase: string, port: number, dbPath: string, extraEnv: NodeJS.ProcessEnv = {}): Promise<StartedServer> {
  // 产物目录按数据库文件确定性派生：同一库的强杀重启（B1→B2）必须复用同一对象存储，
  // 这样已确认的产物文件在重启后仍可被下载/复用。
  const artifactDir = extraEnv.ARTIFACT_DIR ?? artifactDirFor(dbPath);
  const proc = spawnProc(`server-${phase}`, tsxLaunchArgs('src/server.ts'), {
    env: {
      PORT: String(port),
      HOST: '127.0.0.1',
      DB_PATH: dbPath,
      ARTIFACT_DIR: artifactDir,
      ...extraEnv,
    },
  });
  const url = `http://127.0.0.1:${port}`;
  const client = new DispatchClient(url);
  try {
    await client.waitFor(
      `服务 ${phase} 健康检查`,
      async () => {
        try {
          await client.health();
          return true;
        } catch {
          return false;
        }
      },
      { timeoutMs: 20_000, intervalMs: 100 },
    );
  } catch (err) {
    throw new Error(
      `[${phase}] 服务启动失败: ${(err as Error).message}\n--- 服务日志尾部 ---\n${proc.logs.slice(-40).join('\n')}`,
    );
  }
  const reconcileLine = proc.logs.find((l) => l.includes('启动对账完成')) ?? '(未捕获启动对账日志)';
  return { phase, port, url, proc, client, reconcileLine };
}

function spawnWorker(id: string, port: number, extraEnv: NodeJS.ProcessEnv = {}): ProcHandle {
  return spawnProc(`worker-${id}`, tsxLaunchArgs('src/worker.ts'), {
    env: {
      SERVER_URL: `http://127.0.0.1:${port}`,
      WORKER_ID: id,
      POLL_INTERVAL_MS: '70',
      WORK_MS: '120',
      CLAIM_TTL_MS: '30000',
      WORK_DIR: resolve(RUN_DIR, `work-${id}`),
      ...extraEnv,
    },
    forward: true,
    prefix: `${id} `,
  });
}

/** 与 startServer 一致的确定性产物目录派生（同库重启复用同一对象存储）。 */
function artifactDirFor(dbPath: string): string {
  return dbPath.replace(/\.db$/, '') + '.artstore';
}

/** 读取子进程常驻内存（kB），用于证明 64 MiB 流式传输不会整文件驻留服务端内存。 */
function rssKb(pid: number | undefined): number {
  if (!pid) return -1;
  try {
    const m = readFileSync(`/proc/${pid}/status`, 'utf8').match(/VmRSS:\s+(\d+)\s+kB/);
    return m ? Number(m[1]) : -1;
  } catch {
    return -1;
  }
}

async function expectClientError(
  fn: () => Promise<unknown>,
): Promise<ClientHttpError | null> {
  try {
    await fn();
    return null;
  } catch (err) {
    return err instanceof ClientHttpError ? err : new ClientHttpError(0, 'unexpected', String(err), null);
  }
}

// ---------------------------------------------------------------- 阶段 A

async function phaseA(port: number, dbPath: string): Promise<void> {
  section('阶段 A · 功能语义 / 并发领取 / 共享依赖调级与撤回 / 回执到期');
  const server = await startServer('A', port, dbPath, { CLAIM_TTL_MS: '30000', SWEEP_INTERVAL_MS: '1000' });
  info(`服务 A 已启动 :${port}，库=${dbPath}`);
  info(server.reconcileLine);
  const api = server.client;
  const P = 'A';

  // ---- A1：20 路并发领取突发，竞争 8 个作业 ----
  const BURST_N = 8;
  await api.registerJobsBatch(
    Array.from({ length: BURST_N }, (_, i) => ({ jobId: `burst-job-${i}`, title: `并发突发作业 #${i + 1}` })),
  );
  await api.createRequestsBatch(
    Array.from({ length: BURST_N }, (_, i) => ({
      requestId: `burst-req-${i}`,
      targetJobId: `burst-job-${i}`,
      priority: 'normal' as const,
    })),
  );
  const burstCalls = 20;
  const burst = await timed('A1-burst-claim', () =>
    Promise.all(
      Array.from({ length: burstCalls }, (_, i) =>
        api.claimNext({ workerId: `burst-prober-${i % 5}`, ttlMs: 30_000 }),
      ),
    ),
  );
  const burstClaims = burst.value.map((r) => r.claim).filter((c): c is ClaimDto => c !== null);
  check(P, `A1 20 个并发领取请求竞争 ${BURST_N} 个作业 → 恰好 ${BURST_N} 个回执`, burstClaims.length === BURST_N,
    `成功 ${burstClaims.length}，空队列响应 ${burstCalls - burstClaims.length}，20 并发总耗时 ${burst.ms.toFixed(1)}ms`);
  check(P, 'A1 每个作业最多一个有效领取（jobId 去重=8）', new Set(burstClaims.map((c) => c.jobId)).size === BURST_N);
  check(P, 'A1 回执 ID 全局唯一', new Set(burstClaims.map((c) => c.claimId)).size === BURST_N);

  let viewConsistent = true;
  for (const c of burstClaims) {
    const job = (await api.getJob(c.jobId)).job;
    if (!job.activeClaim || job.activeClaim.claimId !== c.claimId || job.activeClaim.status !== 'active') {
      viewConsistent = false;
    }
  }
  check(P, 'A1 作业视图中的 activeClaim 与领取回执一一对应', viewConsistent);

  for (const c of burstClaims) await api.completeClaim(c.claimId, 'burst-prober');
  const burstJobs = await Promise.all(Array.from({ length: BURST_N }, (_, i) => api.getJob(`burst-job-${i}`)));
  check(P, 'A1 8 个作业确认完成后均为 done', burstJobs.every((r) => r.job.status === 'done'));
  const doneReqs = await api.listRequests({ status: 'done', limit: 500 });
  check(P, 'A1 目标作业做完 → 8 个请求均显示已完成',
    burstReqsDone(doneReqs.items, 'burst-req-', BURST_N));

  // ---- A2：4 个真实 worker 进程竞争 12 个作业 ----
  const WK_N = 12;
  await api.registerJobsBatch(
    Array.from({ length: WK_N }, (_, i) => ({ jobId: `wk-job-${i}`, title: `工作进程竞争作业 #${i + 1}` })),
  );
  await api.createRequestsBatch(
    Array.from({ length: WK_N }, (_, i) => ({
      requestId: `wk-req-${i}`,
      targetJobId: `wk-job-${i}`,
      priority: 'normal' as const,
    })),
  );
  emit('   —— 启动 4 个独立 worker 进程，实时输出如下 ——');
  const workers = [1, 2, 3, 4].map((w) => spawnWorker(`wproc-${w}`, port));
  const wkReqIds = Array.from({ length: WK_N }, (_, i) => `wk-req-${i}`);
  await api.waitFor(
    '12 个 worker 阶段请求全部 done',
    async () => {
      const r = await api.listRequests({ status: 'done', limit: 500 });
      return wkReqIds.every((id) => r.items.some((x) => x.id === id));
    },
    { timeoutMs: 30_000, intervalMs: 200 },
  );
  await sleep(400); // 让 worker 回到轮询空转，再优雅停止
  for (const w of workers) await stopGracefully(w, 5000);

  const wkDoneClaims = (await api.listClaims({ status: 'done', limit: 500 })).items.filter((c) =>
    c.jobId.startsWith('wk-job-'),
  );
  check(P, `A2 4 个真实工作进程跑完 ${WK_N} 个作业（请求全部 done）`, wkDoneClaims.length === WK_N,
    `done 领取 ${wkDoneClaims.length} 条`);
  check(P, 'A2 12 个作业各恰好完成一次（jobId 去重=12）', new Set(wkDoneClaims.map((c) => c.jobId)).size === WK_N);
  const workerIds = new Set(wkDoneClaims.map((c) => c.workerId));
  check(P, 'A2 领取由多个独立进程竞争获得（workerId 数 ≥ 2）', workerIds.size >= 2,
    `参与领取的 worker: ${[...workerIds].sort().join(', ')}`);
  const wkActive = (await api.listClaims({ status: 'active', limit: 500 })).items.filter((c) =>
    c.jobId.startsWith('wk-job-'),
  );
  check(P, 'A2 worker 阶段无残留 active 领取', wkActive.length === 0);
  info(`各进程完成数: ${[...workerIds].sort().map((id) => `${id}=${wkDoneClaims.filter((c) => c.workerId === id).length}`).join('  ')}`);

  // ---- A3：共享依赖 + 紧急优先级传播 + 调级/撤回由剩余请求决定 ----
  await api.registerJob({ jobId: 'shared-leaf', title: '共享底层影像作业' });
  await api.registerJob({ jobId: 'shared-A', title: 'A 片区发布图', dependencies: ['shared-leaf'] });
  await api.registerJob({ jobId: 'shared-B', title: 'B 片区发布图', dependencies: ['shared-leaf'] });
  await api.createRequest({ requestId: 'req-shared-A', targetJobId: 'shared-A', priority: 'normal' });
  await api.createRequest({ requestId: 'req-shared-B', targetJobId: 'shared-B', priority: 'urgent' });

  let leaf = (await api.getJob('shared-leaf')).job;
  check(P, 'A3 紧急请求沿依赖链传到各层未完成前置：shared-leaf=urgent 且可领',
    leaf.needed && leaf.ready && leaf.effectivePriority === 'urgent',
    `needed=${leaf.needed} ready=${leaf.ready} priority=${leaf.effectivePriority}`);
  const jobA = (await api.getJob('shared-A')).job;
  check(P, 'A3 中间层 shared-A 因前置未完成而不可领，优先级随需求=normal',
    !jobA.ready && jobA.effectivePriority === 'normal', `ready=${jobA.ready} priority=${jobA.effectivePriority}`);
  const jobB = (await api.getJob('shared-B')).job;
  check(P, 'A3 中间层 shared-B 继承 urgent 但被未完成前置阻塞',
    !jobB.ready && jobB.effectivePriority === 'urgent', `ready=${jobB.ready} priority=${jobB.effectivePriority}`);

  await api.setPriority('req-shared-B', 'normal'); // 紧急 → 普通（降级）
  leaf = (await api.getJob('shared-leaf')).job;
  check(P, 'A3 R-B 降级后，共享作业优先级由剩余请求决定 → normal',
    leaf.effectivePriority === 'normal', `priority=${leaf.effectivePriority}`);

  await api.setPriority('req-shared-A', 'urgent'); // 普通 → 紧急（升级）
  leaf = (await api.getJob('shared-leaf')).job;
  check(P, 'A3 R-A 升级后，共享作业优先级重新变为 urgent',
    leaf.effectivePriority === 'urgent', `priority=${leaf.effectivePriority}`);

  const sharedClaim = await timed('A3-shared-claim', () =>
    api.claimNext({ workerId: 'shared-prober', ttlMs: 20_000 }),
  );
  const sc = sharedClaim.value.claim;
  check(P, 'A3 下一次领取优先选当前可领的紧急作业 → shared-leaf/urgent',
    !!sc && sc.jobId === 'shared-leaf' && sc.priority === 'urgent',
    `拿到 ${sc?.jobId}/${sc?.priority}，耗时 ${sharedClaim.ms.toFixed(2)}ms`);

  // 调级完成后撤回两个请求：在途领取不应被取消，仍可在原期限内确认。
  await api.withdraw('req-shared-A');
  await api.withdraw('req-shared-B');
  const rA = (await api.getRequest('req-shared-A')).request;
  const rB = (await api.getRequest('req-shared-B')).request;
  check(P, 'A3 两个共享链请求均撤回（withdrawn）', rA.status === 'withdrawn' && rB.status === 'withdrawn');
  leaf = (await api.getJob('shared-leaf')).job;
  check(P, 'A3 全部请求撤回后共享作业不再被需要（needed=false / priority=null / 出队）',
    !leaf.needed && leaf.effectivePriority === null, `needed=${leaf.needed} priority=${leaf.effectivePriority}`);

  const sharedComplete = await api.completeClaim(sc!.claimId, 'shared-prober');
  check(P, 'A3 请求撤回后，在途领取仍可在原期限内确认完成',
    sharedComplete.claim.status === 'done', `claim=${sharedComplete.claim.status}`);
  leaf = (await api.getJob('shared-leaf')).job;
  check(P, 'A3 确认后 shared-leaf 持久化为 done（工作不白做、可复用）', leaf.status === 'done');

  // 已完成作业直接复用：对已完成的 leaf 发紧急请求 → 立即完成。
  const reuseLeaf = await api.createRequest({
    requestId: 'req-reuse-leaf', targetJobId: 'shared-leaf', priority: 'urgent',
  });
  check(P, 'A3 已完成作业可直接复用：新请求创建即 done',
    reuseLeaf.request.status === 'done' && reuseLeaf.request.targetStatus === 'done',
    `request=${reuseLeaf.request.status} target=${reuseLeaf.request.targetStatus}`);

  // 下游 A 的前置 leaf 已完成：新请求后 A 立即可领并完成，请求 done。
  await api.createRequest({ requestId: 'req-reuse-A', targetJobId: 'shared-A', priority: 'normal' });
  const aClaim = (await api.claimNext({ workerId: 'reuse-prober', ttlMs: 20_000 }));
  check(P, 'A3 前置全部完成后 shared-A 成为当前可领作业', aClaim.claim?.jobId === 'shared-A',
    `拿到 ${aClaim.claim?.jobId ?? 'null'}`);
  await api.completeClaim(aClaim.claim!.claimId, 'reuse-prober');
  const reuseA = (await api.getRequest('req-reuse-A')).request;
  check(P, 'A3 shared-A 完成后其请求变为 done（已完成前置被复用，不重复派工）', reuseA.status === 'done');

  // ---- A4：回执到期立即失效 + 仍有需求时他人接手 ----
  await api.registerJob({ jobId: 'exp-job', title: '到期接手验证作业' });
  await api.createRequest({ requestId: 'req-exp', targetJobId: 'exp-job', priority: 'normal' });
  const expClaim = (await api.claimNext({ workerId: 'exp-w1', ttlMs: 1200 })).claim!;
  const ttlSkew = Math.abs(expClaim.expiresAtEpochMs - (Date.now() + 1200));
  check(P, 'A4 短期限回执签发，expiresAt ≈ now+1200ms', expClaim.jobId === 'exp-job' && ttlSkew < 250,
    `偏差 ${ttlSkew}ms`);
  const oldClaimId = expClaim.claimId;
  await sleep(1700); // 超过原期限（服务端 1s 清扫 + 完成时惰性到期双保险）

  const expiredErr = await expectClientError(() => api.completeClaim(oldClaimId, 'exp-w1'));
  check(P, 'A4 到期后原回执确认完成被拒（409 claim_expired）',
    expiredErr?.status === 409 && expiredErr.code === 'claim_expired',
    expiredErr ? `${expiredErr.status}/${expiredErr.code}` : '未报错');
  const oldAfter = (await api.getClaim(oldClaimId)).claim;
  check(P, 'A4 原回执状态置为 expired', oldAfter.status === 'expired');

  const takeover = (await api.claimNext({ workerId: 'exp-w2', ttlMs: 30_000 })).claim;
  check(P, 'A4 作业仍被请求需要 → 可由其他进程接手（签发新回执）',
    !!takeover && takeover.jobId === 'exp-job' && takeover.claimId !== oldClaimId,
    `新回执=${takeover?.claimId ?? 'null'}`);
  const takeoverDone = await api.completeClaim(takeover!.claimId, 'exp-w2');
  const expReq = (await api.getRequest('req-exp')).request;
  check(P, 'A4 接手回执正常完成 → 作业 done、请求 done',
    takeoverDone.claim.status === 'done' && expReq.status === 'done');
  const oldAgain = await expectClientError(() => api.completeClaim(oldClaimId));
  check(P, 'A4 旧回执之后再次确认仍被拒绝（立即失效，不复活）',
    oldAgain?.code === 'claim_expired', oldAgain?.code ?? '未报错');

  // ---- A5：输入与状态机负例 ----
  await api.registerJob({ jobId: 'neg-job', title: '负例作业' });
  await api.createRequest({ requestId: 'req-neg', targetJobId: 'neg-job' });
  const badPri = await expectClientError(() => api.setPriority('req-neg', 'super-urgent' as 'normal'));
  check(P, 'A5 非法 priority → 400 bad_request', badPri?.status === 400 && badPri.code === 'bad_request',
    badPri ? `${badPri.status}/${badPri.code}` : '未报错');
  await api.withdraw('req-neg');
  const doubleWithdraw = await expectClientError(() => api.withdraw('req-neg'));
  check(P, 'A5 对已撤回请求再次撤回 → 409 request_not_active',
    doubleWithdraw?.status === 409 && doubleWithdraw.code === 'request_not_active',
    doubleWithdraw ? `${doubleWithdraw.status}/${doubleWithdraw.code}` : '未报错');
  const upgradeWithdrawn = await expectClientError(() => api.setPriority('req-shared-A', 'urgent'));
  check(P, 'A5 对已撤回请求调级 → 409 request_not_active',
    upgradeWithdrawn?.status === 409);
  const missingJob = await expectClientError(() => api.getJob('no-such-job'));
  check(P, 'A5 查询不存在作业 → 404 job_not_found', missingJob?.status === 404 && missingJob.code === 'job_not_found');
  const badDep = await expectClientError(() =>
    api.registerJob({ jobId: 'neg-bad-dep', title: '坏依赖', dependencies: ['ghost-job'] }),
  );
  check(P, 'A5 引用未登记前置作业 → 400 且拒绝登记', badDep?.status === 400 && badDep.code === 'bad_request');

  await stopGracefully(server.proc, 5000);
  info('阶段 A 服务已优雅停止');
}

function burstReqsDone(items: { id: string; status: string }[], prefix: string, n: number): boolean {
  return items.filter((r) => r.id.startsWith(prefix) && r.status === 'done').length === n;
}

// ---------------------------------------------------------------- 阶段 B

async function phaseB(port: number, dbPath: string): Promise<void> {
  section('阶段 B · 故障恢复：SIGKILL 强杀服务 → 同库重启 → 状态与原到期时间恢复');
  const server1 = await startServer('B1', port, dbPath, { CLAIM_TTL_MS: '30000', SWEEP_INTERVAL_MS: '1000' });
  info(`服务 B1 启动 :${port}，库=${dbPath}`);
  const api1 = server1.client;
  const P = 'B';

  await api1.registerJob({ jobId: 'crash-leaf', title: '崩溃恢复-底层' });
  await api1.registerJob({ jobId: 'crash-mid', title: '崩溃恢复-中层', dependencies: ['crash-leaf'] });
  await api1.registerJob({ jobId: 'crash-target', title: '崩溃恢复-目标', dependencies: ['crash-mid'] });
  await api1.createRequest({ requestId: 'req-crash', targetJobId: 'crash-target', priority: 'normal' });

  const leafClaim = (await api1.claimNext({ workerId: 'crash-w1', ttlMs: 30_000 })).claim!;
  check(P, 'B 首次领取沿链拿到最底层 crash-leaf', leafClaim.jobId === 'crash-leaf', `claim=${leafClaim.claimId}`);
  await api1.completeClaim(leafClaim.claimId, 'crash-w1'); // 已确认的完成状态

  const midClaim = (await api1.claimNext({ workerId: 'crash-w1', ttlMs: 30_000 })).claim!;
  check(P, 'B leaf 完成后 crash-mid 被唤醒并被领取（在途）', midClaim.jobId === 'crash-mid');
  const midClaimId = midClaim.claimId;
  const midExpiresAt = midClaim.expiresAtEpochMs; // 原到期时间，重启后必须原样保留

  await api1.setPriority('req-crash', 'urgent'); // 已确认的请求变更
  const beforeKill = (await api1.getRequest('req-crash')).request;
  check(P, 'B 强杀前调级已通过 HTTP 确认（urgent 已提交）', beforeKill.priority === 'urgent');

  // 额外的“产物交接 + 强杀恢复”场景：一个已交齐文件并确认的带产物作业。
  await api1.registerJob({ jobId: 'crash-art', title: '带产物崩溃作业', artifacts: ['tile.bin'] });
  await api1.createRequest({ requestId: 'req-crash-art', targetJobId: 'crash-art' });
  const artClaim = (await api1.claimNext({ workerId: 'crash-w1', ttlMs: 30_000 })).claim!;
  const artWant = await expectedSha256('crash-art', 'tile.bin', 8192);
  const artUp = await api1.uploadArtifact(artClaim.claimId, 'crash-art', 'tile.bin',
    artifactContent('crash-art', 'tile.bin', 8192));
  check(P, 'B 强杀前带产物作业已流式交文件', artUp.artifact.sha256 === artWant && artUp.artifact.sizeBytes === 8192);
  const artDone = await api1.completeClaim(artClaim.claimId, 'crash-w1');
  check(P, 'B 强杀前带产物作业已获准完成', artDone.claim.status === 'done');
  // 植入一个残留临时文件，验证重启启动清理。
  const bArtifactTmp = resolve(artifactDirFor(dbPath), 'tmp');
  mkdirSync(bArtifactTmp, { recursive: true });
  writeFileSync(resolve(bArtifactTmp, 'stale__crash.part'), 'stale');

  emit('   —— 对服务进程发送 SIGKILL（模拟强制结束/掉电级崩溃）——');
  const b1Pid = server1.proc.child.pid;
  const exitInfo = await killHard(server1.proc);
  check(P, 'B 服务进程已被 SIGKILL 强制结束', exitInfo.signal === 'SIGKILL',
    `pid=${b1Pid} exit code=${exitInfo.code} signal=${exitInfo.signal}`);
  let pidDead = false;
  try {
    process.kill(b1Pid ?? -1, 0);
  } catch (err) {
    pidDead = (err as NodeJS.ErrnoException).code === 'ESRCH';
  }
  check(P, 'B 被强杀的真实服务 PID 已不存在（端口随之释放，而非只杀掉启动外壳）', pidDead, `pid=${b1Pid}`);

  // 同端口、同数据库文件重启。
  const server2 = await startServer('B2', port, dbPath, { CLAIM_TTL_MS: '30000', SWEEP_INTERVAL_MS: '1000' });
  check(P, 'B 重启的是全新服务进程（PID 与 B1 不同）', server2.proc.child.pid !== b1Pid,
    `B1 pid=${b1Pid} → B2 pid=${server2.proc.child.pid}`);
  info(`服务 B2 已在同库重启 :${port}`);
  info(server2.reconcileLine);
  const api2 = server2.client;

  const reqAfter = (await api2.getRequest('req-crash')).request;
  check(P, 'B 重启后恢复已确认的请求变更（req-crash=active/urgent）',
    reqAfter.status === 'active' && reqAfter.priority === 'urgent', `status=${reqAfter.status} priority=${reqAfter.priority}`);

  const leafAfter = (await api2.getJob('crash-leaf')).job;
  check(P, 'B 重启后恢复已确认的完成状态（crash-leaf=done）', leafAfter.status === 'done', `status=${leafAfter.status}`);

  // 带产物作业：已确认状态、产物行、对象文件在强杀后全部可恢复并可继续下载/复用。
  const artJobAfter = (await api2.getJob('crash-art')).job;
  check(P, 'B 重启后带产物作业恢复 done 且产物行仍在（claimId 指向已完成回执）',
    artJobAfter.status === 'done' && artJobAfter.artifacts.length === 1 &&
      artJobAfter.artifacts[0].claimId === artClaim.claimId && artJobAfter.artifacts[0].sha256 === artWant);
  const bDlDir = resolve(RUN_DIR, 'downloads-B');
  mkdirSync(bDlDir, { recursive: true });
  const artDl = await api2.downloadJobArtifact('crash-art', 'tile.bin', resolve(bDlDir, 'tile.bin'));
  const artLocal = await hashFileStream(createReadStream(resolve(bDlDir, 'tile.bin')));
  check(P, 'B 强杀重启后已确认产物文件仍可流式下载且 sha256 逐字节一致（后续请求可复用）',
    artDl.bytes === 8192 && artDl.sha256 === artWant && artLocal.sha256 === artWant,
    `chunks=${artDl.chunks} 峰值块=${artDl.maxChunkBytes}B`);
  const artReqAfter = (await api2.getRequest('req-crash-art')).request;
  check(P, 'B 重启后以已完成产物作业为目标的请求恢复为 done（直接复用，不重复派工）',
    artReqAfter.status === 'done' && artReqAfter.targetStatus === 'done');
  check(P, 'B 重启清理了强杀前残留的上传中段临时文件（.part 数=0）',
    readdirSync(resolve(artifactDirFor(dbPath), 'tmp')).filter((f) => f.endsWith('.part')).length === 0);
  rmSync(bDlDir, { recursive: true, force: true });

  const midClaimAfter = (await api2.getClaim(midClaimId)).claim;
  check(P, 'B 重启后恢复在途领取（status=active）', midClaimAfter.status === 'active', `status=${midClaimAfter.status}`);
  check(P, 'B 领取沿用原到期时间（expiresAtEpochMs 逐毫秒一致，未被重启延长/重置）',
    midClaimAfter.expiresAtEpochMs === midExpiresAt,
    `原=${midExpiresAt} 恢复=${midClaimAfter.expiresAtEpochMs} 偏差=${midClaimAfter.expiresAtEpochMs - midExpiresAt}ms`);

  const midJobAfter = (await api2.getJob('crash-mid')).job;
  check(P, 'B 作业视图恢复唯一有效领取且回执一致',
    midJobAfter.activeClaim?.claimId === midClaimId &&
      midJobAfter.activeClaim?.expiresAtEpochMs === midExpiresAt);

  const midComplete = await api2.completeClaim(midClaimId, 'crash-w1');
  check(P, 'B 重启后原在途回执仍可在原期限内确认完成', midComplete.claim.status === 'done');

  const targetClaim = (await api2.claimNext({ workerId: 'crash-w2', ttlMs: 30_000 })).claim;
  check(P, 'B 重启对账后下游 crash-target 以紧急优先级成为可领项',
    !!targetClaim && targetClaim.jobId === 'crash-target' && targetClaim.priority === 'urgent',
    `got=${targetClaim?.jobId ?? 'null'}/${targetClaim?.priority ?? '-'}`);
  await api2.completeClaim(targetClaim!.claimId, 'crash-w2');
  const reqFinal = (await api2.getRequest('req-crash')).request;
  check(P, 'B 目标作业完成后请求恢复并变为 done（故障恢复闭环）',
    reqFinal.status === 'done' && reqFinal.targetStatus === 'done', `status=${reqFinal.status}`);

  await stopGracefully(server2.proc, 5000);
  info('阶段 B 服务已优雅停止');
}

// ---------------------------------------------------------------- 阶段 C

async function phaseC(port: number, dbPath: string): Promise<void> {
  section('阶段 C · 20000 个无关普通可领作业下的热操作性能（索引集合运算）');
  const server = await startServer('C', port, dbPath, { CLAIM_TTL_MS: '30000', SWEEP_INTERVAL_MS: '5000' });
  info(`服务 C 启动 :${port}，库=${dbPath}`);
  info(server.reconcileLine);
  const api = server.client;
  const P = 'C';
  const NOISE = 20_000;
  const SLOW_MS = 1000;

  const seedJobs = await timed('C-seed-jobs', () =>
    api.registerJobsBatch(
      Array.from({ length: NOISE }, (_, i) => ({ jobId: `noise-job-${i}`, title: `无关普通可领作业 #${i + 1}` })),
    ),
  );
  const seedReqs = await timed('C-seed-requests', () =>
    api.createRequestsBatch(
      Array.from({ length: NOISE }, (_, i) => ({
        requestId: `noise-req-${i}`,
        targetJobId: `noise-job-${i}`,
        priority: 'normal' as const,
      })),
    ),
  );
  const statsSeed = await api.stats();
  check(P, `C 批量播种 ${NOISE} 个互不相关的普通可领作业（单事务批处理）`,
    seedJobs.value.count === NOISE && seedReqs.value.count === NOISE && statsSeed.jobs.total === NOISE,
    `jobs 批 ${seedJobs.ms.toFixed(0)}ms / requests 批 ${seedReqs.ms.toFixed(0)}ms，库内 jobs=${statsSeed.jobs.total}`);
  check(P, 'C 20000 个噪声作业全部位于可领普通队列（ready=1,claimed=0,pri=0）',
    statsSeed.dispatch.readyNormalFree === NOISE, `readyNormalFree=${statsSeed.dispatch.readyNormalFree}`);

  // 短依赖链 1（调级测量对象，3 个作业 / 2 条边）
  await api.registerJob({ jobId: 'perf-chain-leaf', title: '性能短链-底层' });
  await api.registerJob({ jobId: 'perf-chain-mid', title: '性能短链-中层', dependencies: ['perf-chain-leaf'] });
  await api.registerJob({ jobId: 'perf-chain-target', title: '性能短链-目标', dependencies: ['perf-chain-mid'] });
  await api.createRequest({ requestId: 'perf-chain-req', targetJobId: 'perf-chain-target', priority: 'normal' });

  // 短依赖链 2（撤回测量对象，2 个作业 / 1 条边）
  await api.registerJob({ jobId: 'perf-wd-leaf', title: '撤回短链-底层' });
  await api.registerJob({ jobId: 'perf-wd-target', title: '撤回短链-目标', dependencies: ['perf-wd-leaf'] });
  await api.createRequest({ requestId: 'perf-wd-req', targetJobId: 'perf-wd-target', priority: 'normal' });

  // 操作①：调级短链请求（只 UPDATE 本请求需求行 + 链上 3 个 dispatch 聚合行）
  const op1 = await timed('C-op1-priority', () => api.setPriority('perf-chain-req', 'urgent'));
  check(P, `C 操作① 调级短链请求 normal→urgent：${op1.ms.toFixed(2)}ms < ${SLOW_MS}ms`,
    op1.ms < SLOW_MS, `实际 ${op1.ms.toFixed(2)}ms`);
  const chainLeafPri = (await api.getJob('perf-chain-leaf')).job.effectivePriority;
  check(P, 'C 调级仅经短链传播：链底作业聚合优先级=urgent（未触碰 2 万噪声）',
    chainLeafPri === 'urgent', `perf-chain-leaf.priority=${chainLeafPri}`);

  // 操作②：撤回另一条短链请求（只 DELETE 本请求需求 + 链上 2 个 dispatch 行）
  const op2 = await timed('C-op2-withdraw', () => api.withdraw('perf-wd-req'));
  check(P, `C 操作② 撤回短链请求：${op2.ms.toFixed(2)}ms < ${SLOW_MS}ms`,
    op2.ms < SLOW_MS, `实际 ${op2.ms.toFixed(2)}ms`);
  const wdLeaf = (await api.getJob('perf-wd-leaf')).job;
  check(P, 'C 撤回链作业已不再需要并出队', !wdLeaf.needed && wdLeaf.effectivePriority === null,
    `needed=${wdLeaf.needed} priority=${wdLeaf.effectivePriority}`);
  const statsAfterWd = await api.stats();
  check(P, 'C 撤回操作后 20000 个噪声普通可领作业数量原样不变',
    statsAfterWd.dispatch.readyNormalFree === NOISE, `readyNormalFree=${statsAfterWd.dispatch.readyNormalFree}`);

  // 操作③：领取下一项（索引 range + LIMIT 1，紧急优先）
  const op3 = await timed('C-op3-claim', () => api.claimNext({ workerId: 'perf-probe', ttlMs: 30_000 }));
  check(P, `C 操作③ 领取下一项：${op3.ms.toFixed(2)}ms < ${SLOW_MS}ms`,
    op3.ms < SLOW_MS, `实际 ${op3.ms.toFixed(2)}ms`);
  const picked = op3.value.claim;
  check(P, 'C 领取命中短链上当前唯一可领的紧急作业 perf-chain-leaf（而非逐条扫过 2 万普通作业）',
    !!picked && picked.jobId === 'perf-chain-leaf' && picked.priority === 'urgent',
    `命中=${picked?.jobId ?? 'null'}/${picked?.priority ?? '-'}`);

  // EXPLAIN QUERY PLAN 取证：领取 SQL 必须是索引查找而非全表扫描。
  const planUrgent = await api.queryPlan('urgent');
  const planNormal = await api.queryPlan('normal');
  const detailU = planUrgent.plan.map((p) => p.detail).join(' | ');
  const detailN = planNormal.plan.map((p) => p.detail).join(' | ');
  emit(`       EQP(urgent) : ${detailU}`);
  emit(`       EQP(normal) : ${detailN}`);
  check(P, 'C 领取查询使用 idx_dispatch_pick 覆盖索引（SEARCH ... USING COVERING INDEX），无 SCAN dispatch',
    detailU.includes('idx_dispatch_pick') && detailN.includes('idx_dispatch_pick') &&
      !/SCAN\s+dispatch/i.test(detailU + detailN));

  const statsFinal = await api.stats();
  info(`最终队列统计: ${JSON.stringify(statsFinal.dispatch)}；claims=${JSON.stringify(statsFinal.claims)}`);
  await stopGracefully(server.proc, 5000);
  info('阶段 C 服务已优雅停止');
}

// ---------------------------------------------------------------- 阶段 D · 产物文件交接

const BIG = 64 * 1024 * 1024; // 64 MiB

async function phaseD(port: number, dbPath: string): Promise<void> {
  section('阶段 D · 文件交接：声明产物交齐才放行 / 中断保持未完成 / 到期接手隔离 / 64MiB 双向流式');
  const server = await startServer('D', port, dbPath, {
    CLAIM_TTL_MS: '30000',
    SWEEP_INTERVAL_MS: '500',
    MAX_ARTIFACT_BYTES: String(128 * 1024 * 1024),
  });
  info(`服务 D 已启动 :${port}，库=${dbPath}，产物目录=${resolve(artifactDirFor(dbPath))}`);
  const api = server.client;
  const P = 'D';
  const dlDir = resolve(RUN_DIR, 'downloads-D');
  mkdirSync(dlDir, { recursive: true });

  // ---- D1：声明产物的作业，未交齐不能完成；交齐并用有效回执确认后才放行后继 ----
  await api.registerJob({ jobId: 'd-leaf', title: '带产物底层', artifacts: ['map.pbf', 'meta.json'] });
  await api.registerJob({ jobId: 'd-mid', title: '中层（无产物）', dependencies: ['d-leaf'] });
  await api.registerJob({ jobId: 'd-target', title: '带产物目标', dependencies: ['d-mid'], artifacts: ['report.txt'] });
  await api.createRequest({ requestId: 'd-req', targetJobId: 'd-target' });

  const leafClaim = (await api.claimNext({ workerId: 'd-w1', ttlMs: 30_000 })).claim!;
  check(P, 'D1 领取回执自带产物规格（2 个待交文件）',
    leafClaim.jobId === 'd-leaf' && leafClaim.artifactSpecs.map((a) => a.name).join(',') === 'map.pbf,meta.json',
    `specs=${leafClaim.artifactSpecs.map((a) => a.name).join(',')}`);

  const noFiles = await expectClientError(() => api.completeClaim(leafClaim.claimId, 'd-w1'));
  check(P, 'D1 一个文件都没交 → 确认完成被闸门拒绝（409 artifacts_incomplete，作业保持未完成）',
    noFiles?.status === 409 && noFiles.code === 'artifacts_incomplete' &&
      JSON.stringify(noFiles.body).includes('map.pbf') && JSON.stringify(noFiles.body).includes('meta.json'),
    noFiles ? `${noFiles.status}/${noFiles.code}` : '未报错');

  // 只交一个仍不完整。
  await api.uploadArtifact(leafClaim.claimId, 'd-leaf', 'map.pbf', artifactContent('d-leaf', 'map.pbf', 4096));
  const oneMissing = await expectClientError(() => api.completeClaim(leafClaim.claimId, 'd-w1'));
  check(P, 'D1 只交 1/2 个产物 → 仍被拒绝，缺失项精确为 meta.json',
    oneMissing?.code === 'artifacts_incomplete' &&
      (oneMissing.body as { error?: { details?: { missing?: string[] } } }).error?.details?.missing?.join(',') === 'meta.json',
    oneMissing ? `${oneMissing.status}/${oneMissing.code}` : '未报错');

  // 未声明的产物名不能上传。
  const badName = await expectClientError(() =>
    api.uploadArtifact(leafClaim.claimId, 'd-leaf', 'evil.sh', artifactContent('d-leaf', 'evil.sh', 16)),
  );
  check(P, 'D1 上传未声明产物名 → 400 bad_request', badName?.status === 400 && badName.code === 'bad_request',
    badName ? `${badName.status}/${badName.code}` : '未报错');

  const metaWant = await expectedSha256('d-leaf', 'meta.json', 2048);
  const upMeta = await api.uploadArtifact(leafClaim.claimId, 'd-leaf', 'meta.json', artifactContent('d-leaf', 'meta.json', 2048));
  check(P, 'D1 第二个产物流式上传成功且 sha256 与独立期望一致',
    upMeta.artifact.sha256 === metaWant && upMeta.clientSha256 === metaWant && upMeta.artifact.sizeBytes === 2048,
    `sha=${upMeta.artifact.sha256.slice(0, 16)}… chunks=${upMeta.chunks} 峰值块=${upMeta.maxChunkBytes}B`);

  // 覆盖上传同名文件：回执内 upsert，最终以最后一次为准。
  const upOver = await api.uploadArtifact(leafClaim.claimId, 'd-leaf', 'meta.json', artifactContent('d-leaf', 'meta.json', 2048));
  check(P, 'D1 同名产物覆盖上传幂等（内容寻址复用同一对象，reusedObject=true）',
    upOver.reusedObject === true && upOver.artifact.artifactId === upMeta.artifact.artifactId);

  const leafDone = await api.completeClaim(leafClaim.claimId, 'd-w1');
  check(P, 'D1 两个产物交齐 + 有效回执 → 作业 d-leaf 获准完成', leafDone.claim.status === 'done');
  const leafView = (await api.getJob('d-leaf')).job;
  check(P, 'D1 作业视图展示“获准完成那次执行”的 2 个产物且 claimId 指向已完成回执',
    leafView.status === 'done' && leafView.artifacts.length === 2 &&
      leafView.artifacts.every((a) => a.claimId === leafClaim.claimId));

  // 后继在 d-leaf 放行后才被唤醒；先确认 d-mid（无产物）可直接完成。
  const midClaim = (await api.claimNext({ workerId: 'd-w2', ttlMs: 30_000 })).claim;
  check(P, 'D1 前置交齐放行后，无产物中层 d-mid 才可领取', midClaim?.jobId === 'd-mid', `got=${midClaim?.jobId ?? 'null'}`);
  const midDone = await api.completeClaim(midClaim!.claimId, 'd-w2');
  check(P, 'D1 无产物作业无需任何文件即可确认（存量语义保留）', midDone.claim.status === 'done' && midDone.claim.artifacts.length === 0);

  // ---- D2：后继 worker 能读取各直接前置“获准完成那次执行”所交的文件 ----
  const targetClaim = (await api.claimNext({ workerId: 'd-w3', ttlMs: 30_000 })).claim!;
  check(P, 'D2 链路放行到带产物目标 d-target', targetClaim.jobId === 'd-target');
  const handoff = await api.listJobArtifacts('d-leaf');
  check(P, 'D2 后继可列出直接前置 d-leaf 获准完成执行所交的 2 个文件', handoff.artifacts.length === 2);
  const dlPath = resolve(dlDir, 'leaf-map.pbf');
  const dl = await api.downloadJobArtifact('d-leaf', 'map.pbf', dlPath);
  const wantMap = await expectedSha256('d-leaf', 'map.pbf', 4096);
  const localHash = await hashFileStream(createReadStream(dlPath));
  check(P, 'D2 后继流式下载前置产物，字节/sha256/响应头三者一致',
    dl.bytes === 4096 && dl.sha256 === wantMap && localHash.sha256 === wantMap &&
      dl.headerSha256 === wantMap && dl.headerSize === 4096,
    `chunks=${dl.chunks} 峰值块=${dl.maxChunkBytes}B`);
  check(P, 'D2 在途回执（active）的产物不可经回执接口下载',
    (await expectClientError(() =>
      api.downloadClaimArtifact(targetClaim.claimId, 'report.txt', resolve(dlDir, 'should-not-exist'))))?.code === 'claim_not_done');

  const upReport = await api.uploadArtifact(targetClaim.claimId, 'd-target', 'report.txt', artifactContent('d-target', 'report.txt', 1024));
  check(P, 'D2 目标产物上传成功', upReport.artifact.sizeBytes === 1024);
  await api.completeClaim(targetClaim.claimId, 'd-w3');
  const dReq = (await api.getRequest('d-req')).request;
  check(P, 'D2 整条链（含文件交接）完成后请求 d-req=done', dReq.status === 'done' && dReq.targetStatus === 'done');

  // ---- D3：上传中断 → 作业保持未完成；回执过期后按剩余需求接手，旧回执迟到上传/确认无效 ----
  await api.registerJob({ jobId: 'd-take', title: '到期接手带产物作业', artifacts: ['a.dat'] });
  await api.createRequest({ requestId: 'd-take-req', targetJobId: 'd-take' });
  const oldClaim = (await api.claimNext({ workerId: 'd-old', ttlMs: 1000 })).claim!;

  // 用裸 socket 发送部分请求体后强行断开，模拟上传中断。
  await new Promise<void>((resolveUpload) => {
    const socket = netConnect(port, '127.0.0.1', () => {
      socket.write(
        `PUT /api/claims/${oldClaim.claimId}/jobs/d-take/artifacts/a.dat HTTP/1.1\r\nHost: 127.0.0.1\r\n` +
          `Content-Type: application/octet-stream\r\nContent-Length: 999999\r\nConnection: close\r\n\r\n`,
      );
      socket.write(Buffer.alloc(120_000, 5));
      setTimeout(() => socket.destroy(), 150);
    });
    socket.on('close', () => setTimeout(resolveUpload, 400));
  });
  const afterInterrupt = await expectClientError(() => api.completeClaim(oldClaim.claimId, 'd-old'));
  check(P, 'D3 上传中断后作业保持未完成（缺 a.dat，临时文件已丢弃）',
    afterInterrupt?.code === 'artifacts_incomplete', afterInterrupt?.code ?? '未报错');
  const tmpLeftovers = readdirSync(resolve(artifactDirFor(dbPath), 'tmp')).filter((f) => f.endsWith('.part'));
  check(P, 'D3 中断上传不残留 .part 临时文件', tmpLeftovers.length === 0, `残留=${tmpLeftovers.length}`);

  await sleep(1400); // 超过 1000ms 原期限（500ms 清扫 + 惰性到期双保险）。
  const lateUp = await expectClientError(() =>
    api.uploadArtifact(oldClaim.claimId, 'd-take', 'a.dat', artifactContent('d-take', 'a.dat', 128)),
  );
  check(P, 'D3 旧回执过期后的迟到上传被拒（409 claim_expired），不能改动接手结果',
    lateUp?.status === 409 && lateUp.code === 'claim_expired', lateUp ? `${lateUp.status}/${lateUp.code}` : '未报错');
  const lateDone = await expectClientError(() => api.completeClaim(oldClaim.claimId, 'd-old'));
  check(P, 'D3 旧回执过期后的迟到确认仍被拒', lateDone?.code === 'claim_expired', lateDone?.code ?? '未报错');

  const newClaim = (await api.claimNext({ workerId: 'd-new', ttlMs: 30_000 })).claim;
  check(P, 'D3 回执过期后按剩余需求由他人接手（新回执、同作业、不带旧半成品）',
    !!newClaim && newClaim.jobId === 'd-take' && newClaim.claimId !== oldClaim.claimId && newClaim.artifacts.length === 0,
    `new=${newClaim?.claimId ?? 'null'} carried=${newClaim?.artifacts.length ?? -1}`);
  const takeUp = await api.uploadArtifact(newClaim!.claimId, 'd-take', 'a.dat', artifactContent('d-take', 'a.dat', 4096));
  const takeDone = await api.completeClaim(newClaim!.claimId, 'd-new');
  check(P, 'D3 接手回执交齐文件后正常完成', takeDone.claim.status === 'done' && takeUp.artifact.claimId === newClaim!.claimId);
  const finalArts = (await api.listJobArtifacts('d-take')).artifacts;
  check(P, 'D3 作业最终产物只属于接手成功的那次执行（旧回执产物已清除）',
    finalArts.length === 1 && finalArts[0].claimId === newClaim!.claimId);
  const oldArts = (await api.listClaimArtifacts(oldClaim.claimId)).artifacts;
  check(P, 'D3 旧回执名下产物为空（到期即摘除，迟到上传无法复活）', oldArts.length === 0);

  // ---- D4：64 MiB 文件服务端 + worker 端双向流式，两端都不整文件缓冲 ----
  await api.registerJob({ jobId: 'd-big', title: '64MiB 产物作业', artifacts: ['big-1.bin', 'big-2.bin'] });
  await api.createRequest({ requestId: 'd-big-req', targetJobId: 'd-big' });
  const bigClaim = (await api.claimNext({ workerId: 'd-big-w', ttlMs: 120_000 })).claim!;
  check(P, 'D4 领取 64MiB 作业', bigClaim.jobId === 'd-big');

  const rssBefore = rssKb(server.proc.child.pid);
  const wantBig1 = await expectedSha256('d-big', 'big-1.bin', BIG);
  const bigUp1 = await timed('D4-upload-64MiB', () =>
    api.uploadArtifact(bigClaim.claimId, 'd-big', 'big-1.bin', artifactContent('d-big', 'big-1.bin', BIG)),
  );
  check(P, `D4 64 MiB 上传①：精确 ${BIG} 字节、1024 个 64KiB 块、单块峰值=65536（非整文件缓冲）`,
    bigUp1.value.bytes === BIG && bigUp1.value.chunks === 1024 && bigUp1.value.maxChunkBytes === 65536 &&
      bigUp1.value.artifact.sha256 === wantBig1 && bigUp1.value.clientSha256 === wantBig1,
    `耗时 ${bigUp1.ms.toFixed(0)}ms chunks=${bigUp1.value.chunks} 峰值=${bigUp1.value.maxChunkBytes}B`);

  const bigUp2 = await api.uploadArtifact(bigClaim.claimId, 'd-big', 'big-2.bin', artifactContent('d-big', 'big-2.bin', BIG));
  const wantBig2 = await expectedSha256('d-big', 'big-2.bin', BIG);
  check(P, 'D4 64 MiB 上传②同样按 64KiB 块流动且摘要一致',
    bigUp2.bytes === BIG && bigUp2.maxChunkBytes === 65536 && bigUp2.artifact.sha256 === wantBig2);

  const rssAfterUp = rssKb(server.proc.child.pid);
  const growth = rssAfterUp - rssBefore;
  check(P, `D4 连传两个 64MiB 后服务端 RSS 仅增长 ${growth}KB（远小于一个文件 65536KB，证明落盘流式、不整缓冲）`,
    growth >= 0 && growth < 48 * 1024, `RSS ${rssBefore}KB → ${rssAfterUp}KB`);

  await api.completeClaim(bigClaim.claimId, 'd-big-w');
  const bigDl = await timed('D4-download-64MiB', () =>
    api.downloadJobArtifact('d-big', 'big-1.bin', resolve(dlDir, 'big-1.bin')),
  );
  const bigLocal = await hashFileStream(createReadStream(resolve(dlDir, 'big-1.bin')));
  check(P, `D4 64 MiB 下载：${BIG} 字节、1024 块、单块峰值=65536，落盘复核 sha256 一致（worker 端不整缓冲）`,
    bigDl.value.bytes === BIG && bigDl.value.chunks === 1024 && bigDl.value.maxChunkBytes === 65536 &&
      bigDl.value.sha256 === wantBig1 && bigLocal.sha256 === wantBig1 && bigLocal.bytes === BIG,
    `耗时 ${bigDl.ms.toFixed(0)}ms chunks=${bigDl.value.chunks}`);

  // 第二个 64MiB 同样完整流式下载，凑齐“2 上 2 下”四次 64MiB 传输。
  const bigDl2 = await api.downloadJobArtifact('d-big', 'big-2.bin', resolve(dlDir, 'big-2.bin'));
  const bigLocal2 = await hashFileStream(createReadStream(resolve(dlDir, 'big-2.bin')));
  check(P, 'D4 第二个 64 MiB 下载同样块级流动且摘要一致',
    bigDl2.bytes === BIG && bigDl2.maxChunkBytes === 65536 && bigDl2.chunks === 1024 &&
      bigDl2.sha256 === wantBig2 && bigLocal2.sha256 === wantBig2,
    `chunks=${bigDl2.chunks} 峰值=${bigDl2.maxChunkBytes}B`);

  const monitor = await api.transfers();
  const bigTransfers = monitor.transfers.filter((t) => t.bytes === BIG);
  check(P, `D4 服务端传输观测台记录全部 4 次 64MiB 传输（2 上 2 下），每次峰值块≤65536`,
    bigTransfers.length === 4 && bigTransfers.every((t) => t.maxChunkBytes <= 65536 && t.chunks === 1024),
    `记录=${bigTransfers.length} 全局峰值=${Math.max(0, ...bigTransfers.map((t) => t.maxChunkBytes))}B`);

  // ---- D5：真实 worker 多进程端到端跑带产物依赖链（含前置产物读取与自身产物上传） ----
  await api.registerJob({ jobId: 'd-wk-leaf', title: 'worker 链-底层', artifacts: ['out.bin'] });
  await api.registerJob({ jobId: 'd-wk-next', title: 'worker 链-后继', dependencies: ['d-wk-leaf'], artifacts: ['next.txt'] });
  await api.createRequest({ requestId: 'd-wk-req', targetJobId: 'd-wk-next' });
  emit('   —— 启动 2 个真实 worker 子进程跑带产物依赖链（ARTIFACT_SIZE=32768，实时日志）——');
  const wk = [1, 2].map((i) =>
    spawnWorker(`dproc-${i}`, port, { ARTIFACT_SIZE: '32768', CLAIM_TTL_MS: '30000', WORK_MS: '40' }),
  );
  await api.waitFor(
    '带产物 worker 链请求 done',
    async () => (await api.getRequest('d-wk-req')).request.status === 'done',
    { timeoutMs: 30_000, intervalMs: 200 },
  );
  for (const w of wk) await stopGracefully(w, 5000);
  const wkLeafArts = (await api.listJobArtifacts('d-wk-leaf')).artifacts;
  const wkNextArts = (await api.listJobArtifacts('d-wk-next')).artifacts;
  check(P, 'D5 真实 worker 完成链路：底层与后继各交齐其声明产物',
    wkLeafArts.length === 1 && wkNextArts.length === 1 && wkLeafArts[0].sizeBytes === 32768 && wkNextArts[0].sizeBytes === 32768);
  const wkDl = await api.downloadJobArtifact('d-wk-leaf', 'out.bin', resolve(dlDir, 'wk-leaf-out.bin'));
  const wkWant = await expectedSha256('d-wk-leaf', 'out.bin', 32768);
  check(P, 'D5 worker 链产物可被后继/外部完整流式下载且摘要一致', wkDl.sha256 === wkWant && wkDl.bytes === 32768);

  await stopGracefully(server.proc, 5000);
  rmSync(resolve(RUN_DIR, 'downloads-D'), { recursive: true, force: true });
  info('阶段 D 服务已优雅停止');
}

// ---------------------------------------------------------------- 主流程

async function main(): Promise<number> {
  emit('======================================================================');
  emit(' 地图发布派工服务 · 一键端到端验证（TypeScript + Node.js + SQLite）');
  emit(` 开始时间: ${new Date().toISOString()}`);
  emit(` 运行目录: ${RUN_DIR}`);
  emit(' 覆盖: 并发领取 / 多进程竞争 / 共享依赖调级与撤回 / 到期接手 / SIGKILL 恢复 / 2 万作业性能');
  emit('======================================================================');

  const hardTimer = setTimeout(() => {
    console.error('\n⏱ 全局硬超时 75s，强制清理子进程并以退出码 2 结束');
    void cleanupAll().then(() => process.exit(2));
  }, 75_000);

  try {
    const portA = await getFreePort();
    const portB = await getFreePort();
    const portC = await getFreePort();
    const portD = await getFreePort();
    await phaseA(portA, resolve(RUN_DIR, 'func.db'));
    await phaseB(portB, resolve(RUN_DIR, 'crash.db'));
    await phaseC(portC, resolve(RUN_DIR, 'perf.db'));
    await phaseD(portD, resolve(RUN_DIR, 'artifacts.db'));
  } finally {
    clearTimeout(hardTimer);
    await cleanupAll();
  }

  const elapsedSec = (Date.now() - STARTED_AT) / 1000;
  const timeOk = elapsedSec < 80;
  check('Z', '全部验证在 80 秒内完成', timeOk, `${elapsedSec.toFixed(1)}s`);

  section('验证结果汇总');
  emit(`  检查项: ${checkTotal}   通过: ${checkPassed}   失败: ${failures.length}   总耗时: ${elapsedSec.toFixed(1)}s（预算 80s）`);
  emit(`  热操作耗时(ms): ${Object.entries(timings).filter(([k]) => k.startsWith('C-op')).map(([k, v]) => `${k}=${v.toFixed(2)}`).join('  ')}`);
  if (failures.length > 0) {
    emit('');
    emit('  失败明细:');
    for (const f of failures) emit(`   ✗ [${f.phase}] ${f.name}${f.detail ? ` —— ${f.detail}` : ''}`);
  }

  const result = {
    ok: failures.length === 0 && timeOk,
    startedAt: new Date(STARTED_AT).toISOString(),
    elapsedSec: Number(elapsedSec.toFixed(2)),
    checkTotal,
    checkPassed,
    failures,
    timings,
    runDir: RUN_DIR,
  };
  writeFileSync(resolve(RUN_DIR, 'result.json'), JSON.stringify(result, null, 2), 'utf8');
  writeFileSync(resolve(RUN_DIR, 'verify.log'), TRANSCRIPT.join('\n') + '\n', 'utf8');

  if (result.ok) {
    emit('');
    emit(' 🎉 全部验证通过：并发领取、共享依赖调级/撤回、到期接手、故障恢复与 2 万作业性能均符合预期。');
    emit(`    证据与数据库保留在: ${RUN_DIR}（含 result.json / verify.log / 三个 .db）`);
    return 0;
  }
  emit('');
  emit(' ⚠ 存在失败项，请查看上方 ❌ 明细或运行目录下 verify.log。');
  return 1;
}

process.on('SIGINT', () => {
  void cleanupAll().then(() => process.exit(130));
});
process.on('SIGTERM', () => {
  void cleanupAll().then(() => process.exit(143));
});

main()
  .then((code) => process.exit(code))
  .catch(async (err) => {
    console.error('\n💥 验证脚本自身异常:', err);
    await cleanupAll();
    try {
      writeFileSync(resolve(RUN_DIR, 'verify-error.log'), `${(err as Error).stack ?? String(err)}\n`, 'utf8');
    } catch {
      /* ignore */
    }
    process.exit(1);
  });
