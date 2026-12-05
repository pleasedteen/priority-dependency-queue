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
import { createServer as createNetServer, type AddressInfo } from 'node:net';
import { createWriteStream, mkdirSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { performance } from 'node:perf_hooks';
import { DispatchClient, ClientHttpError } from '../src/client.js';
import type { ClaimDto } from '../src/service.js';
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
  const proc = spawnProc(`server-${phase}`, tsxLaunchArgs('src/server.ts'), {
    env: { PORT: String(port), HOST: '127.0.0.1', DB_PATH: dbPath, ...extraEnv },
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
      // 每个验证运行/每个 worker 身份独立状态目录，避免跨库残留恢复记录互相干扰。
      WORKER_STATE_DIR: resolve(RUN_DIR, 'worker-state', id),
      POLL_INTERVAL_MS: '70',
      WORK_MS: '120',
      CLAIM_TTL_MS: '30000',
      ...extraEnv,
    },
    forward: true,
    prefix: `${id} `,
  });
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
    await phaseA(portA, resolve(RUN_DIR, 'func.db'));
    await phaseB(portB, resolve(RUN_DIR, 'crash.db'));
    await phaseC(portC, resolve(RUN_DIR, 'perf.db'));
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
