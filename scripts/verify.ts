/**
 * 一键端到端验证：
 *   npm install && npm run verify
 *
 * 脚本会自动：
 *   1. 在 data/verify/<时间戳>/ 下为四个阶段各建独立 SQLite 库（D 阶段为双实例共用一库）；
 *   2. A/B/C 阶段各启动一个真实服务子进程，D 阶段启动两个服务子进程（不同端口、同一库文件）；
 *   3. A 阶段额外启动 4 个真实 worker 子进程竞争领活；
 *   4. 覆盖：20 路并发领取突发、多进程竞争、共享依赖的优先级传播/调级/撤回、
 *      回执到期失效与接手、已完成作业复用、SIGKILL 强杀后重启恢复（原到期时间不变）、
 *      2 万无关普通可领作业下三个热操作的耗时与 EXPLAIN QUERY PLAN 取证；
 *      双实例：两个端口接单与竞争派工、单条查询的已提交视图一致性、
 *      2 秒写锁下健康检查/单条查询 <500ms、写请求解锁后继续、
 *      跨期在途确认返回到期、重复确认幂等、强杀一个实例后存活实例接管、滚动重启；
 *   5. 打印可读中文结果，全部通过退出码 0，否则 1；75s 全局硬超时退出 2。
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { createServer as createNetServer, type AddressInfo } from 'node:net';
import { copyFileSync, createWriteStream, existsSync, mkdirSync, mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { performance } from 'node:perf_hooks';
import { DispatchClient, ClientHttpError } from '../src/client.js';
import type { ClaimDto, JobDto } from '../src/service.js';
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
// SQLite 数据库文件放在本机临时目录：多实例共用 WAL 需要真正的共享内存（mmap）与
// POSIX 锁，部分挂载目录（如 Docker/桌面版的宿主机共享挂载）不支持；
// 本机 tmpdir 一定是本机文件系统。验证结束后会把 .db 复制回 RUN_DIR 供检查。
const DB_DIR = mkdtempSync(resolve(tmpdir(), 'map-dispatch-verify-'));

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

// ---------------------------------------------------------------- 阶段 D

/** 计时探针：测量一次调用的耗时与返回值。 */
async function probe<T>(fn: () => Promise<T>): Promise<{ ms: number; value: T }> {
  const t0 = performance.now();
  const value = await fn();
  return { ms: performance.now() - t0, value };
}

async function phaseD(port1: number, port2: number, dbPath: string): Promise<void> {
  section('阶段 D · 双实例共用 SQLite：双端口接单争领 / 写锁下读可用 / 强杀接管 / 滚动重启');
  const env = { CLAIM_TTL_MS: '30000', SWEEP_INTERVAL_MS: '1000', WRITE_LOCK_WAIT_MS: '9000' };
  const d1 = await startServer('D1', port1, dbPath, env);
  const d2 = await startServer('D2', port2, dbPath, env);
  info(`实例 D1 :${port1} 与 D2 :${port2} 共用同一 SQLite 库：${dbPath}`);
  const P = 'D';
  const a1 = d1.client;
  const a2 = d2.client;

  // ---- D1：两个端口都能接单；单条查询跨实例读到已确认写入；双端口竞争派工 ----
  await a1.registerJob({ jobId: 'd-leaf', title: '双实例-底层' });
  await a2.registerJob({ jobId: 'd-mid', title: '双实例-中层', dependencies: ['d-leaf'] });
  await a1.registerJob({ jobId: 'd-top', title: '双实例-目标', dependencies: ['d-mid'] });
  const reqD = (await a2.createRequest({ requestId: 'req-d', targetJobId: 'd-top', priority: 'urgent' })).request;
  check(P, 'D1 两个端口都能接单（D1 登记作业、D2 创建紧急请求）',
    reqD.status === 'active' && reqD.priority === 'urgent');

  const leafViaD2 = (await a2.getJob('d-leaf')).job;
  check(P, 'D1 D2 读到 D1 已确认写入：d-leaf 聚合 urgent 且可领',
    leafViaD2.needed && leafViaD2.ready && leafViaD2.effectivePriority === 'urgent',
    `needed=${leafViaD2.needed} ready=${leafViaD2.ready} priority=${leafViaD2.effectivePriority}`);
  const reqViaD1 = (await a1.getRequest('req-d')).request;
  check(P, 'D1 D1 读到 D2 已确认写入：req-d=active/urgent',
    reqViaD1.status === 'active' && reqViaD1.priority === 'urgent');

  const leafClaim = (await a1.claimNext({ workerId: 'chain-D1', ttlMs: 30_000 })).claim;
  check(P, 'D1 D1 端口领取链底 d-leaf（urgent）', leafClaim?.jobId === 'd-leaf' && leafClaim.priority === 'urgent');
  await a2.completeClaim(leafClaim!.claimId, 'chain-D1'); // 跨实例确认
  const midClaim = (await a2.claimNext({ workerId: 'chain-D2', ttlMs: 30_000 })).claim;
  check(P, 'D1 D2 端口领取被唤醒的中层 d-mid', midClaim?.jobId === 'd-mid');
  await a1.completeClaim(midClaim!.claimId, 'chain-D2');
  const topClaim = (await a1.claimNext({ workerId: 'chain-D1', ttlMs: 30_000 })).claim;
  await a2.completeClaim(topClaim!.claimId, 'chain-D1');
  const reqDDone = (await a2.getRequest('req-d')).request;
  check(P, 'D1 双实例交替领完三层链（跨端口领取+确认），req-d=done',
    topClaim?.jobId === 'd-top' && reqDDone.status === 'done');

  // ---- D2：单条状态查询基于同一个已提交视图（并发写下不出现混合快照）----
  const SNAP_N = 20;
  for (let i = 0; i < SNAP_N; i += 1) {
    await a2.registerJob({ jobId: `snap-${i}`, title: `快照探测 #${i}` });
  }
  const observed: JobDto[] = [];
  let stopHammer = false;
  const hammer = (async () => {
    while (!stopHammer) {
      for (let i = 0; i < SNAP_N; i += 1) {
        try {
          observed.push((await a1.getJob(`snap-${i}`)).job);
        } catch {
          /* 忽略瞬时错误 */
        }
      }
    }
  })();
  for (let i = 0; i < SNAP_N; i += 1) {
    await a2.createRequest({ requestId: `snap-req-${i}`, targetJobId: `snap-${i}`, priority: 'urgent' });
  }
  stopHammer = true;
  await hammer;
  // 对无前置作业：同一已提交视图里 needed ⟺ 有优先级 ⟺ 有需求条数 ⟺ ready。
  const inconsistent = observed.filter(
    (j) =>
      j.needed !== (j.effectivePriority !== null) ||
      j.needed !== (j.demandRequestCount > 0) ||
      j.needed !== j.ready,
  );
  check(P, 'D2 并发写下单条查询始终基于同一已提交视图（needed/priority/demand/ready 不自相矛盾）',
    inconsistent.length === 0, `观察 ${observed.length} 次快照，矛盾 ${inconsistent.length} 次`);
  const sawBefore = observed.filter((j) => !j.needed).length;
  const sawAfter = observed.filter((j) => j.needed).length;
  check(P, 'D2 读侧跨提交观察到“前/后”两种已提交状态（确属实时读另一实例写入）',
    sawBefore > 0 && sawAfter > 0, `提交前 ${sawBefore} 次 / 提交后 ${sawAfter} 次`);
  for (let i = 0; i < SNAP_N; i += 1) await a1.withdraw(`snap-req-${i}`); // 排空队列
  const snap0 = (await a2.getJob('snap-0')).job;
  check(P, 'D2 快照探测请求全部撤回后作业出队', !snap0.needed && snap0.effectivePriority === null);

  // ---- D3：领取生效顺序 = 紧急优先、同级按登记顺序（双实例交替领取）----
  await a1.registerJob({ jobId: 'u-job-0', title: '顺序-紧急0' });
  await a2.registerJob({ jobId: 'u-job-1', title: '顺序-紧急1' });
  await a1.registerJob({ jobId: 'n-job-0', title: '顺序-普通0' });
  await a2.registerJob({ jobId: 'n-job-1', title: '顺序-普通1' });
  await a1.registerJob({ jobId: 'n-job-2', title: '顺序-普通2' });
  await a2.createRequest({ requestId: 'req-u-0', targetJobId: 'u-job-0', priority: 'urgent' });
  await a1.createRequest({ requestId: 'req-u-1', targetJobId: 'u-job-1', priority: 'urgent' });
  await a2.createRequest({ requestId: 'req-n-0', targetJobId: 'n-job-0', priority: 'normal' });
  await a1.createRequest({ requestId: 'req-n-1', targetJobId: 'n-job-1', priority: 'normal' });
  await a2.createRequest({ requestId: 'req-n-2', targetJobId: 'n-job-2', priority: 'normal' });
  const seqPlan = [
    { client: a1, tag: 'D1', expect: 'u-job-0' },
    { client: a2, tag: 'D2', expect: 'u-job-1' },
    { client: a1, tag: 'D1', expect: 'n-job-0' },
    { client: a2, tag: 'D2', expect: 'n-job-1' },
    { client: a1, tag: 'D1', expect: 'n-job-2' },
  ];
  const seqClaims: ClaimDto[] = [];
  const seqActual: string[] = [];
  for (const step of seqPlan) {
    const c = (await step.client.claimNext({ workerId: `seq-${step.tag}`, ttlMs: 30_000 })).claim;
    seqActual.push(c ? `${step.tag}→${c.jobId}` : `${step.tag}→null`);
    if (c) seqClaims.push(c);
  }
  const orderOk = seqClaims.length === 5 && seqClaims.every((c, i) => c.jobId === seqPlan[i].expect);
  check(P, 'D3 双实例交替领取：紧急优先、同级按登记顺序（u0,u1→n0,n1,n2）', orderOk,
    seqActual.join('  '));
  for (let i = 0; i < seqClaims.length; i += 1) {
    const other = seqPlan[i].tag === 'D1' ? a2 : a1; // 用另一端口确认
    await other.completeClaim(seqClaims[i].claimId, 'seq-finisher');
  }
  const seqJobs = await Promise.all(['u-job-0', 'u-job-1', 'n-job-0', 'n-job-1', 'n-job-2'].map((id) => a2.getJob(id)));
  check(P, 'D3 5 个顺序作业跨端口确认后全部 done', seqJobs.every((r) => r.job.status === 'done'));

  // ---- D4：16 路并发跨双实例争领 8 个作业（每作业最多一个有效回执）----
  await a1.registerJobsBatch(
    Array.from({ length: 8 }, (_, i) => ({ jobId: `bf-job-${i}`, title: `双实例突发 #${i}` })),
  );
  await a2.createRequestsBatch(
    Array.from({ length: 8 }, (_, i) => ({
      requestId: `bf-req-${i}`,
      targetJobId: `bf-job-${i}`,
      priority: 'normal' as const,
    })),
  );
  const burstRes = await timed('D4-burst', () =>
    Promise.all(
      Array.from({ length: 16 }, (_, i) =>
        (i % 2 === 0 ? a1 : a2).claimNext({ workerId: `bf-w${i}`, ttlMs: 30_000 }),
      ),
    ),
  );
  const bfClaims = burstRes.value.map((r) => r.claim).filter((c): c is ClaimDto => c !== null);
  check(P, 'D4 16 路并发跨双实例争领 8 个作业 → 恰好 8 个回执', bfClaims.length === 8,
    `成功 ${bfClaims.length}，空响应 ${16 - bfClaims.length}，总耗时 ${burstRes.ms.toFixed(1)}ms`);
  check(P, 'D4 每作业最多一个有效回执（jobId 去重=8）', new Set(bfClaims.map((c) => c.jobId)).size === 8);
  check(P, 'D4 回执 ID 全局唯一', new Set(bfClaims.map((c) => c.claimId)).size === 8);
  let crossVisible = true;
  for (const c of bfClaims) {
    const j = (await a2.getJob(c.jobId)).job; // 用另一实例的单条查询核对
    if (j.activeClaim?.claimId !== c.claimId || j.activeClaim.status !== 'active') crossVisible = false;
  }
  check(P, 'D4 另一实例单条查询可见在途回执且一一对应', crossVisible);
  for (const c of bfClaims) await a1.completeClaim(c.claimId, 'bf-fin');

  // ---- D5：2 秒写锁下的读可用性 / 写等待续行 / 跨期确认到期 / 重复确认幂等 ----
  await a1.registerJob({ jobId: 'idem-job', title: '幂等确认作业' });
  await a2.createRequest({ requestId: 'req-idem', targetJobId: 'idem-job', priority: 'normal' });
  const idemClaim = (await a1.claimNext({ workerId: 'idem-w', ttlMs: 30_000 })).claim!;
  const idemDone = await a2.completeClaim(idemClaim.claimId, 'idem-w'); // 合法完成（D1 领、D2 确认）
  check(P, 'D5 回执跨实例领取/确认完成（幂等测试的已完成对象）', idemDone.claim.status === 'done');

  await a1.registerJob({ jobId: 'ttl-job', title: '锁期间跨期作业' });
  await a2.createRequest({ requestId: 'req-ttl', targetJobId: 'ttl-job', priority: 'urgent' });
  const ttlClaim = (await a2.claimNext({ workerId: 'ttl-w', ttlMs: 1000 })).claim!;
  check(P, 'D5 短期限在途回执签发（ttl=1000ms）', ttlClaim.jobId === 'ttl-job');

  // D1 异步持有 2 秒写锁（若与定时清扫等写者碰撞则等其收尾后重试）
  let holdPromise: Promise<{ ok: boolean; heldMs: number }> | null = null;
  for (let attempt = 0; attempt < 5 && holdPromise === null; attempt += 1) {
    const p = a1.holdLock(2000);
    const outcome = await Promise.race([
      p.then(
        () => 'done' as const,
        () => 'busy' as const,
      ),
      a1.waitFor('D1 写锁已获取', () => d1.proc.logs.some((l) => l.includes('已获取写锁')), {
        timeoutMs: 3000,
        intervalMs: 25,
      }).then(
        () => 'acquired' as const,
        () => 'timeout' as const,
      ),
    ]);
    if (outcome === 'acquired') {
      holdPromise = p;
    } else {
      await p.then(() => undefined, () => undefined); // 等本次尝试收尾，避免重试相撞
      await sleep(150);
    }
  }
  if (!holdPromise) throw new Error('无法获取调试写锁');

  // 持锁期间：健康检查与单条状态查询（两个实例）都必须 <500ms。
  const h1 = await probe(() => a1.health());
  const h2 = await probe(() => a2.health());
  check(P, 'D5 持 2s 写锁期间两实例健康检查均 <500ms', h1.ms < 500 && h2.ms < 500 && h1.value.ok && h2.value.ok,
    `D1=${h1.ms.toFixed(0)}ms D2=${h2.ms.toFixed(0)}ms`);
  const g1 = await probe(() => a1.getJob('ttl-job'));
  const g2 = await probe(() => a2.getClaim(ttlClaim.claimId));
  check(P, 'D5 持 2s 写锁期间两实例单条状态查询均 <500ms', g1.ms < 500 && g2.ms < 500,
    `job=${g1.ms.toFixed(0)}ms claim=${g2.ms.toFixed(0)}ms`);
  check(P, 'D5 持锁期间查询仍基于已提交视图（在途回执可见且一致）',
    g1.value.job.activeClaim?.claimId === ttlClaim.claimId && g2.value.claim.status === 'active');

  // 持锁期间发起三个写请求（不等待）：它们应进入异步等待，解锁后自行继续。
  const wJobP = probe(() => a2.registerJob({ jobId: 'lock-wait-job', title: '锁等待写入作业' }));
  const wLateP = probe(() =>
    a1.completeClaim(ttlClaim.claimId, 'ttl-w').then(
      (r) => ({ ok: true as const, r }),
      (e: unknown) => ({ ok: false as const, e }),
    ),
  );
  const wDupP = probe(() => a2.completeClaim(idemClaim.claimId, 'idem-w'));
  await sleep(150); // 确认三个写请求确实在锁释放前不会完成
  const hold = await holdPromise;
  check(P, 'D5 调试写锁按约持有并释放', hold.heldMs >= 1900 && hold.heldMs < 6000, `held=${hold.heldMs}ms`);

  const wJob = await wJobP;
  check(P, 'D5 等待中的写请求解锁后自行继续并成功', wJob.ms > 1000 && wJob.value.job.id === 'lock-wait-job',
    `等待 ${wJob.ms.toFixed(0)}ms 后完成登记`);
  const lockWaitViaD1 = (await a1.getJob('lock-wait-job')).job;
  check(P, 'D5 解锁后另一实例立即可读到该写入', lockWaitViaD1.id === 'lock-wait-job');

  const wLate = await wLateP;
  const lateErr = wLate.value.ok ? null : (wLate.value.e as ClientHttpError);
  check(P, 'D5 跨过原期限的在途确认返回到期（409 claim_expired）',
    !wLate.value.ok && lateErr?.status === 409 && lateErr.code === 'claim_expired',
    lateErr ? `${lateErr.status}/${lateErr.code}，等待 ${wLate.ms.toFixed(0)}ms` : '未报错');
  const ttlAfter = (await a2.getClaim(ttlClaim.claimId)).claim;
  check(P, 'D5 到期标记已随事务提交（409 不回滚 expired 状态）', ttlAfter.status === 'expired');

  const wDup = await wDupP;
  check(P, 'D5 已合法完成的重复确认保持幂等（等待解锁后仍返回 done）',
    wDup.ms > 1000 && wDup.value.claim.status === 'done' && wDup.value.claim.completedAt === idemDone.claim.completedAt,
    `等待 ${wDup.ms.toFixed(0)}ms，completedAt 一致=${wDup.value.claim.completedAt === idemDone.claim.completedAt}`);

  const take = (await a1.claimNext({ workerId: 'ttl-w2', ttlMs: 30_000 })).claim;
  check(P, 'D5 到期作业仍有需求 → 其他实例接手（签发新回执）',
    !!take && take.jobId === 'ttl-job' && take.claimId !== ttlClaim.claimId);
  await a2.completeClaim(take!.claimId, 'ttl-w2');
  const reqTtl = (await a1.getRequest('req-ttl')).request;
  check(P, 'D5 接手确认后 req-ttl=done', reqTtl.status === 'done');

  // ---- D6：强杀一个实例，存活实例保留已确认状态与原领取期限，继续确认/到期接手 ----
  await a1.registerJob({ jobId: 'k-leaf', title: '强杀-底层' });
  await a1.registerJob({ jobId: 'k-mid', title: '强杀-中层', dependencies: ['k-leaf'] });
  await a1.registerJob({ jobId: 'k-top', title: '强杀-目标', dependencies: ['k-mid'] });
  await a2.createRequest({ requestId: 'req-k', targetJobId: 'k-top', priority: 'urgent' });
  const k0 = (await a2.claimNext({ workerId: 'k-w', ttlMs: 30_000 })).claim!;
  await a1.completeClaim(k0.claimId, 'k-w'); // k-leaf 已确认完成
  const mClaim = (await a2.claimNext({ workerId: 'k-w', ttlMs: 30_000 })).claim!; // k-mid 在途
  const mExpires = mClaim.expiresAtEpochMs;
  await a1.registerJob({ jobId: 'k-ttl-job', title: '强杀-到期接手作业' });
  await a2.createRequest({ requestId: 'req-k-ttl', targetJobId: 'k-ttl-job', priority: 'urgent' });
  const k2 = (await a2.claimNext({ workerId: 'k-w', ttlMs: 1200 })).claim!; // 短期限在途
  check(P, 'D6 强杀前：k-mid（30s）与 k-ttl-job（1.2s）均由 D2 领取在途',
    mClaim.jobId === 'k-mid' && k2.jobId === 'k-ttl-job');

  emit('   —— 对实例 D2 发送 SIGKILL（模拟单实例崩溃；D1 应不受影响）——');
  const d2Pid = d2.proc.child.pid;
  const exitInfo = await killHard(d2.proc);
  check(P, 'D6 实例 D2 已被 SIGKILL 强制结束', exitInfo.signal === 'SIGKILL',
    `pid=${d2Pid} signal=${exitInfo.signal}`);
  let pidDead = false;
  try {
    process.kill(d2Pid ?? -1, 0);
  } catch (err) {
    pidDead = (err as NodeJS.ErrnoException).code === 'ESRCH';
  }
  check(P, 'D6 被强杀实例 PID 已不存在', pidDead, `pid=${d2Pid}`);

  const hAlive = await probe(() => a1.health());
  check(P, 'D6 存活实例 D1 健康检查正常（单实例崩溃不拖垮共享库）', hAlive.ms < 500 && hAlive.value.ok,
    `${hAlive.ms.toFixed(0)}ms`);

  const mAfter = (await a1.getClaim(mClaim.claimId)).claim;
  check(P, 'D6 存活实例保留在途领取（status=active）', mAfter.status === 'active', `status=${mAfter.status}`);
  check(P, 'D6 原领取期限逐毫秒保留（未被崩溃/接管重置）', mAfter.expiresAtEpochMs === mExpires,
    `原=${mExpires} 现=${mAfter.expiresAtEpochMs}`);
  const mJob = (await a1.getJob('k-mid')).job;
  check(P, 'D6 作业视图中的唯一有效回执与崩溃前一致', mJob.activeClaim?.claimId === mClaim.claimId);

  const mDone = await a1.completeClaim(mClaim.claimId, 'k-w');
  check(P, 'D6 存活实例继续确认在途回执 → done', mDone.claim.status === 'done');

  const kTop = (await a1.claimNext({ workerId: 'k-w2', ttlMs: 30_000 })).claim;
  check(P, 'D6 下游 k-top 被唤醒并由存活实例领取', kTop?.jobId === 'k-top');
  await a1.completeClaim(kTop!.claimId, 'k-w2');

  const waitK2 = k2.expiresAtEpochMs - Date.now() + 300;
  if (waitK2 > 0) await sleep(waitK2); // 等短期限回执过原期限
  const k2Take = (await a1.claimNext({ workerId: 'k-w3', ttlMs: 30_000 })).claim;
  check(P, 'D6 短期限回执到期后由存活实例接手（新回执）',
    !!k2Take && k2Take.jobId === 'k-ttl-job' && k2Take.claimId !== k2.claimId,
    `新回执=${k2Take?.claimId ?? 'null'}`);
  const k2After = (await a1.getClaim(k2.claimId)).claim;
  check(P, 'D6 被强杀实例留下的短期限回执已 expired', k2After.status === 'expired');
  await a1.completeClaim(k2Take!.claimId, 'k-w3');
  const reqK = (await a1.getRequest('req-k')).request;
  const reqKTtl = (await a1.getRequest('req-k-ttl')).request;
  check(P, 'D6 强杀后全链路完成：req-k 与 req-k-ttl 均 done',
    reqK.status === 'done' && reqKTtl.status === 'done');

  // ---- D7：滚动重启被强杀的实例；老实例下线后新实例独立支撑 ----
  const d2b = await startServer('D2b', port2, dbPath, env);
  check(P, 'D7 同库同端口滚动重启新实例（PID 与被强杀实例不同）', d2b.proc.child.pid !== d2Pid,
    `旧 pid=${d2Pid} → 新 pid=${d2b.proc.child.pid}`);
  info(d2b.reconcileLine);
  const a2b = d2b.client;
  const reqKViaNew = (await a2b.getRequest('req-k')).request;
  const mViaNew = (await a2b.getClaim(mClaim.claimId)).claim;
  check(P, 'D7 新实例读到全部已确认状态（req-k=done、k-mid 回执=done）',
    reqKViaNew.status === 'done' && mViaNew.status === 'done' && mViaNew.expiresAtEpochMs === mExpires);

  await a2b.registerJob({ jobId: 'roll-job', title: '滚动重启后作业' });
  await a1.createRequest({ requestId: 'req-roll', targetJobId: 'roll-job', priority: 'urgent' });
  const rollClaim = (await a2b.claimNext({ workerId: 'roll-w', ttlMs: 30_000 })).claim;
  check(P, 'D7 重启后两个端口都能接单与派工', rollClaim?.jobId === 'roll-job');
  await a1.completeClaim(rollClaim!.claimId, 'roll-w');
  const reqRoll = (await a2b.getRequest('req-roll')).request;
  check(P, 'D7 滚动重启后业务闭环：req-roll=done', reqRoll.status === 'done');

  await stopGracefully(d1.proc, 5000);
  info('老实例 D1 已优雅下线（滚动重启的另一侧）');
  const soloHealth = await a2b.health();
  check(P, 'D7 老实例下线后新实例健康检查正常', soloHealth.ok === true);
  await a2b.registerJob({ jobId: 'solo-job', title: '单实例支撑作业' });
  await a2b.createRequest({ requestId: 'req-solo', targetJobId: 'solo-job', priority: 'normal' });
  const soloClaim = (await a2b.claimNext({ workerId: 'solo-w', ttlMs: 30_000 })).claim;
  await a2b.completeClaim(soloClaim!.claimId, 'solo-w');
  const reqSolo = (await a2b.getRequest('req-solo')).request;
  check(P, 'D7 老实例下线后新实例独立接单/派工/确认', soloClaim?.jobId === 'solo-job' && reqSolo.status === 'done');

  await stopGracefully(d2b.proc, 5000);
  info('阶段 D 服务已全部停止');
}

// ---------------------------------------------------------------- 主流程

async function main(): Promise<number> {
  emit('======================================================================');
  emit(' 地图发布派工服务 · 一键端到端验证（TypeScript + Node.js + SQLite）');
  emit(` 开始时间: ${new Date().toISOString()}`);
  emit(` 运行目录: ${RUN_DIR}`);
  emit(` 数据库目录: ${DB_DIR}（本机临时目录，保障多实例 WAL 共享内存可用；结束后复制回运行目录）`);
  emit(' 覆盖: 并发领取 / 多进程竞争 / 共享依赖调级与撤回 / 到期接手 / SIGKILL 恢复 / 2 万作业性能');
  emit('       双实例共用 SQLite：双端口接单争领 / 已提交视图一致 / 写锁下读可用 / 强杀接管 / 滚动重启');
  emit('======================================================================');

  const hardTimer = setTimeout(() => {
    console.error('\n⏱ 全局硬超时 75s，强制清理子进程并以退出码 2 结束');
    void cleanupAll().then(() => process.exit(2));
  }, 75_000);

  try {
    const portA = await getFreePort();
    const portB = await getFreePort();
    const portC = await getFreePort();
    const portD1 = await getFreePort();
    const portD2 = await getFreePort();
    await phaseA(portA, resolve(DB_DIR, 'func.db'));
    await phaseB(portB, resolve(DB_DIR, 'crash.db'));
    await phaseC(portC, resolve(DB_DIR, 'perf.db'));
    await phaseD(portD1, portD2, resolve(DB_DIR, 'shared.db'));
  } finally {
    clearTimeout(hardTimer);
    await cleanupAll();
    // 把各阶段数据库复制回运行目录，便于事后检查（尽力而为，不影响判定）。
    for (const name of ['func.db', 'crash.db', 'perf.db', 'shared.db']) {
      for (const suffix of ['', '-wal', '-shm']) {
        const src = resolve(DB_DIR, name + suffix);
        try {
          if (existsSync(src)) copyFileSync(src, resolve(RUN_DIR, name + suffix));
        } catch {
          /* 忽略复制失败 */
        }
      }
    }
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
    emit(' 🎉 全部验证通过：并发领取、共享依赖调级/撤回、到期接手、故障恢复、2 万作业性能，');
    emit('    以及双实例共用 SQLite 的争领、写锁下读可用、强杀接管与滚动重启均符合预期。');
    emit(`    证据与数据库保留在: ${RUN_DIR}（含 result.json / verify.log / 四个 .db）`);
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
