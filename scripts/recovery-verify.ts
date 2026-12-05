/**
 * 响应丢失恢复 · 一键验证（本任务的“一条命令”）：
 *   npm run verify:recovery
 *
 * 用服务端故障注入（业务事务提交后强制销毁连接）确定性模拟两种响应丢失，
 * 每种都对【真实服务进程 + 真实 worker 进程】发 SIGKILL（校验 PID 死亡），
 * 再以同库同端口重启服务、以同一 WORKER_ID + 同一状态目录重启 worker，验证：
 *
 *   R1 领取响应丢失：
 *      - 领取事务已提交（唯一 active 回执 + claimKey 已持久化）；
 *      - 服务/worker 双强杀重启后，同一 worker 凭本地 claimKey 幂等重试，
 *        找回原作业（三层紧急依赖链的链底）、原回执 ID 与逐毫秒不变的绝对期限；
 *      - 用原回执跑完 leaf→mid→target，请求 done；
 *      - 同一 claimKey 的 4 次迟到重试只产生 1 条回执、只占用 1 个作业。
 *
 *   R2 完成响应丢失：
 *      - 完成事务已提交（job/request/claim 均 done），响应被丢；
 *      - 双强杀重启后，同一 worker 读本地 complete-sent 记录并 GET 原回执，
 *        见 done → 直接记完成、SKIP_RERUN，不再执行/不再确认、不新建回执。
 *
 *   R3 恢复时原回执已过期：
 *      - 短 TTL 领取 + 响应丢失，超过原期限后双强杀；
 *      - 重启后同一 worker 恢复出 expired，清除记录回到竞争；
 *      - 过期作业由【另一个 worker】持新回执接手完成；
 *      - 两个独立 worker 竞争 6 个作业（各恰好一次、两个 worker 都参与）；
 *      - 空闲 worker 空轮询约 40 次期间，本地状态目录恒为 ≤2 个小文件、
 *        总字节 ≤4KB（单记录原子覆盖/删除，不随轮询线性增长），
 *        服务端 claims 总数在空轮询前后不变。
 *
 * 产物：data/recovery-verify/<时间戳>/ 下 result.json、recovery.log、logs/*.log、
 *       r1|r2|r3/*.db 与各 worker 状态目录。全部通过退出 0，失败 1，150s 硬超时 2。
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { createServer as createNetServer, type AddressInfo } from 'node:net';
import {
  createWriteStream,
  mkdirSync,
  readdirSync,
  readFileSync,
  statSync,
  writeFileSync,
} from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { DispatchClient } from '../src/client.js';
import { sleep } from '../src/util.js';
import { WorkerStateStore } from '../src/worker-state.js';

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..');
// 直接用 tsx 的 loader 参数启动真实脚本（与 scripts/verify.ts 同款，避免 tsx 外壳再派生一层）。
const TSX_PREFLIGHT = resolve(ROOT, 'node_modules/tsx/dist/preflight.cjs');
const TSX_LOADER_URL = pathToFileURL(resolve(ROOT, 'node_modules/tsx/dist/loader.mjs')).href;
function tsxLaunchArgs(scriptRelative: string): string[] {
  return ['--require', TSX_PREFLIGHT, '--import', TSX_LOADER_URL, resolve(ROOT, scriptRelative)];
}

const RUN_DIR = resolve(ROOT, 'data', 'recovery-verify', new Date().toISOString().replace(/[:.]/g, '-'));
mkdirSync(RUN_DIR, { recursive: true });
const LOG_DIR = resolve(RUN_DIR, 'logs');
mkdirSync(LOG_DIR, { recursive: true });

const STARTED_AT = Date.now();
const TRANSCRIPT: string[] = [];
let checkTotal = 0;
let checkPassed = 0;
const failures: { phase: string; name: string; detail: string }[] = [];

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
      if (logs.length > 800) logs.shift();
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

/** 轮询子进程日志直到出现包含 token 的行，返回该行（用于确定性同步强杀时机）。 */
async function waitForLog(handle: ProcHandle, token: string, timeoutMs = 20_000): Promise<string> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    for (const line of handle.logs) {
      if (line.includes(token)) return line;
    }
    await sleep(25);
  }
  throw new Error(
    `等待日志标记超时（${timeoutMs}ms）: ${token}\n--- ${handle.name} 日志尾部 ---\n${handle.logs.slice(-30).join('\n')}`,
  );
}

function assertPidDead(phase: string, label: string, pid: number | undefined): void {
  let dead = false;
  try {
    process.kill(pid ?? -1, 0);
  } catch (err) {
    dead = (err as NodeJS.ErrnoException).code === 'ESRCH';
  }
  check(phase, `${label}（pid=${pid}）已被强杀且进程不存在`, dead);
}

interface StartedServer {
  name: string;
  port: number;
  url: string;
  proc: ProcHandle;
  client: DispatchClient;
  pid: number | undefined;
}

async function startServer(name: string, port: number, dbPath: string, extraEnv: NodeJS.ProcessEnv = {}): Promise<StartedServer> {
  const proc = spawnProc(name, tsxLaunchArgs('src/server.ts'), {
    env: { PORT: String(port), HOST: '127.0.0.1', DB_PATH: dbPath, ...extraEnv },
  });
  const url = `http://127.0.0.1:${port}`;
  const client = new DispatchClient(url);
  try {
    await client.waitFor(
      `服务 ${name} 健康检查`,
      async () => {
        try {
          await client.health();
          return true;
        } catch {
          return false;
        }
      },
      { timeoutMs: 25_000, intervalMs: 100 },
    );
  } catch (err) {
    throw new Error(`[${name}] 服务启动失败: ${(err as Error).message}\n--- 日志尾部 ---\n${proc.logs.slice(-40).join('\n')}`);
  }
  return { name, port, url, proc, client, pid: proc.child.pid };
}

function spawnWorkerProc(
  name: string,
  workerId: string,
  port: number,
  stateDir: string,
  extraEnv: NodeJS.ProcessEnv = {},
): ProcHandle {
  mkdirSync(stateDir, { recursive: true });
  return spawnProc(name, tsxLaunchArgs('src/worker.ts'), {
    env: {
      SERVER_URL: `http://127.0.0.1:${port}`,
      WORKER_ID: workerId,
      WORKER_STATE_DIR: stateDir,
      POLL_INTERVAL_MS: '80',
      WORK_MS: '120',
      CLAIM_TTL_MS: '30000',
      RECOVERY_BACKOFF_MS: '500',
      ...extraEnv,
    },
    forward: true,
    prefix: `${workerId} `,
  });
}

function stateFilePath(stateDir: string, workerId: string): string {
  return join(stateDir, `worker-state-${workerId.replace(/[^A-Za-z0-9_.-]+/g, '_').slice(0, 120) || 'worker'}.json`);
}

function readStateText(stateDir: string, workerId: string): string | null {
  try {
    return readFileSync(stateFilePath(stateDir, workerId), 'utf8');
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === 'ENOENT') return null;
    throw err;
  }
}

async function waitStateTextNotContaining(stateDir: string, workerId: string, needle: string, timeoutMs = 2000): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const text = readStateText(stateDir, workerId);
    if (text === null || !text.includes(needle)) return true;
    await sleep(30);
  }
  return false;
}

function dirSizeSnapshot(dir: string): { count: number; bytes: number; names: string[] } {
  let names: string[] = [];
  try {
    names = readdirSync(dir);
  } catch {
    return { count: 0, bytes: 0, names };
  }
  let bytes = 0;
  for (const name of names) {
    try {
      bytes += statSync(join(dir, name)).size;
    } catch {
      /* file vanished during snapshot */
    }
  }
  return { count: names.length, bytes, names };
}

// ---------------------------------------------------------------- R0 状态存储有界性

async function checkPollStoreGrowth(): Promise<void> {
  section('R0 · 空轮询持久记录有界性：状态存储千次循环不线性增长');
  const P = 'R0';
  const dir = resolve(RUN_DIR, 'poll-store');
  const store = new WorkerStateStore(dir, 'poll-worker');

  // 模拟 1000 个空轮询周期：写领取意图 → 服务端返回 null → 删除意图记录。
  for (let i = 0; i < 1000; i += 1) {
    store.savePending({
      kind: 'claim-intent',
      claimKey: `ck-poll-${i}`,
      ttlMs: 30_000,
      createdAtEpochMs: Date.now() + i,
    });
    const snap = dirSizeSnapshot(dir);
    if (snap.count > 2 || snap.bytes > 4096) {
      throw new Error(`第 ${i} 次空轮询周期后状态目录膨胀: ${JSON.stringify(snap)}`);
    }
    store.clear();
  }
  const afterClear = dirSizeSnapshot(dir);
  check(P, '1000 次“写领取意图→空轮询→清除”循环后目录无残留（空轮询不留持久记录）',
    afterClear.count === 0, `残留文件=${afterClear.count}`);

  // 同一笔未决记录被原子覆盖 1000 次（阶段迁移/重试）：始终只有一个小文件。
  for (let i = 0; i < 1000; i += 1) {
    store.savePending({
      kind: 'assignment',
      claimKey: 'ck-fixed',
      claimId: 'clm_fixed',
      jobId: 'j-fixed',
      expiresAtEpochMs: 1_796_000_000_000,
      phase: i % 2 === 0 ? 'claimed' : 'complete-sent',
      createdAtEpochMs: 1,
      updatedAtEpochMs: i,
    });
  }
  const snap = dirSizeSnapshot(dir);
  const doc = JSON.parse(readFileSync(store.file, 'utf8')) as {
    version: number;
    pending: unknown;
  };
  check(P, '同一状态记录原子覆盖 1000 次后仍只有 1 个文件且 ≤4KB（不随次数线性增长）',
    snap.count === 1 && snap.bytes <= 4096 && doc.version === 1,
    `files=${snap.count} bytes=${snap.bytes}`);
  check(P, '状态文档始终是单个 pending 对象（没有追加式轮询/历史数组）',
    typeof doc.pending === 'object' && doc.pending !== null && !Array.isArray(doc.pending),
    `pending 类型=${Array.isArray(doc.pending) ? 'array' : typeof doc.pending}`);
}

// ---------------------------------------------------------------- R1 领取响应丢失

async function phaseR1(port: number): Promise<void> {
  section('R1 · 领取响应丢失 → 服务+worker 双 SIGKILL 重启 → 同一 worker 找回原回执/原期限并跑完依赖链');
  const dir = resolve(RUN_DIR, 'r1');
  mkdirSync(dir, { recursive: true });
  const dbPath = resolve(dir, 'r1.db');
  const P = 'R1';

  const s1 = await startServer('r1-server-1', port, dbPath, {
    FAULT_INJECTION: '1', CLAIM_TTL_MS: '120000', SWEEP_INTERVAL_MS: '500',
  });
  info(`R1 服务 S1 :${port}，库=${dbPath}`);
  const api = s1.client;

  // 三层依赖链 + 针对目标的紧急请求：恢复后仍须满足 紧急传播 / 依赖就绪 / 目标完成。
  await api.registerJob({ jobId: 'r1-leaf', title: 'R1 链底影像作业' });
  await api.registerJob({ jobId: 'r1-mid', title: 'R1 链中发布作业', dependencies: ['r1-leaf'] });
  await api.registerJob({ jobId: 'r1-target', title: 'R1 链目标上线作业', dependencies: ['r1-mid'] });
  await api.createRequest({ requestId: 'req-r1-chain', targetJobId: 'r1-target', priority: 'urgent' });
  const leaf0 = (await api.getJob('r1-leaf')).job;
  check(P, 'R1 故障前链底 r1-leaf 已按紧急传播成为 ready/urgent',
    leaf0.ready && leaf0.effectivePriority === 'urgent', `ready=${leaf0.ready} pri=${leaf0.effectivePriority}`);

  const arm = await api.faultsArm({ arm: ['claim-next-drop'], times: 1 });
  check(P, 'R1 已武装一次性 claim-next 响应丢失故障',
    arm.faults.armed['claim-next-drop'] === 1, JSON.stringify(arm.faults.armed));

  const stateDir = resolve(dir, 'state-rec-r1');
  const w1 = spawnWorkerProc('r1-worker-w1', 'rec-r1-worker', port, stateDir, {
    CLAIM_TTL_MS: '120000', WORK_MS: '500', POLL_INTERVAL_MS: '60', RECOVERY_BACKOFF_MS: '4000',
  });

  const faultLine = await waitForLog(s1.proc, '类型=claim-next-drop', 15_000);
  check(P, 'R1 服务端在领取事务提交后注入响应丢失（销毁连接）', faultLine.includes('[fault]'));
  const lossLine = await waitForLog(w1, 'CLAIM_RESPONSE_LOST claimKey=', 15_000);
  const claimKey = /CLAIM_RESPONSE_LOST claimKey=(\S+)/.exec(lossLine)?.[1] ?? '';
  check(P, 'R1 首个 worker 观察到领取响应丢失并记录 claimKey', claimKey.length > 0, claimKey);

  // 外部权威取证：故障时刻领取已提交，r1-leaf 恰有一条 active 回执。
  const activeLeaf = (await api.listClaims({ jobId: 'r1-leaf', status: 'active', limit: 10 })).items;
  check(P, 'R1 响应丢失但领取事务已提交：r1-leaf 存在唯一 active 回执', activeLeaf.length === 1,
    `active=${activeLeaf.length}`);
  const original = activeLeaf[0];
  const originalClaimId = original.claimId;
  const originalExpires = original.expiresAtEpochMs;
  check(P, 'R1 原回执归属稳定 worker 身份 rec-r1-worker', original.workerId === 'rec-r1-worker',
    `worker=${original.workerId}`);

  const byKey = await api.getClaimByKey(claimKey);
  check(P, 'R1 按 claimKey 纯查询能找回同一张原回执',
    byKey.claim?.claimId === originalClaimId, `byKey=${byKey.claim?.claimId ?? 'null'}`);

  const stateText1 = readStateText(stateDir, 'rec-r1-worker');
  check(P, 'R1 worker 发请求前已把领取意图（含同一 claimKey）持久化到唯一状态文件',
    !!stateText1 && stateText1.includes(`"kind":"claim-intent"`) && stateText1.includes(claimKey),
    stateText1 ? `文件 ${stateFilePath(stateDir, 'rec-r1-worker').split('/').pop()} ${stateText1.length}B` : '状态文件不存在');

  // —— 强杀 worker 与服务（此时 W1 处于恢复前退避窗口，状态停在 claim-intent）——
  const w1Pid = w1.child.pid;
  const w1Exit = await killHard(w1);
  check(P, 'R1 首个 worker 被 SIGKILL 强杀', w1Exit.signal === 'SIGKILL', `pid=${w1Pid} signal=${w1Exit.signal}`);
  assertPidDead(P, 'R1 被强杀的 worker', w1Pid);
  const s1Pid = s1.proc.child.pid;
  const s1Exit = await killHard(s1.proc);
  check(P, 'R1 服务 S1 被 SIGKILL 强杀', s1Exit.signal === 'SIGKILL', `pid=${s1Pid} signal=${s1Exit.signal}`);
  assertPidDead(P, 'R1 被强杀的服务 S1', s1Pid);

  // —— 同库同端口重启服务 ——
  const s2 = await startServer('r1-server-2', port, dbPath, {
    FAULT_INJECTION: '1', CLAIM_TTL_MS: '120000', SWEEP_INTERVAL_MS: '500',
  });
  check(P, 'R1 重启的是全新服务进程（PID 与 S1 不同）', s2.pid !== s1Pid, `S1=${s1Pid} → S2=${s2.pid}`);
  info(s2.proc.logs.find((l) => l.includes('启动对账完成')) ?? '(未捕获对账日志)');
  const api2 = s2.client;

  // —— 同一 WORKER_ID + 同一状态目录重启 worker ——
  const w2 = spawnWorkerProc('r1-worker-w2', 'rec-r1-worker', port, stateDir, {
    CLAIM_TTL_MS: '120000', WORK_MS: '120', POLL_INTERVAL_MS: '60', RECOVERY_BACKOFF_MS: '80',
  });
  const recLine = await waitForLog(w2, 'RECOVERY_RESULT=active', 25_000);
  check(P, 'R1 重启后同一 worker 查清结果并找回仍有效的原回执（active）',
    recLine.includes(`claimId=${originalClaimId}`), recLine.slice(0, 220));
  check(P, 'R1 找回的绝对期限与杀前逐毫秒一致（未被重启/重试延长或重置）',
    recLine.includes(`expiresAtEpochMs=${originalExpires}`), `原=${originalExpires}`);
  check(P, 'R1 恢复路径为 claim-key 幂等回放', recLine.includes('REPLAY_VIA=claim-key'), recLine.slice(0, 220));

  // W2 用原回执跑完三层链（leaf 恢复执行 → mid/target 正常竞争领取）。
  await api2.waitFor(
    'R1 req-r1-chain 变为 done',
    async () => (await api2.getRequest('req-r1-chain')).request.status === 'done',
    { timeoutMs: 30_000, intervalMs: 150 },
  );
  await sleep(500);

  const leafDone = (await api2.getClaim(originalClaimId)).claim;
  check(P, 'R1 原回执最终以 done 收口且 workerId 仍是同一身份',
    leafDone.status === 'done' && leafDone.workerId === 'rec-r1-worker', `status=${leafDone.status}`);
  check(P, 'R1 原回执 expiresAtEpochMs 全程未变', leafDone.expiresAtEpochMs === originalExpires,
    `${leafDone.expiresAtEpochMs} vs ${originalExpires}`);

  for (const jid of ['r1-leaf', 'r1-mid', 'r1-target']) {
    const job = (await api2.getJob(jid)).job;
    check(P, `R1 依赖链作业 ${jid} 最终持久化为 done`, job.status === 'done', `status=${job.status}`);
  }
  const reqChain = (await api2.getRequest('req-r1-chain')).request;
  check(P, 'R1 紧急目标请求在目标完成后变为 done（目标完成语义保留）',
    reqChain.status === 'done' && reqChain.priority === 'urgent' && reqChain.targetStatus === 'done',
    `status=${reqChain.status} pri=${reqChain.priority} target=${reqChain.targetStatus}`);

  for (const jid of ['r1-leaf', 'r1-mid', 'r1-target']) {
    const cs = (await api2.listClaims({ jobId: jid, limit: 50 })).items;
    const done = cs.filter((c) => c.status === 'done');
    check(P, `R1 ${jid} 恰好一条完成回执（恢复与重试均未造成重跑/重复完成）`,
      done.length === 1, `回执总数=${cs.length} done=${done.length}`);
  }
  const leafAll = (await api2.listClaims({ jobId: 'r1-leaf', limit: 50 })).items;
  check(P, 'R1 r1-leaf 全程只有最初那张回执（迟到重试/重启恢复没有额外占用作业）',
    leafAll.length === 1 && leafAll[0].claimId === originalClaimId, `rows=${leafAll.length}`);

  // 日志顺序：W2 必须先恢复、再用原回执执行 leaf。
  const recIdx = w2.logs.findIndex((l) => l.includes('RECOVERY_RESULT=active'));
  const leafStartIdx = w2.logs.findIndex((l) => l.includes('▶ 领取作业 r1-leaf'));
  check(P, 'R1 W2 日志中恢复标记早于 r1-leaf 执行标记（未决先恢复、暂停新领取）',
    recIdx >= 0 && leafStartIdx > recIdx, `rec@${recIdx} leaf@${leafStartIdx}`);
  check(P, 'R1 W2 执行 r1-leaf 时使用的正是找回的原回执 ID',
    w2.logs.some((l) => l.includes('▶ 领取作业 r1-leaf') && l.includes(`回执=${originalClaimId}`)),
    w2.logs.find((l) => l.includes('▶ 领取作业 r1-leaf'))?.slice(0, 200) ?? '(无)');
  check(P, 'R1 W2 明确记录“强杀重启后恢复沿用原回执”',
    w2.logs.some((l) => l.includes('强杀重启后恢复沿用原回执')));

  await stopGracefully(w2, 5000);

  // 同一 claimKey 的迟到重试（含 4 路并发）不得额外占用作业。
  await api2.registerJob({ jobId: 'r1-dedup-job', title: 'R1 幂等重试作业' });
  await api2.createRequest({ requestId: 'req-r1-dedup', targetJobId: 'r1-dedup-job' });
  const DKEY = 'ck-r1-dedup-fixed-key-0001';
  const retryResults = await Promise.all(
    [1, 2, 3, 4].map(() => api2.claimNext({ workerId: 'rec-r1-dedup-prober', claimKey: DKEY, ttlMs: 30_000 })),
  );
  const retryIds = new Set(retryResults.map((r) => r.claim?.claimId ?? null));
  check(P, 'R1 同一 claimKey 的 4 次（含并发）迟到领取重试全部返回同一张回执',
    retryIds.size === 1 && retryResults.every((r) => r.claim !== null), `ids=${[...retryIds].join(',')}`);
  const dedupRows = (await api2.listClaims({ jobId: 'r1-dedup-job', limit: 50 })).items;
  check(P, 'R1 幂等重试后该作业仍只有 1 条 active 回执（唯一有效领取语义不被破坏）',
    dedupRows.length === 1 && dedupRows[0].status === 'active' && dedupRows[0].claimId === retryResults[0].claim?.claimId,
    `rows=${dedupRows.length}`);
  const replayCount = retryResults.filter((r) => r.replayed === true).length;
  check(P, 'R1 除首次外的重试响应带 replayed=true 回放标记', replayCount >= 3, `replayed=${replayCount}/4`);
  await api2.completeClaim(retryResults[0].claim!.claimId, 'rec-r1-dedup-prober');

  await stopGracefully(s2.proc, 5000);
  info('R1 服务 S2 已优雅停止');
}

// ---------------------------------------------------------------- R2 完成响应丢失

async function phaseR2(port: number): Promise<void> {
  section('R2 · 完成响应丢失 → 服务+worker 双 SIGKILL 重启 → 已提交完成直接记完成并跳过重跑');
  const dir = resolve(RUN_DIR, 'r2');
  mkdirSync(dir, { recursive: true });
  const dbPath = resolve(dir, 'r2.db');
  const P = 'R2';

  const s1 = await startServer('r2-server-1', port, dbPath, {
    FAULT_INJECTION: '1', CLAIM_TTL_MS: '120000', SWEEP_INTERVAL_MS: '500',
  });
  info(`R2 服务 S1 :${port}，库=${dbPath}`);
  const api = s1.client;

  await api.registerJob({ jobId: 'r2-done-job', title: 'R2 完成响应丢失作业' });
  await api.createRequest({ requestId: 'req-r2-done', targetJobId: 'r2-done-job', priority: 'normal' });

  const arm = await api.faultsArm({ fault: 'complete-drop', times: 1 }); // 别名解析
  check(P, 'R2 已武装一次性 complete 响应丢失故障（fault 别名生效）',
    arm.faults.armed['complete-drop'] === 1, JSON.stringify(arm.faults.armed));

  const stateDir = resolve(dir, 'state-rec-r2');
  const w1 = spawnWorkerProc('r2-worker-w1', 'rec-r2-worker', port, stateDir, {
    CLAIM_TTL_MS: '120000', WORK_MS: '300', POLL_INTERVAL_MS: '60', RECOVERY_BACKOFF_MS: '4000',
  });

  await waitForLog(s1.proc, '类型=complete-drop', 15_000);
  const lossLine = await waitForLog(w1, 'COMPLETE_RESPONSE_LOST claimId=', 15_000);
  const completedClaimId = /COMPLETE_RESPONSE_LOST claimId=(\S+)/.exec(lossLine)?.[1] ?? '';
  check(P, 'R2 首个 worker 观察到完成确认响应丢失', completedClaimId.length > 0, completedClaimId);

  // 完成事务在丢响应前已提交：服务端权威状态已是 done。
  const claimNow = (await api.getClaim(completedClaimId)).claim;
  const jobNow = (await api.getJob('r2-done-job')).job;
  const reqNow = (await api.getRequest('req-r2-done')).request;
  check(P, 'R2 响应丢失但完成事务已提交：回执/作业/请求均为 done',
    claimNow.status === 'done' && jobNow.status === 'done' && reqNow.status === 'done',
    `claim=${claimNow.status} job=${jobNow.status} req=${reqNow.status}`);
  const originalExpires = claimNow.expiresAtEpochMs;

  const stateText1 = readStateText(stateDir, 'rec-r2-worker');
  check(P, 'R2 worker 在确认前已持久化 complete-sent 记录（含 claimId/绝对期限）',
    !!stateText1 && stateText1.includes('"kind":"assignment"') && stateText1.includes('"phase":"complete-sent"') &&
      stateText1.includes(completedClaimId),
    stateText1 ? `${stateText1.length}B` : '状态文件不存在');

  // —— 双强杀 ——
  const w1Pid = w1.child.pid;
  const w1Exit = await killHard(w1);
  check(P, 'R2 首个 worker 被 SIGKILL 强杀', w1Exit.signal === 'SIGKILL', `pid=${w1Pid}`);
  assertPidDead(P, 'R2 被强杀的 worker', w1Pid);
  const s1Pid = s1.proc.child.pid;
  const s1Exit = await killHard(s1.proc);
  check(P, 'R2 服务 S1 被 SIGKILL 强杀', s1Exit.signal === 'SIGKILL', `pid=${s1Pid}`);
  assertPidDead(P, 'R2 被强杀的服务 S1', s1Pid);

  const s2 = await startServer('r2-server-2', port, dbPath, {
    FAULT_INJECTION: '1', CLAIM_TTL_MS: '120000', SWEEP_INTERVAL_MS: '500',
  });
  check(P, 'R2 重启的是全新服务进程', s2.pid !== s1Pid, `S1=${s1Pid} → S2=${s2.pid}`);
  const api2 = s2.client;

  // —— 同一 worker 身份/状态目录重启 ——
  const w2 = spawnWorkerProc('r2-worker-w2', 'rec-r2-worker', port, stateDir, {
    CLAIM_TTL_MS: '120000', WORK_MS: '120', POLL_INTERVAL_MS: '60', RECOVERY_BACKOFF_MS: '80',
  });
  const recLine = await waitForLog(w2, 'RECOVERY_RESULT=done', 25_000);
  check(P, 'R2 重启后同一 worker 查清原回执已 done → 跳过执行/重跑',
    recLine.includes(`claimId=${completedClaimId}`) && recLine.includes('SKIP_RERUN=1'),
    recLine.slice(0, 240));

  await sleep(700); // 让 W2 回到空轮询循环
  check(P, 'R2 W2 重启后没有重新执行 r2-done-job（无 ▶ 领取该作业）',
    !w2.logs.some((l) => l.includes('▶ 领取作业 r2-done-job')),
    w2.logs.filter((l) => l.includes('r2-done-job')).slice(0, 5).join(' | ') || '(日志未再提及该作业)');
  check(P, 'R2 W2 没有对该作业再次发出完成确认（无 ✔ 完成行）',
    !w2.logs.some((l) => l.includes('✔ 完成作业 r2-done-job')));
  const stateGone = await waitStateTextNotContaining(stateDir, 'rec-r2-worker', completedClaimId, 1500);
  check(P, 'R2 恢复终态后本地旧 complete-sent 记录已清除（空轮询只留瞬时意图）', stateGone);

  const claimAfter = (await api2.getClaim(completedClaimId)).claim;
  const jobAfter = (await api2.getJob('r2-done-job')).job;
  const reqAfter = (await api2.getRequest('req-r2-done')).request;
  check(P, 'R2 重启后服务端状态保持 done 且原绝对期限不变',
    claimAfter.status === 'done' && claimAfter.expiresAtEpochMs === originalExpires &&
      jobAfter.status === 'done' && reqAfter.status === 'done',
    `expires ${claimAfter.expiresAtEpochMs}=${originalExpires}`);
  const rows = (await api2.listClaims({ jobId: 'r2-done-job', limit: 50 })).items;
  check(P, 'R2 该作业全程只有 1 条回执（恢复 worker 未新建领取、未重跑）',
    rows.length === 1 && rows[0].claimId === completedClaimId && rows[0].status === 'done',
    `rows=${rows.length}`);

  // 迟到的确认重试：响应丢失后任何一方再次 POST complete，服务端对 done 回执幂等返回；
  // 它绝不能产生新回执或推进/触发新的领取。
  const lateComplete = await api2.completeClaim(completedClaimId, 'rec-r2-worker');
  check(P, 'R2 迟到的完成确认重试幂等返回同一 done 回执',
    lateComplete.claim.status === 'done' && lateComplete.claim.claimId === completedClaimId,
    `status=${lateComplete.claim.status}`);
  const rowsAfterLate = (await api2.listClaims({ jobId: 'r2-done-job', limit: 50 })).items;
  const statsR2 = await api2.stats();
  check(P, 'R2 迟到确认不新增回执、不改变 claims 总数（不能推进新的领取）',
    rowsAfterLate.length === 1 && statsR2.claims.total === 1,
    `jobRows=${rowsAfterLate.length} claims.total=${statsR2.claims.total}`);

  await stopGracefully(w2, 5000);
  await sleep(200); // 等退出统计行经 stdout 管道入日志缓冲
  const statsLine = w2.logs.find((l) => l.includes('退出统计')) ?? '';
  check(P, 'R2 W2 退出统计记录“已完成跳过=1”（恢复协议计数落地）',
    statsLine.includes('已完成跳过=1'), statsLine || '(未捕获退出统计行)');
  await stopGracefully(s2.proc, 5000);
  info('R2 worker 与服务已优雅停止');
}

// ---------------------------------------------------------------- R3 过期接手 / 竞争 / 轮询记录有界

async function phaseR3(port: number): Promise<void> {
  section('R3 · 恢复时回执已过期 → 其他 worker 接手；多 worker 独立竞争；空轮询持久记录不线性增长');
  const dir = resolve(RUN_DIR, 'r3');
  mkdirSync(dir, { recursive: true });
  const dbPath = resolve(dir, 'r3.db');
  const P = 'R3';

  const s1 = await startServer('r3-server-1', port, dbPath, {
    FAULT_INJECTION: '1', CLAIM_TTL_MS: '30000', SWEEP_INTERVAL_MS: '200',
  });
  info(`R3 服务 S1 :${port}，库=${dbPath}`);
  const api = s1.client;

  await api.registerJob({ jobId: 'r3-exp-job', title: 'R3 过期接手作业' });
  await api.createRequest({ requestId: 'req-r3-exp', targetJobId: 'r3-exp-job', priority: 'normal' });
  await api.faultsArm({ arm: ['claim-next-drop'], times: 1 });

  const expStateDir = resolve(dir, 'state-exp-w');
  const w1 = spawnWorkerProc('r3-worker-exp-w1', 'rec-r3-exp-w', port, expStateDir, {
    CLAIM_TTL_MS: '700', WORK_MS: '80', POLL_INTERVAL_MS: '60', RECOVERY_BACKOFF_MS: '4000',
  });
  await waitForLog(s1.proc, '类型=claim-next-drop', 15_000);
  const lossLine = await waitForLog(w1, 'CLAIM_RESPONSE_LOST claimKey=', 15_000);
  const expKey = /CLAIM_RESPONSE_LOST claimKey=(\S+)/.exec(lossLine)?.[1] ?? '';

  const expClaims = (await api.listClaims({ jobId: 'r3-exp-job', status: 'active', limit: 10 })).items;
  check(P, 'R3 短期限领取已提交（1 条 active，TTL≈700ms）', expClaims.length === 1, `n=${expClaims.length}`);
  const oldExp = expClaims[0];
  const oldExpClaimId = oldExp.claimId;
  const oldExpires = oldExp.expiresAtEpochMs;
  check(P, 'R3 短回执期限确实约 700ms', Math.abs(oldExpires - (Date.now() + 700)) < 300,
    `偏差 ${oldExpires - Date.now()}ms`);
  const stateText1 = readStateText(expStateDir, 'rec-r3-exp-w');
  check(P, 'R3 领取意图已持久化（含 claimKey）', !!stateText1 && stateText1.includes(expKey));

  // 超过原绝对期限 + 清扫间隔，让 S1 先把旧回执置 expired。
  await sleep(1500);
  const oldOnS1 = (await api.getClaim(oldExpClaimId)).claim;
  check(P, 'R3 强杀前旧回执已按原期限被清扫为 expired', oldOnS1.status === 'expired', `status=${oldOnS1.status}`);

  const w1Pid = w1.child.pid;
  await killHard(w1);
  assertPidDead(P, 'R3 过期场景首个 worker', w1Pid);
  const s1Pid = s1.proc.child.pid;
  const s1Exit = await killHard(s1.proc);
  check(P, 'R3 服务 S1 被 SIGKILL', s1Exit.signal === 'SIGKILL');
  assertPidDead(P, 'R3 服务 S1', s1Pid);

  const s2 = await startServer('r3-server-2', port, dbPath, {
    FAULT_INJECTION: '1', CLAIM_TTL_MS: '30000', SWEEP_INTERVAL_MS: '200',
  });
  check(P, 'R3 服务同库同端口重启且为新进程', s2.pid !== s1Pid, `S1=${s1Pid} → S2=${s2.pid}`);
  const api2 = s2.client;

  // 同一 worker 重启恢复：应发现原回执 expired，清记录后回到竞争。
  const w2 = spawnWorkerProc('r3-worker-exp-w2', 'rec-r3-exp-w', port, expStateDir, {
    CLAIM_TTL_MS: '700', WORK_MS: '80', POLL_INTERVAL_MS: '60', RECOVERY_BACKOFF_MS: '80',
  });
  const expRecLine = await waitForLog(w2, 'RECOVERY_RESULT=expired', 25_000);
  check(P, 'R3 同一 worker 重启后查出原回执已过期',
    expRecLine.includes(`claimId=${oldExpClaimId}`) && expRecLine.includes(`expiresAtEpochMs=${oldExpires}`),
    expRecLine.slice(0, 240));
  const oldAfterRestart = (await api2.getClaim(oldExpClaimId)).claim;
  check(P, 'R3 重启对账后旧回执仍为 expired 且原绝对期限不变（不重算）',
    oldAfterRestart.status === 'expired' && oldAfterRestart.expiresAtEpochMs === oldExpires,
    `status=${oldAfterRestart.status} expires=${oldAfterRestart.expiresAtEpochMs}`);
  await stopGracefully(w2, 4000);

  // 另一个 worker 接手过期作业（此时库中只有 r3-exp-job；先启动接手者并等它领到）。
  const takeStateDir = resolve(dir, 'state-takeover');
  const w3 = spawnWorkerProc('r3-worker-takeover', 'rec-r3-takeover', port, takeStateDir, {
    CLAIM_TTL_MS: '30000', WORK_MS: '60', POLL_INTERVAL_MS: '50', RECOVERY_BACKOFF_MS: '100',
  });
  const takeLine = await waitForLog(w3, '▶ 领取作业 r3-exp-job', 15_000);
  const takeClaimId = /回执=(\S+)/.exec(takeLine)?.[1] ?? '';
  check(P, 'R3 过期作业被另一个 worker（rec-r3-takeover）持新回执接手',
    takeClaimId.length > 0 && takeClaimId !== oldExpClaimId, `新回执=${takeClaimId}`);
  await api2.waitFor('R3 req-r3-exp done', async () => (await api2.getRequest('req-r3-exp')).request.status === 'done',
    { timeoutMs: 20_000, intervalMs: 150 });
  const takeClaim = (await api2.getClaim(takeClaimId)).claim;
  check(P, 'R3 接手回执由其他 worker 完成 → r3-exp-job/请求 done',
    takeClaim.status === 'done' && takeClaim.workerId === 'rec-r3-takeover' &&
      (await api2.getJob('r3-exp-job')).job.status === 'done',
    `claim=${takeClaim.status} worker=${takeClaim.workerId}`);
  await stopGracefully(w3, 4000);

  // 6 个互不相关普通作业：两个独立 worker 进程竞争。
  const COMP_N = 6;
  await api2.registerJobsBatch(
    Array.from({ length: COMP_N }, (_, i) => ({ jobId: `r3-comp-${i}`, title: `R3 竞争作业 #${i + 1}` })),
  );
  await api2.createRequestsBatch(
    Array.from({ length: COMP_N }, (_, i) => ({
      requestId: `req-r3-comp-${i}`, targetJobId: `r3-comp-${i}`, priority: 'normal' as const,
    })),
  );
  const stateA = resolve(dir, 'state-comp-a');
  const stateB = resolve(dir, 'state-comp-b');
  const wA = spawnWorkerProc('r3-worker-a', 'rec-r3-comp-a', port, stateA, {
    CLAIM_TTL_MS: '30000', WORK_MS: '60', POLL_INTERVAL_MS: '50',
  });
  const wB = spawnWorkerProc('r3-worker-b', 'rec-r3-comp-b', port, stateB, {
    CLAIM_TTL_MS: '30000', WORK_MS: '60', POLL_INTERVAL_MS: '50',
  });
  await api2.waitFor(
    `R3 ${COMP_N} 个竞争请求全部 done`,
    async () => {
      const r = await api2.listRequests({ status: 'done', limit: 500 });
      return Array.from({ length: COMP_N }, (_, i) => `req-r3-comp-${i}`).every((id) =>
        r.items.some((x) => x.id === id),
      );
    },
    { timeoutMs: 30_000, intervalMs: 150 },
  );
  await sleep(400);
  const compDone = (await api2.listClaims({ status: 'done', limit: 500 })).items
    .filter((c) => c.jobId.startsWith('r3-comp-'));
  check(P, `R3 两个独立 worker 跑完 ${COMP_N} 个竞争作业（各恰好一条 done 回执）`,
    compDone.length === COMP_N, `done 回执=${compDone.length}`);
  check(P, 'R3 6 个作业各完成一次（jobId 去重=6，无重复完成）',
    new Set(compDone.map((c) => c.jobId)).size === COMP_N);
  const compWorkerIds = new Set(compDone.map((c) => c.workerId));
  check(P, 'R3 竞争由两个不同 worker 身份共同获得（独立竞争语义保留）',
    compWorkerIds.size === 2 && compWorkerIds.has('rec-r3-comp-a') && compWorkerIds.has('rec-r3-comp-b'),
    `参与: ${[...compWorkerIds].join(', ')}`);
  await stopGracefully(wA, 5000);
  await stopGracefully(wB, 5000);

  // —— 空轮询持久记录有界性 ——
  const idleDir = resolve(dir, 'state-idle');
  const statsBefore = await api2.stats();
  const wIdle = spawnWorkerProc('r3-worker-idle', 'rec-r3-idle', port, idleDir, {
    POLL_INTERVAL_MS: '40', WORK_MS: '10', CLAIM_TTL_MS: '30000', RECOVERY_BACKOFF_MS: '50',
  });
  // 约 2.6s、40ms 轮询（带抖动）→ 约 30~50 次空轮询；高频采样状态目录。
  let maxCount = 0;
  let maxBytes = 0;
  let samples = 0;
  const sampleDeadline = Date.now() + 2600;
  while (Date.now() < sampleDeadline) {
    const snap = dirSizeSnapshot(idleDir);
    samples += 1;
    maxCount = Math.max(maxCount, snap.count);
    maxBytes = Math.max(maxBytes, snap.bytes);
    await sleep(100);
  }
  const statsAfter = await api2.stats();
  check(P, 'R3 空轮询约 40 次期间 worker 状态目录文件数 ≤2 且总字节 ≤4096（单记录原子覆盖/删除，不随次数线性增长）',
    maxCount <= 2 && maxBytes <= 4096, `采样 ${samples} 次，maxFiles=${maxCount}，maxBytes=${maxBytes}`);
  check(P, 'R3 服务端空轮询不写入任何 claims 持久记录（claims.total 前后不变）',
    statsBefore.claims.total === statsAfter.claims.total,
    `claims.total ${statsBefore.claims.total} → ${statsAfter.claims.total}`);

  await stopGracefully(wIdle, 4000);
  await sleep(200);
  const finalSnap = dirSizeSnapshot(idleDir);
  let recordsBounded = finalSnap.bytes <= 4096 && finalSnap.count <= 2;
  let singleDoc = true;
  for (const name of finalSnap.names) {
    const fp = join(idleDir, name);
    if (name.endsWith('.json')) {
      try {
        const doc = JSON.parse(readFileSync(fp, 'utf8')) as { version?: number; pending?: unknown };
        if (doc.version !== 1) singleDoc = false;
        // 状态文档只允许单个 pending 对象或 null，绝不能是随轮询增长的数组/历史列表。
        if (doc.pending !== null && typeof doc.pending !== 'object') singleDoc = false;
      } catch {
        singleDoc = false;
      }
    }
    if (statSync(fp).size > 4096) recordsBounded = false;
  }
  check(P, 'R3 空闲 worker 停止后残留状态文件仍是≤4KB 的单个状态文档（无追加式轮询历史）',
    recordsBounded && singleDoc, `残留文件=${JSON.stringify(finalSnap.names)} bytes=${finalSnap.bytes}`);

  await stopGracefully(s2.proc, 5000);
  info('R3 服务 S2 已优雅停止');
}

// ---------------------------------------------------------------- 主流程

async function main(): Promise<number> {
  emit('======================================================================');
  emit(' 地图发布派工服务 · 响应丢失恢复一键验证（两种响应丢失 + 服务/worker 双强杀重启）');
  emit(` 开始时间: ${new Date().toISOString()}`);
  emit(` 运行目录: ${RUN_DIR}`);
  emit(' 命令: npm run verify:recovery');
  emit('======================================================================');

  const hardTimer = setTimeout(() => {
    console.error('\n⏱ 恢复验证全局硬超时 150s，强制清理子进程并以退出码 2 结束');
    void cleanupAll().then(() => process.exit(2));
  }, 150_000);

  try {
    await checkPollStoreGrowth();
    const portR1 = await getFreePort();
    const portR2 = await getFreePort();
    const portR3 = await getFreePort();
    const phases: Array<{ name: string; fn: (p: number) => Promise<void>; port: number }> = [
      { name: 'R1', fn: phaseR1, port: portR1 },
      { name: 'R2', fn: phaseR2, port: portR2 },
      { name: 'R3', fn: phaseR3, port: portR3 },
    ];
    for (const phase of phases) {
      try {
        await phase.fn(phase.port);
      } catch (err) {
        failures.push({ phase: phase.name, name: '阶段执行异常（脚本错误/等待超时）', detail: (err as Error).stack ?? String(err) });
        emit(`   💥 [${phase.name}] 阶段异常: ${(err as Error).message}`);
        emit(String((err as Error).stack ?? err).split('\n').slice(0, 12).join('\n'));
      } finally {
        await cleanupAll();
      }
    }
  } finally {
    clearTimeout(hardTimer);
    await cleanupAll();
  }

  const elapsedSec = (Date.now() - STARTED_AT) / 1000;
  check('Z', '恢复验证全部阶段在 120 秒内完成', elapsedSec < 120, `${elapsedSec.toFixed(1)}s`);

  section('恢复验证结果汇总');
  emit(`  检查项: ${checkTotal}   通过: ${checkPassed}   失败: ${failures.length}   总耗时: ${elapsedSec.toFixed(1)}s`);
  if (failures.length > 0) {
    emit('');
    emit('  失败明细:');
    for (const f of failures) emit(`   ✗ [${f.phase}] ${f.name}${f.detail ? ` —— ${f.detail.split('\n')[0]}` : ''}`);
  }

  const result = {
    ok: failures.length === 0,
    command: 'npm run verify:recovery',
    startedAt: new Date(STARTED_AT).toISOString(),
    elapsedSec: Number(elapsedSec.toFixed(2)),
    checkTotal,
    checkPassed,
    failures,
    runDir: RUN_DIR,
    scenarios: [
      'R1 claim-response-loss: idempotent claimKey replay recovers original claim/deadline after dual SIGKILL restart',
      'R2 complete-response-loss: recovered done claim is recorded done with SKIP_RERUN after dual SIGKILL restart',
      'R3 expired receipt takeover by another worker; independent worker competition; bounded empty-poll state records',
    ],
  };
  writeFileSync(resolve(RUN_DIR, 'result.json'), JSON.stringify(result, null, 2), 'utf8');
  writeFileSync(resolve(RUN_DIR, 'recovery.log'), TRANSCRIPT.join('\n') + '\n', 'utf8');

  if (result.ok) {
    emit('');
    emit(' 🎉 响应丢失恢复验证全部通过：两种响应丢失均可在服务与 worker 强杀重启后查清结果，');
    emit('    原作业/回执/绝对期限找回，已完成提交直接跳过，迟到重试不占作业、不推进新领取，');
    emit('    过期可接手、多 worker 独立竞争、空轮询持久记录不增长。');
    emit(`    证据与产物保留在: ${RUN_DIR}（result.json / recovery.log / logs / r1-r3 数据库与状态目录）`);
    return 0;
  }
  emit('');
  emit(' ⚠ 恢复验证存在失败项，请查看上方 ❌ 明细或 recovery.log / result.json。');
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
    console.error('\n💥 恢复验证脚本自身异常:', err);
    await cleanupAll();
    try {
      writeFileSync(resolve(RUN_DIR, 'recovery-error.log'), `${(err as Error).stack ?? String(err)}\n`, 'utf8');
    } catch {
      /* ignore */
    }
    process.exit(1);
  });
