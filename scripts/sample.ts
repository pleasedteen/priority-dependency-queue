/**
 * 自带引导样例：npm run sample
 *
 * 自动完成：
 *   - 用独立 SQLite 库 data/sample/dispatch.db 启动一个真实服务子进程；
 *   - 注册一条三层地图发布链，发起紧急请求，打印优先级沿链传播；
 *   - 启动 3 个真实 worker 进程竞争领活并把链路跑完；
 *   - 演示共享依赖的调级/撤回（剩余请求决定优先级与去留）；
 *   - 演示短回执到期失效与其他进程接手；
 *   - 清理子进程并退出。全程约 10 秒，输出可读中文转录。
 */
import { spawn, type ChildProcess } from 'node:child_process';
import { createServer as createNetServer, type AddressInfo } from 'node:net';
import { rmSync, mkdirSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { DispatchClient, ClientHttpError } from '../src/client.js';
import { sleep } from '../src/util.js';

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const SAMPLE_DIR = resolve(ROOT, 'data', 'sample');
const DB_PATH = resolve(SAMPLE_DIR, 'dispatch.db');
const PREFLIGHT = resolve(ROOT, 'node_modules/tsx/dist/preflight.cjs');
const LOADER_URL = pathToFileURL(resolve(ROOT, 'node_modules/tsx/dist/loader.mjs')).href;

mkdirSync(SAMPLE_DIR, { recursive: true });
for (const suffix of ['', '-wal', '-shm']) rmSync(DB_PATH + suffix, { force: true });
rmSync(resolve(SAMPLE_DIR, 'worker-state'), { recursive: true, force: true });

const children: ChildProcess[] = [];
let stopped = false;

function freePort(): Promise<number> {
  return new Promise((resolvePort, reject) => {
    const s = createNetServer();
    s.listen(0, '127.0.0.1', () => {
      const { port } = s.address() as AddressInfo;
      s.close(() => resolvePort(port));
    });
    s.on('error', reject);
  });
}

function launch(script: string, env: NodeJS.ProcessEnv, forwardPrefix?: string): ChildProcess {
  const child = spawn(
    process.execPath,
    ['--require', PREFLIGHT, '--import', LOADER_URL, resolve(ROOT, script)],
    { cwd: ROOT, env: { ...process.env, ...env }, stdio: ['ignore', 'pipe', 'pipe'] },
  );
  children.push(child);
  const onData = (chunk: Buffer): void => {
    for (const line of chunk.toString().split(/\r?\n/)) {
      if (line.trim() && forwardPrefix) console.log(`  ${forwardPrefix}${line}`);
    }
  };
  child.stdout?.on('data', onData);
  child.stderr?.on('data', onData);
  return child;
}

function killAll(signal: NodeJS.Signals = 'SIGKILL'): void {
  for (const c of children) {
    try {
      if (c.exitCode === null && c.signalCode === null) c.kill(signal);
    } catch {
      /* ignore */
    }
  }
}
process.on('SIGINT', () => { stopped = true; killAll('SIGTERM'); process.exit(130); });
process.on('SIGTERM', () => { stopped = true; killAll('SIGTERM'); process.exit(143); });

function step(title: string): void {
  console.log(`\n── ${title} ${'─'.repeat(Math.max(0, 60 - title.length))}`);
}
function show(label: string, value: unknown): void {
  console.log(`  ${label} ${JSON.stringify(value)}`);
}

async function main(): Promise<void> {
  const port = await freePort();
  const url = `http://127.0.0.1:${port}`;
  const api = new DispatchClient(url);

  console.log('======================================================================');
  console.log(' 地图发布派工服务 · 自带样例');
  console.log(` 服务地址: ${url}   数据库: ${DB_PATH}`);
  console.log('======================================================================');

  step('1/6 启动派工服务');
  const server = launch('src/server.ts', {
    PORT: String(port), HOST: '127.0.0.1', DB_PATH: DB_PATH,
    CLAIM_TTL_MS: '15000', SWEEP_INTERVAL_MS: '1000',
  });
  await api.waitFor('服务就绪', async () => {
    try { await api.health(); return true; } catch { return false; }
  }, { timeoutMs: 20_000, intervalMs: 100 });
  console.log('  服务健康检查通过 ✅');

  step('2/6 登记三层地图发布依赖链（前置必须先登记）');
  await api.registerJob({ jobId: 'map-base', title: '地图基础底图' });
  await api.registerJob({ jobId: 'map-tiles', title: '地图瓦片切分', dependencies: ['map-base'] });
  await api.registerJob({ jobId: 'map-publish', title: '地图发布上线', dependencies: ['map-tiles'] });
  const chainJob = (await api.getJob('map-publish')).job;
  show('目标作业 map-publish 依赖:', chainJob.dependencies.map((d) => d.id));

  step('3/6 对目标发起【紧急】发布请求，观察优先级沿各层前置传播');
  const req = (await api.createRequest({
    requestId: 'req-map-urgent', targetJobId: 'map-publish', priority: 'urgent',
  })).request;
  for (const node of req.chain) {
    console.log(`    链上作业 ${node.id.padEnd(14)} status=${node.status.padEnd(7)} ` +
      `优先级=${(node.priority ?? '-').padEnd(6)} 可领(前置完成)=${node.ready}`);
  }

  step('4/6 启动 3 个独立 worker 进程竞争领活（实时日志）');
  const workers = [1, 2, 3].map((i) =>
    launch('src/worker.ts', {
      SERVER_URL: url, WORKER_ID: `sample-worker-${i}`,
      WORKER_STATE_DIR: resolve(SAMPLE_DIR, 'worker-state', `w${i}`),
      POLL_INTERVAL_MS: '90', WORK_MS: '260', CLAIM_TTL_MS: '15000',
    }, `[worker-${i}] `),
  );
  await api.waitFor('紧急请求完成', async () => {
    const r = (await api.getRequest('req-map-urgent')).request;
    return r.status === 'done';
  }, { timeoutMs: 30_000, intervalMs: 200 });
  console.log('  紧急发布请求已完成 ✅（目标作业做完 → 请求 done）');
  await sleep(500);
  for (const w of workers) {
    w.kill('SIGTERM');
    await new Promise((r) => w.once('exit', r));
  }

  step('5/6 共享依赖：调级与撤回由剩余请求决定派工优先级');
  await api.registerJob({ jobId: 'share-base', title: '共享影像底图' });
  await api.registerJob({ jobId: 'branch-a', title: 'A 业务地图', dependencies: ['share-base'] });
  await api.registerJob({ jobId: 'branch-b', title: 'B 业务地图', dependencies: ['share-base'] });
  await api.createRequest({ requestId: 'req-a-normal', targetJobId: 'branch-a', priority: 'normal' });
  await api.createRequest({ requestId: 'req-b-urgent', targetJobId: 'branch-b', priority: 'urgent' });
  const pri = async (id: string) => (await api.getJob(id)).job.effectivePriority;
  console.log(`  初始：R-A=普通, R-B=紧急 → 共享作业 share-base 优先级=${await pri('share-base')}（应为 urgent）`);
  await api.setPriority('req-b-urgent', 'normal');
  console.log(`  R-B 降级为普通后 → share-base 优先级=${await pri('share-base')}（剩余最高=normal）`);
  await api.withdraw('req-a-normal');
  console.log(`  撤回 R-A 后 → share-base 仍被 R-B 需要，优先级=${await pri('share-base')}（仍 normal、仍可领）`);
  await api.withdraw('req-b-urgent');
  const sb = (await api.getJob('share-base')).job;
  console.log(`  再撤回 R-B 后 → share-base needed=${sb.needed} priority=${sb.effectivePriority}（不再派工；若已有在途领取仍可在原期限完成）`);

  step('6/6 回执到期失效 → 其他进程接手');
  await api.registerJob({ jobId: 'ttl-demo-job', title: '到期演示作业' });
  await api.createRequest({ requestId: 'req-ttl-demo', targetJobId: 'ttl-demo-job', priority: 'normal' });
  const first = (await api.claimNext({ workerId: 'demo-expirer', ttlMs: 1200 })).claim!;
  show('签发短期限回执', { claimId: first.claimId, jobId: first.jobId, expiresAt: first.expiresAt });
  await sleep(1700);
  const err = await api.completeClaim(first.claimId, 'demo-expirer').catch((e: unknown) => e as ClientHttpError);
  console.log(`  到期后确认原回执 → ${err instanceof ClientHttpError ? `HTTP ${err.status} ${err.code}（原回执立即失效）` : '意外成功'}`);
  const second = (await api.claimNext({ workerId: 'demo-takeover', ttlMs: 30000 })).claim!;
  console.log(`  其他进程重新领取同一作业 → 新回执 ${second.claimId}（job=${second.jobId}）`);
  await api.completeClaim(second.claimId, 'demo-takeover');
  const finalReq = (await api.getRequest('req-ttl-demo')).request;
  console.log(`  接手作业完成后请求状态=${finalReq.status} ✅`);

  const stats = await api.stats();
  show('最终统计', stats);

  console.log('\n======================================================================');
  console.log(' 样例结束。你也可以手动体验：');
  console.log('   终端 1: npm start');
  console.log('   终端 2..N: npm run worker   （可开多个独立进程竞争）');
  console.log('   接口文档与 curl 示例见 README.md，完整自动验证见 npm run verify');
  console.log('======================================================================');

  server.kill('SIGTERM');
  await new Promise((r) => server.once('exit', r));
  if (stopped) process.exit(130);
  process.exit(0);
}

main().catch(async (err) => {
  console.error('样例运行失败:', err);
  killAll('SIGKILL');
  process.exit(1);
});
