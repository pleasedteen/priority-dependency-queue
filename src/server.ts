import { loadConfig } from './config.js';
import { openDb } from './db.js';
import { DispatchService } from './service.js';
import { createHttpServer } from './http.js';

const config = loadConfig();
const db = openDb(config.dbPath);
const service = new DispatchService(db, config);

// 启动即恢复：到期回执失效、请求/作业/领取状态与 dispatch 队列全部对账重建。
const recovered = service.reconcile();
console.log(
  `[server] SQLite 已打开: ${config.dbPath} (WAL, synchronous=FULL)；` +
    `启动对账完成：过期回执 ${recovered.expiredClaims} 条，派工队列 ${recovered.dispatchRows} 行`,
);

const server = createHttpServer(service, config);
server.listen(config.port, config.host, () => {
  console.log(`[server] 地图发布派工服务已启动: http://${config.host}:${config.port}`);
  console.log(`[server] 默认领取期限 CLAIM_TTL_MS=${config.claimTtlMs}，到期清扫间隔 ${config.sweepIntervalMs}ms`);
  if (config.faultInjection) {
    console.log('[server] 故障注入已开启（FAULT_INJECTION=1）：POST /api/debug/faults 可武装响应丢失');
  }
});

const sweeper = setInterval(() => {
  try {
    const n = service.sweepExpired();
    if (n > 0) console.log(`[server] 定时清扫：${n} 条到期回执已失效并释放作业`);
  } catch (err) {
    console.error('[server] 到期清扫失败:', err);
  }
}, config.sweepIntervalMs);
sweeper.unref();

let shuttingDown = false;
function shutdown(signal: string): void {
  if (shuttingDown) return;
  shuttingDown = true;
  console.log(`[server] 收到 ${signal}，开始优雅关闭…`);
  clearInterval(sweeper);
  server.close(() => {
    try {
      db.close();
    } catch {
      /* ignore */
    }
    console.log('[server] 已关闭，退出。');
    process.exit(0);
  });
  // 兜底：连接迟迟不关闭时强制退出。
  setTimeout(() => process.exit(1), 3000).unref();
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));

process.on('uncaughtException', (err) => {
  console.error('[server] uncaughtException:', err);
});
process.on('unhandledRejection', (err) => {
  console.error('[server] unhandledRejection:', err);
});
