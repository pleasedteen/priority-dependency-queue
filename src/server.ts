import { loadConfig } from './config.js';
import { openDb } from './db.js';
import { DispatchService } from './service.js';
import { ArtifactStore } from './artifacts.js';
import { createHttpServer } from './http.js';

const config = loadConfig();
const db = openDb(config.dbPath);
const store = new ArtifactStore(config.artifactDir);
const service = new DispatchService(db, config, store);

async function main(): Promise<void> {
  // 产物存储初始化：创建 tmp/objects 目录并清理上轮残留的上传中段临时文件。
  const storage = await store.init();
  if (storage.removedTmpFiles > 0) {
    console.log(`[server] 启动清理：删除 ${storage.removedTmpFiles} 个未完成上传的临时文件`);
  }

  // 启动即恢复：到期回执失效、请求/作业/领取状态与 dispatch 队列全部对账重建。
  const recovered = service.reconcile();
  // 对账中发现的孤儿对象文件（过期回执遗留、且无其他引用）在事务提交后安全删除。
  await Promise.all(
    recovered.orphanContentKeys.map((key) =>
      store.unlinkObjectIfUnreferenced(key, false).catch((err: unknown) => {
        console.error('[server] 清理孤儿产物失败:', key, (err as Error).message);
      }),
    ),
  );
  console.log(
    `[server] SQLite 已打开: ${config.dbPath} (WAL, synchronous=FULL)；` +
      `启动对账完成：过期回执 ${recovered.expiredClaims} 条，派工队列 ${recovered.dispatchRows} 行；` +
      `产物目录=${config.artifactDir}，单文件上限=${config.maxArtifactBytes} 字节`,
  );

  const server = createHttpServer(service, config, store);
  server.listen(config.port, config.host, () => {
    console.log(`[server] 地图发布派工服务已启动: http://${config.host}:${config.port}`);
    console.log(`[server] 默认领取期限 CLAIM_TTL_MS=${config.claimTtlMs}，到期清扫间隔 ${config.sweepIntervalMs}ms`);
  });

  const sweeper = setInterval(() => {
    try {
      const n = service.sweepExpired();
      if (n > 0) console.log(`[server] 定时清扫：${n} 条到期回执已失效并释放作业（含未确认产物清理）`);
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
}

main().catch((err) => {
  console.error('[server] 启动失败:', err);
  process.exit(1);
});
