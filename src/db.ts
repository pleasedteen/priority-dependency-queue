import Database from 'better-sqlite3';
import { mkdirSync } from 'node:fs';
import { dirname, resolve } from 'node:path';

export const SCHEMA_SQL = `
-- 作业（地图发布作业）。seq 为登记顺序，作为同优先级 FIFO 的稳定排序。
CREATE TABLE IF NOT EXISTS jobs (
  id         TEXT PRIMARY KEY,
  seq        INTEGER NOT NULL UNIQUE,
  title      TEXT NOT NULL,
  status     TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','done')),
  created_at INTEGER NOT NULL
);

-- 作业依赖边：job_id 依赖 dep_id（dep_id 必须是已登记作业）。
-- 主键 (job_id, dep_id) 支撑“从目标沿依赖向上”的递归闭包与按 job 查依赖；
-- 反向索引 idx_job_deps_dep 支撑“某作业完成后唤醒其直接后继”。
CREATE TABLE IF NOT EXISTS job_deps (
  job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  dep_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  PRIMARY KEY (job_id, dep_id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_job_deps_dep ON job_deps(dep_id, job_id);

-- 发布请求。priority 用 TEXT 对外表达，pri 为 0=普通 / 1=紧急 的数值快照。
CREATE TABLE IF NOT EXISTS requests (
  id            TEXT PRIMARY KEY,
  target_job_id TEXT NOT NULL REFERENCES jobs(id),
  priority      TEXT NOT NULL DEFAULT 'normal' CHECK (priority IN ('normal','urgent')),
  pri           INTEGER NOT NULL DEFAULT 0 CHECK (pri IN (0,1)),
  status        TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active','done','withdrawn')),
  created_at    INTEGER NOT NULL,
  updated_at    INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_requests_target        ON requests(target_job_id);
CREATE INDEX IF NOT EXISTS idx_requests_status        ON requests(status);
CREATE INDEX IF NOT EXISTS idx_requests_target_active ON requests(target_job_id) WHERE status = 'active';

-- 需求贡献：每个请求对其依赖闭包内每个未完成/已完成作业贡献一条优先级。
-- 作业的派工优先级 = MAX(pri)；请求调级只 UPDATE 本请求的行，撤回只 DELETE 本请求的行，
-- 因此改动成本只与短依赖链长度相关，与队列中无关作业数量无关。
CREATE TABLE IF NOT EXISTS demand (
  job_id     TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  request_id TEXT NOT NULL REFERENCES requests(id) ON DELETE CASCADE,
  pri        INTEGER NOT NULL CHECK (pri IN (0,1)),
  PRIMARY KEY (job_id, request_id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_demand_request   ON demand(request_id);
CREATE INDEX IF NOT EXISTS idx_demand_job_pri   ON demand(job_id, pri);

-- 领取回执。claim id 即回执凭证（随机不可猜）。
-- 部分唯一索引保证“同一作业同时最多一个有效领取”（status='active'）。
-- 到期不删除行，而是把 status 置为 expired：原回执立即失效且审计可查。
CREATE TABLE IF NOT EXISTS claims (
  id           TEXT PRIMARY KEY,
  job_id       TEXT NOT NULL REFERENCES jobs(id),
  worker_id    TEXT NOT NULL,
  status       TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active','done','expired')),
  created_at   INTEGER NOT NULL,
  expires_at   INTEGER NOT NULL,
  completed_at INTEGER
);
CREATE INDEX IF NOT EXISTS idx_claims_job             ON claims(job_id);
CREATE INDEX IF NOT EXISTS idx_claims_status_expires  ON claims(status, expires_at);
CREATE UNIQUE INDEX IF NOT EXISTS uq_claims_active_job ON claims(job_id) WHERE status = 'active';

-- 派工队列物化视图（由服务层在同一事务内维护，启动时全量对账重建）。
-- 领取下一项的查询只走 idx_dispatch_pick 的索引范围 + LIMIT 1，
-- 不会逐条扫描两万条无关普通作业。
CREATE TABLE IF NOT EXISTS dispatch (
  job_id  TEXT PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
  pri     INTEGER NOT NULL CHECK (pri IN (0,1)),   -- 剩余请求对该作业的最高优先级
  ready   INTEGER NOT NULL CHECK (ready IN (0,1)), -- 全部直接前置均已完成
  claimed INTEGER NOT NULL CHECK (claimed IN (0,1)),-- 当前存在未到期有效领取
  seq     INTEGER NOT NULL
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_dispatch_pick ON dispatch(ready, claimed, pri, seq);

-- 通用元信息表：调试写锁探针等内部记录。
CREATE TABLE IF NOT EXISTS kv_meta (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
) WITHOUT ROWID;
`;

export type Db = Database.Database;

/**
 * 打开（必要时创建）SQLite 数据库并应用持久性/并发相关 pragma 与 schema。
 * 同一文件可被同机多个服务实例同时打开（WAL 多进程安全，支持滚动重启）：
 * - 启动期 busy_timeout=5000：建表/首次对账可以短暂等待对端实例的写锁；
 * - 运行期 busy_timeout=0：写等待改由服务层做异步退避重试，
 *   任何写锁竞争都不会阻塞本进程事件循环（健康检查/单条查询始终可用）。
 */
export function openDb(dbPath: string): Db {
  const absolute = resolve(dbPath);
  mkdirSync(dirname(absolute), { recursive: true });
  const db = new Database(absolute);
  try {
    db.pragma('journal_mode = WAL');
    db.pragma('synchronous = FULL'); // 强制 kill -9 后已确认事务不丢
    db.pragma('foreign_keys = ON');
    db.pragma('busy_timeout = 5000');
    db.exec(SCHEMA_SQL);
    db.pragma('busy_timeout = 0');
  } catch (err) {
    try {
      db.close();
    } catch {
      /* ignore */
    }
    throw new Error(
      `无法以 WAL 多进程模式打开 SQLite 库 ${absolute}：${(err as Error).message}。\n` +
        '多实例共用同一个 SQLite 文件依赖 WAL 的共享内存（mmap）与 POSIX 锁，' +
        '需要本机文件系统（如本机磁盘/tmpfs）；NFS、Docker/桌面版宿主机共享挂载等不支持。\n' +
        '请把 DB_PATH 指到本机文件系统（例如 /tmp 或本机数据盘）后重试。',
      { cause: err },
    );
  }
  return db;
}

/**
 * 打开一个轻量连接（不执行 schema 初始化），busy_timeout=0。
 * 供调试写锁等短生命周期场景使用。
 */
export function openDbRaw(dbPath: string): Db {
  const db = new Database(resolve(dbPath));
  db.pragma('busy_timeout = 0');
  return db;
}

/** 判断 better-sqlite3 抛出的是否为 SQLite 锁冲突（SQLITE_BUSY）。 */
export function isSqliteBusy(err: unknown): boolean {
  return (
    err instanceof Error &&
    ((err as { code?: unknown }).code === 'SQLITE_BUSY' || err.message.includes('database is locked'))
  );
}

/** 以只读方式打开同一数据库（验证脚本用于 EXPLAIN QUERY PLAN 取证）。 */
export function openDbReadonly(dbPath: string): Db {
  return new Database(resolve(dbPath), { readonly: true });
}
