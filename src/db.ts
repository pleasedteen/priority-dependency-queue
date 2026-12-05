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
-- claim_key 是 worker 为一次领取意图生成的幂等键：领取响应丢失后，
-- 同一 worker 用同一 key 重试只会回放原回执，不会额外占用作业。
CREATE TABLE IF NOT EXISTS claims (
  id           TEXT PRIMARY KEY,
  job_id       TEXT NOT NULL REFERENCES jobs(id),
  worker_id    TEXT NOT NULL,
  claim_key    TEXT,
  status       TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active','done','expired')),
  created_at   INTEGER NOT NULL,
  expires_at   INTEGER NOT NULL,
  completed_at INTEGER
);
CREATE INDEX IF NOT EXISTS idx_claims_job             ON claims(job_id);
CREATE INDEX IF NOT EXISTS idx_claims_status_expires  ON claims(status, expires_at);
CREATE UNIQUE INDEX IF NOT EXISTS uq_claims_active_job ON claims(job_id) WHERE status = 'active';
-- 注：uq_claims_claim_key 在 openDb() 的列迁移之后创建（兼容旧库 ALTER 加列）。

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
`;

export type Db = Database.Database;

/** 打开（必要时创建）SQLite 数据库并应用持久性/并发相关 pragma 与 schema。 */
export function openDb(dbPath: string): Db {
  const absolute = resolve(dbPath);
  mkdirSync(dirname(absolute), { recursive: true });
  const db = new Database(absolute);
  db.pragma('journal_mode = WAL');
  db.pragma('synchronous = FULL'); // 强制 kill -9 后已确认事务不丢
  db.pragma('foreign_keys = ON');
  db.pragma('busy_timeout = 5000');
  db.exec(SCHEMA_SQL);
  migrateClaimsClaimKey(db);
  db.exec(
    `CREATE UNIQUE INDEX IF NOT EXISTS uq_claims_claim_key
     ON claims(claim_key) WHERE claim_key IS NOT NULL;`,
  );
  return db;
}

/** 旧版库没有 claims.claim_key 列时就地补列（幂等），供领取响应丢失后的幂等回放。 */
function migrateClaimsClaimKey(db: Db): void {
  const cols = db.prepare('PRAGMA table_info(claims)').all() as { name: string }[];
  if (!cols.some((c) => c.name === 'claim_key')) {
    db.exec('ALTER TABLE claims ADD COLUMN claim_key TEXT');
  }
}

/** 以只读方式打开同一数据库（验证脚本用于 EXPLAIN QUERY PLAN 取证）。 */
export function openDbReadonly(dbPath: string): Db {
  return new Database(resolve(dbPath), { readonly: true });
}
