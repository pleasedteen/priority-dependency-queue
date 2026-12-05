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

-- 作业声明的产物规格：声明有产物的作业必须交齐每个 name 对应的文件并由有效回执确认，
-- 作业才能 done；无产物的作业不写任何行，行为与无文件派工完全一致。
CREATE TABLE IF NOT EXISTS job_artifact_specs (
  job_id      TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
  name        TEXT NOT NULL,
  seq         INTEGER NOT NULL,
  PRIMARY KEY (job_id, name)
) WITHOUT ROWID;

-- 已完成上传的产物实例：绑定到“某次执行（回执 claim）”。
-- 后继 worker 通过 job_id 读取该作业“获准完成的那次执行”所交的文件（status='done' 的 claim）。
-- content_key 为内容寻址键（sha256），同一内容在 objects/ 下只存一份，引用计数由行集合决定。
CREATE TABLE IF NOT EXISTS artifacts (
  id           TEXT PRIMARY KEY,
  job_id       TEXT NOT NULL REFERENCES jobs(id),
  claim_id     TEXT NOT NULL REFERENCES claims(id),
  name         TEXT NOT NULL,
  size_bytes   INTEGER NOT NULL,
  sha256       TEXT NOT NULL,
  content_key  TEXT NOT NULL,
  created_at   INTEGER NOT NULL
);
-- 一次回执内同一产物名唯一（覆盖上传即 upsert 替换旧行）。
CREATE UNIQUE INDEX IF NOT EXISTS uq_artifacts_claim_name ON artifacts(claim_id, name);
-- 后继按“作业 + 产物名”定位已完成执行所交文件。
CREATE INDEX IF NOT EXISTS idx_artifacts_job_name ON artifacts(job_id, name);
CREATE INDEX IF NOT EXISTS idx_artifacts_claim ON artifacts(claim_id);
CREATE INDEX IF NOT EXISTS idx_artifacts_content ON artifacts(content_key);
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
  return db;
}

/** 以只读方式打开同一数据库（验证脚本用于 EXPLAIN QUERY PLAN 取证）。 */
export function openDbReadonly(dbPath: string): Db {
  return new Database(resolve(dbPath), { readonly: true });
}
