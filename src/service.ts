import type { Db } from './db.js';
import type { Config } from './config.js';
import type { ArtifactStore, TransferRecord } from './artifacts.js';
import { conflict, notFound, badRequest } from './errors.js';
import { newId, normalizeClientId, nowMs, requireString, toIso, normalizeArtifactName, MAX_ARTIFACTS_PER_JOB } from './util.js';

export type Priority = 'normal' | 'urgent';
export type JobStatus = 'pending' | 'done';
export type RequestStatus = 'active' | 'done' | 'withdrawn';
export type ClaimStatus = 'active' | 'done' | 'expired';

const priOf = (p: Priority): 0 | 1 => (p === 'urgent' ? 1 : 0);
const priorityOf = (n: number): Priority => (n >= 1 ? 'urgent' : 'normal');

interface JobRow {
  id: string;
  seq: number;
  title: string;
  status: JobStatus;
  created_at: number;
}
interface RequestRow {
  id: string;
  target_job_id: string;
  priority: Priority;
  pri: number;
  status: RequestStatus;
  created_at: number;
  updated_at: number;
}
interface ClaimRow {
  id: string;
  job_id: string;
  worker_id: string;
  status: ClaimStatus;
  created_at: number;
  expires_at: number;
  completed_at: number | null;
}
interface ArtifactRow {
  id: string;
  job_id: string;
  claim_id: string;
  name: string;
  size_bytes: number;
  sha256: string;
  content_key: string;
  created_at: number;
}
interface JobRef {
  id: string;
  title: string;
  status: JobStatus;
}

/** 作业登记时声明的产物规格。 */
export interface ArtifactSpecDto {
  name: string;
}

/** 已上传确认的产物实例（绑定某次执行/回执）。 */
export interface ArtifactDto {
  artifactId: string;
  jobId: string;
  claimId: string;
  name: string;
  sizeBytes: number;
  sha256: string;
  createdAt: string;
}

export interface JobDto extends JobRef {
  seq: number;
  createdAt: string;
  dependencies: JobRef[];
  dependents: JobRef[];
  /** 仍有未撤回/未完成请求需要该作业，且作业本身未完成。 */
  needed: boolean;
  /** 剩余请求赋予该作业的最高优先级；无需求时为 null。 */
  effectivePriority: Priority | null;
  /** 全部直接前置作业均已完成。 */
  ready: boolean;
  demandRequestCount: number;
  activeClaim: ClaimDto | null;
  /** 作业登记时声明的产物规格（空数组表示无产物作业，行为与旧版完全一致）。 */
  artifactSpecs: ArtifactSpecDto[];
  /** 该作业获准完成的那次执行所交的产物（未完成时为空数组）。 */
  artifacts: ArtifactDto[];
}

export interface ChainNode extends JobRef {
  priority: Priority | null;
  ready: boolean;
}

export interface RequestDto {
  id: string;
  targetJobId: string;
  priority: Priority;
  status: RequestStatus;
  createdAt: string;
  updatedAt: string;
  targetStatus: JobStatus;
  /** 从最底层前置到目标作业的依赖闭包状态。 */
  chain: ChainNode[];
}

export interface ClaimDto {
  claimId: string;
  jobId: string;
  workerId: string;
  status: ClaimStatus;
  createdAt: string;
  expiresAt: string;
  expiresAtEpochMs: number;
  completedAt: string | null;
  /** 对当前时刻而言回执是否已过原定期限（status 可能仍为 active，等待惰性/定时到期）。 */
  expired: boolean;
  jobTitle?: string;
  /** 该作业当前派工优先级（领取时刻的优先级以服务端日志/请求响应为准）。 */
  priority?: Priority;
  /** 作业声明的产物规格（需要交齐的文件清单）。 */
  artifactSpecs: ArtifactSpecDto[];
  /** 本次执行已经上传成功的产物。 */
  artifacts: ArtifactDto[];
}

export interface StatsDto {
  jobs: { total: number; pending: number; done: number };
  requests: { total: number; active: number; done: number; withdrawn: number; activeUrgent: number; activeNormal: number };
  claims: { total: number; active: number; done: number; expired: number };
  dispatch: { readyUrgentFree: number; readyNormalFree: number; readyClaimed: number; blocked: number };
}

function asRecord(raw: unknown): Record<string, unknown> {
  if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) {
    throw badRequest('请求体必须是 JSON 对象');
  }
  return raw as Record<string, unknown>;
}

function uniqueStrings(value: unknown, field: string): string[] {
  if (value === undefined || value === null) return [];
  if (!Array.isArray(value)) throw badRequest(`字段 ${field} 必须是字符串数组`);
  const out: string[] = [];
  const seen = new Set<string>();
  for (const item of value) {
    if (typeof item !== 'string' || item.trim() === '') throw badRequest(`字段 ${field} 只能包含非空字符串`);
    const id = item.trim();
    if (!seen.has(id)) {
      seen.add(id);
      out.push(id);
    }
  }
  return out;
}

function parsePriority(value: unknown): Priority {
  if (value === undefined || value === null) return 'normal';
  if (value === 'normal' || value === 'urgent') return value;
  throw badRequest("priority 只能是 'normal'（普通）或 'urgent'（紧急）");
}

/**
 * 派工服务：所有写操作都是 better-sqlite3 同步事务，
 * Node 事件循环不会在事务中途插入另一个请求的写操作，
 * 配合 claims 上的部分唯一索引，保证同一作业最多一个有效领取。
 */
export class DispatchService {
  constructor(
    private readonly db: Db,
    private readonly config: Config,
    private readonly store?: ArtifactStore,
  ) {}

  private tx<T>(fn: () => T): T {
    return this.db.transaction(fn)();
  }

  /** 解析并去重登记请求里的 artifacts 规格；无字段或空数组表示无产物作业。 */
  private parseArtifactSpecs(input: Record<string, unknown>): string[] {
    const raw = input.artifacts;
    if (raw === undefined || raw === null) return [];
    if (!Array.isArray(raw)) throw badRequest('字段 artifacts 必须是产物规格数组');
    if (raw.length > MAX_ARTIFACTS_PER_JOB) {
      throw badRequest(`单个作业最多声明 ${MAX_ARTIFACTS_PER_JOB} 个产物`);
    }
    const names: string[] = [];
    const seen = new Set<string>();
    for (const item of raw) {
      // 兼容字符串简写与 {name} 对象两种写法。
      const candidate =
        typeof item === 'string' ? item : (item as Record<string, unknown> | null)?.name;
      const name = normalizeArtifactName(candidate);
      if (seen.has(name)) throw badRequest(`产物名重复: ${name}`);
      seen.add(name);
      names.push(name);
    }
    return names;
  }

  // ---------------------------------------------------------------- 基础查询

  health(): { ok: true; time: string; db: string } {
    return { ok: true, time: new Date().toISOString(), db: this.config.dbPath };
  }

  stats(): StatsDto {
    const get = <T>(sql: string, ...params: unknown[]): T =>
      this.db.prepare(sql).get(...params) as T;
    return {
      jobs: get<StatsDto['jobs']>(
        `SELECT COUNT(*) AS total,
                COALESCE(SUM(CASE WHEN status='pending' THEN 1 ELSE 0 END), 0) AS pending,
                COALESCE(SUM(CASE WHEN status='done' THEN 1 ELSE 0 END), 0) AS done FROM jobs`,
      ),
      requests: get<StatsDto['requests']>(
        `SELECT COUNT(*) AS total,
                COALESCE(SUM(CASE WHEN status='active' THEN 1 ELSE 0 END), 0) AS active,
                COALESCE(SUM(CASE WHEN status='done' THEN 1 ELSE 0 END), 0) AS done,
                COALESCE(SUM(CASE WHEN status='withdrawn' THEN 1 ELSE 0 END), 0) AS withdrawn,
                COALESCE(SUM(CASE WHEN status='active' AND pri=1 THEN 1 ELSE 0 END), 0) AS activeUrgent,
                COALESCE(SUM(CASE WHEN status='active' AND pri=0 THEN 1 ELSE 0 END), 0) AS activeNormal
         FROM requests`,
      ),
      claims: get<StatsDto['claims']>(
        `SELECT COUNT(*) AS total,
                COALESCE(SUM(CASE WHEN status='active' THEN 1 ELSE 0 END), 0) AS active,
                COALESCE(SUM(CASE WHEN status='done' THEN 1 ELSE 0 END), 0) AS done,
                COALESCE(SUM(CASE WHEN status='expired' THEN 1 ELSE 0 END), 0) AS expired
         FROM claims`,
      ),
      dispatch: get<StatsDto['dispatch']>(
        `SELECT
           COALESCE(SUM(CASE WHEN ready=1 AND claimed=0 AND pri=1 THEN 1 ELSE 0 END), 0) AS readyUrgentFree,
           COALESCE(SUM(CASE WHEN ready=1 AND claimed=0 AND pri=0 THEN 1 ELSE 0 END), 0) AS readyNormalFree,
           COALESCE(SUM(CASE WHEN ready=1 AND claimed=1 THEN 1 ELSE 0 END), 0) AS readyClaimed,
           COALESCE(SUM(CASE WHEN ready=0 THEN 1 ELSE 0 END), 0) AS blocked
         FROM dispatch`,
      ),
    };
  }

  /** 领取下一项所使用的 SQL 执行计划（验证脚本/性能说明取证用）。 */
  queryPlan(priority: Priority): unknown[] {
    const pri = priOf(priority);
    return this.db
      .prepare('EXPLAIN QUERY PLAN SELECT job_id FROM dispatch WHERE ready=1 AND claimed=0 AND pri=? ORDER BY seq ASC LIMIT 1')
      .all(pri) as unknown[];
  }

  // ---------------------------------------------------------------- 启动恢复/对账

  /**
   * 服务启动时调用：
   * 1. 把已过原到期时间的 active 回执置为 expired（到期时间永不重写，沿用原期限）；
   * 2. 兜底把目标已完成的 active 请求置为 done；
   * 3. 从 jobs/job_deps/demand/claims 全量重建 dispatch 物化队列。
   * 2 万行级别的重建只在启动时发生，不属于三个被测量的热操作。
   * 启动对账产生的孤儿产物文件在事务提交后由调用方（server 入口）清理。
   */
  reconcile(): { expiredClaims: number; dispatchRows: number; orphanContentKeys: string[] } {
    const orphanContentKeys: string[] = [];
    const result = this.tx(() => {
      const due = this.expireDueClaims(nowMs());
      for (const d of due) orphanContentKeys.push(...d.contentKeys);
      this.db
        .prepare(
          `UPDATE requests SET status='done', updated_at=?
           WHERE status='active' AND target_job_id IN (SELECT id FROM jobs WHERE status='done')`,
        )
        .run(nowMs());
      this.db
        .prepare(
          `DELETE FROM dispatch
           WHERE job_id NOT IN (SELECT id FROM jobs WHERE status='pending')
              OR job_id NOT IN (SELECT DISTINCT job_id FROM demand)`,
        )
        .run();
      this.db
        .prepare(
          `INSERT INTO dispatch(job_id, pri, ready, claimed, seq)
           SELECT j.id,
                  MAX(d.pri),
                  CASE WHEN NOT EXISTS (
                    SELECT 1 FROM job_deps jd
                    JOIN jobs j2 ON j2.id = jd.dep_id
                    WHERE jd.job_id = j.id AND j2.status <> 'done'
                  ) THEN 1 ELSE 0 END,
                  CASE WHEN EXISTS (
                    SELECT 1 FROM claims c WHERE c.job_id = j.id AND c.status='active'
                  ) THEN 1 ELSE 0 END,
                  j.seq
           FROM jobs j
           JOIN demand d ON d.job_id = j.id
           WHERE j.status = 'pending'
           GROUP BY j.id
           ON CONFLICT(job_id) DO UPDATE SET
             pri = excluded.pri,
             ready = excluded.ready,
             claimed = excluded.claimed`,
        )
        .run();
      const row = this.db.prepare('SELECT COUNT(*) AS n FROM dispatch').get() as { n: number };
      return { expiredClaims: due.length, dispatchRows: row.n };
    });
    return { ...result, orphanContentKeys: this.distinctReferencedFilter(orphanContentKeys) };
  }

  /** 后台定时清扫：到期回执立即失效、释放队列占用并清理其未确认产物。 */
  sweepExpired(): number {
    let contentKeys: string[] = [];
    const n = this.tx(() => {
      const due = this.expireDueClaims(nowMs());
      contentKeys = this.distinctReferencedFilter(due.flatMap((d) => d.contentKeys));
      return due.length;
    });
    // 文件删除在事务提交之后：即使删除失败，数据库已一致，对象文件也不再被任何行引用。
    void this.unlinkContentKeys(contentKeys);
    return n;
  }

  // ---------------------------------------------------------------- 作业登记

  registerJob(raw: unknown): JobDto {
    const input = asRecord(raw);
    const id = this.tx(() => this.insertJob(input).id);
    return this.getJob(id);
  }

  registerJobsBatch(raw: unknown): { count: number; jobs: JobDto[] } {
    const input = asRecord(raw);
    const items = input.jobs;
    if (!Array.isArray(items)) throw badRequest('请求体必须包含 jobs 数组');
    if (items.length === 0) throw badRequest('jobs 不能为空');
    if (items.length > 50_000) throw badRequest('单批最多登记 50000 个作业');
    return this.tx(() => {
      const rows = items.map((item) => this.insertJob(asRecord(item)));
      return { count: rows.length, jobs: rows.map((r) => this.jobDto(r.id)) };
    });
  }

  /** 调用方必须已在事务中。 */
  private insertJob(input: Record<string, unknown>): JobRow {
    const title = requireString(input.title, 'title', 200);
    const id = normalizeClientId(input.jobId) ?? newId('job');
    const dependencies = uniqueStrings(input.dependencies, 'dependencies');
    const artifactNames = this.parseArtifactSpecs(input);

    if (this.db.prepare('SELECT 1 FROM jobs WHERE id=?').get(id)) {
      throw conflict('job_exists', `作业 ${id} 已登记，请勿重复提交`);
    }
    if (dependencies.includes(id)) throw badRequest(`作业 ${id} 不能依赖自身`);
    for (const depId of dependencies) {
      if (!this.db.prepare('SELECT 1 FROM jobs WHERE id=?').get(depId)) {
        throw badRequest(`前置作业 ${depId} 尚未登记；请先登记前置作业，再引用其 ID`);
      }
    }

    const seqRow = this.db.prepare('SELECT COALESCE(MAX(seq), 0) + 1 AS next_seq FROM jobs').get() as {
      next_seq: number;
    };
    const ts = nowMs();
    this.db
      .prepare('INSERT INTO jobs(id, seq, title, status, created_at) VALUES (?, ?, ?, ?, ?)')
      .run(id, seqRow.next_seq, title, 'pending', ts);
    const insDep = this.db.prepare('INSERT INTO job_deps(job_id, dep_id) VALUES (?, ?)');
    for (const depId of dependencies) insDep.run(id, depId);
    const insSpec = this.db.prepare('INSERT INTO job_artifact_specs(job_id, name, seq) VALUES (?, ?, ?)');
    artifactNames.forEach((name, i) => insSpec.run(id, name, i));
    return this.db.prepare('SELECT * FROM jobs WHERE id=?').get(id) as JobRow;
  }

  // ---------------------------------------------------------------- 请求

  createRequest(raw: unknown): RequestDto {
    const input = asRecord(raw);
    const id = this.tx(() => this.insertRequest(input).id);
    return this.getRequest(id);
  }

  createRequestsBatch(raw: unknown): { count: number; requests: RequestDto[] } {
    const input = asRecord(raw);
    const items = input.requests;
    if (!Array.isArray(items)) throw badRequest('请求体必须包含 requests 数组');
    if (items.length === 0) throw badRequest('requests 不能为空');
    if (items.length > 50_000) throw badRequest('单批最多创建 50000 个请求');
    return this.tx(() => {
      const rows = items.map((item) => this.insertRequest(asRecord(item)));
      return { count: rows.length, requests: rows.map((r) => this.requestDto(r.id)) };
    });
  }

  /** 调用方必须已在事务中。 */
  private insertRequest(input: Record<string, unknown>): RequestRow {
    const id = normalizeClientId(input.requestId) ?? newId('req');
    const targetJobId = requireString(input.targetJobId, 'targetJobId', 128);
    const priority = parsePriority(input.priority);

    if (this.db.prepare('SELECT 1 FROM requests WHERE id=?').get(id)) {
      throw conflict('request_exists', `请求 ${id} 已存在`);
    }
    const target = this.db.prepare('SELECT * FROM jobs WHERE id=?').get(targetJobId) as JobRow | undefined;
    if (!target) throw notFound('job', targetJobId);

    const ts = nowMs();
    this.db
      .prepare(
        `INSERT INTO requests(id, target_job_id, priority, pri, status, created_at, updated_at)
         VALUES (?, ?, ?, ?, 'active', ?, ?)`,
      )
      .run(id, targetJobId, priority, priOf(priority), ts, ts);

    // 优先级沿全部（传递）前置作业传播：为闭包内每个作业写一条需求贡献。
    const closure = this.closureIds(targetJobId);
    const insDemand = this.db.prepare(
      `INSERT INTO demand(job_id, request_id, pri) VALUES (?, ?, ?)
       ON CONFLICT(job_id, request_id) DO UPDATE SET pri = excluded.pri`,
    );
    for (const jobId of closure) insDemand.run(jobId, id, priOf(priority));
    this.refreshDispatch(closure);

    // 目标作业已完成 → 请求直接完成（已完成作业可直接复用，无需派工）。
    if (target.status === 'done') {
      this.db
        .prepare("UPDATE requests SET status='done', updated_at=? WHERE id=?")
        .run(ts, id);
    }
    return this.db.prepare('SELECT * FROM requests WHERE id=?').get(id) as RequestRow;
  }

  /** 调级：只更新本请求的需求行 + 闭包内作业的聚合优先级，成本 O(链长)。 */
  setRequestPriority(requestId: string, rawPriority: unknown): RequestDto {
    const priority = parsePriority(rawPriority);
    return this.tx(() => {
      const req = this.getRequestRowOr404(requestId);
      if (req.status !== 'active') {
        throw conflict(
          'request_not_active',
          `请求 ${requestId} 当前状态为 ${req.status}，只有未完成(active)请求可以调级`,
          { status: req.status },
        );
      }
      const closure = this.closureIds(req.target_job_id);
      const ts = nowMs();
      this.db
        .prepare('UPDATE requests SET priority=?, pri=?, updated_at=? WHERE id=?')
        .run(priority, priOf(priority), ts, requestId);
      this.db.prepare('UPDATE demand SET pri=? WHERE request_id=?').run(priOf(priority), requestId);
      if (closure.length > 0) {
        const ph = placeholders(closure.length);
        this.db
          .prepare(
            `UPDATE dispatch SET pri = (
               SELECT COALESCE(MAX(d.pri), 0) FROM demand d WHERE d.job_id = dispatch.job_id
             ) WHERE job_id IN (${ph})`,
          )
          .run(...closure);
      }
      return this.requestDto(requestId);
    });
  }

  /** 撤回：删除本请求的需求贡献；共享作业的去留/优先级完全由剩余请求决定。 */
  withdrawRequest(requestId: string): RequestDto {
    return this.tx(() => {
      const req = this.getRequestRowOr404(requestId);
      if (req.status !== 'active') {
        throw conflict(
          'request_not_active',
          `请求 ${requestId} 当前状态为 ${req.status}，只有未完成(active)请求可以撤回`,
          { status: req.status },
        );
      }
      const closure = this.closureIds(req.target_job_id);
      const ts = nowMs();
      this.db.prepare("UPDATE requests SET status='withdrawn', updated_at=? WHERE id=?").run(ts, requestId);
      this.db.prepare('DELETE FROM demand WHERE request_id=?').run(requestId);
      if (closure.length > 0) {
        const ph = placeholders(closure.length);
        // 仍有其他请求需要的作业：按剩余贡献重算优先级。
        this.db
          .prepare(
            `UPDATE dispatch SET pri = (
               SELECT COALESCE(MAX(d.pri), 0) FROM demand d WHERE d.job_id = dispatch.job_id
             ) WHERE job_id IN (${ph})
               AND EXISTS (SELECT 1 FROM demand d WHERE d.job_id = dispatch.job_id)`,
          )
          .run(...closure);
        // 不再被任何剩余请求需要的作业：移出派工队列（在途领取不受影响，仍可在原期限内完成）。
        this.db
          .prepare(
            `DELETE FROM dispatch WHERE job_id IN (${ph})
               AND NOT EXISTS (SELECT 1 FROM demand d WHERE d.job_id = dispatch.job_id)`,
          )
          .run(...closure);
      }
      return this.requestDto(requestId);
    });
  }

  // ---------------------------------------------------------------- 领取 / 完成

  claimNext(raw: unknown): ClaimDto | null {
    const input = asRecord(raw);
    const workerId = requireString(input.workerId, 'workerId', 100);
    let ttlMs = this.config.claimTtlMs;
    if (input.ttlMs !== undefined && input.ttlMs !== null) {
      const n = Number(input.ttlMs);
      if (!Number.isFinite(n) || n <= 0) throw badRequest('ttlMs 必须是正整数（毫秒）');
      ttlMs = Math.min(Math.max(Math.floor(n), 500), 60 * 60 * 1000);
    }

    let orphanKeys: string[] = [];
    const result = this.tx(() => {
      const now = nowMs();
      const due = this.expireDueClaims(now);
      orphanKeys = this.distinctReferencedFilter(due.flatMap((d) => d.contentKeys));

      // 索引化选择：先在 (ready=1, claimed=0, pri=1) 上按 seq 取第一条，
      // 没有可领紧急作业再取普通作业。LIMIT 1 + 索引顺序，绝不遍历两万条噪声。
      const pick = (pri: 0 | 1): { job_id: string } | undefined =>
        this.db
          .prepare('SELECT job_id FROM dispatch WHERE ready=1 AND claimed=0 AND pri=? ORDER BY seq ASC LIMIT 1')
          .get(pri) as { job_id: string } | undefined;
      const candidate = pick(1) ?? pick(0);
      if (!candidate) return null;

      const jobId = candidate.job_id;
      const claimId = newId('clm');
      const expiresAt = now + ttlMs;
      try {
        this.db
          .prepare(
            `INSERT INTO claims(id, job_id, worker_id, status, created_at, expires_at)
             VALUES (?, ?, ?, 'active', ?, ?)`,
          )
          .run(claimId, jobId, workerId, now, expiresAt);
      } catch (err) {
        // uq_claims_active_job 部分唯一索引是最后一道防线。
        throw conflict('job_already_claimed', `作业 ${jobId} 已存在有效领取，请重新领取下一项`, {
          reason: (err as Error).message,
        });
      }
      this.db.prepare('UPDATE dispatch SET claimed=1 WHERE job_id=?').run(jobId);
      return this.claimDto(claimId);
    });
    // 事务提交后清理过期回执遗留的对象文件（失败不影响领取结果）。
    void this.unlinkContentKeys(orphanKeys);
    return result;
  }

  completeClaim(claimId: string, rawWorkerId?: unknown): ClaimDto {
    if (rawWorkerId !== undefined && rawWorkerId !== null) {
      requireString(rawWorkerId, 'workerId', 100);
    }

    // 先在事务外做权威判定（本服务所有写操作同步串行，判定与后续事务之间不会插入其他请求）。
    const peek = this.db.prepare('SELECT * FROM claims WHERE id=?').get(claimId) as ClaimRow | undefined;
    if (!peek) throw notFound('claim', claimId);
    const now = nowMs();

    // 幂等：重复确认已完成回执直接返回当前状态（worker 重试安全）。
    if (peek.status === 'done') return this.claimDto(claimId);

    // 到期判定以领取时写入的原 expires_at 为准，调级/撤回/重启都不会延长它。
    if (peek.status === 'expired' || peek.expires_at <= now) {
      // 关键：到期失效是一个独立提交的事务；随后抛出的 409 不能把 expired 标记一起回滚。
      this.sweepExpired();
      throw conflict(
        'claim_expired',
        `领取回执 ${claimId} 已超过原定期限并立即失效；作业 ${peek.job_id} 若仍有需求可由其他进程接手`,
        { claimId, jobId: peek.job_id, expiresAt: toIso(peek.expires_at), serverTime: new Date(now).toISOString() },
      );
    }

    return this.tx(() => {
      const claim = this.db.prepare('SELECT * FROM claims WHERE id=?').get(claimId) as ClaimRow;
      // 文件交接闸门：声明有产物的作业必须交齐全部声明文件（且每个文件由本回执上传确认）。
      const missing = this.missingArtifactSpecs(claim.job_id, claimId);
      if (missing.length > 0) {
        throw conflict(
          'artifacts_incomplete',
          `作业 ${claim.job_id} 声明的产物尚未交齐，不能确认完成；缺少: ${missing.join(', ')}`,
          { jobId: claim.job_id, claimId, missing },
        );
      }
      this.db
        .prepare("UPDATE claims SET status='done', completed_at=? WHERE id=?")
        .run(now, claimId);
      this.db
        .prepare("UPDATE jobs SET status='done' WHERE id=? AND status='pending'")
        .run(claim.job_id);
      // 目标作业做完 → 以它为目标的请求变为已完成。
      this.db
        .prepare(
          `UPDATE requests SET status='done', updated_at=?
           WHERE target_job_id=? AND status='active'`,
        )
        .run(now, claim.job_id);
      // 作业已完成，离开派工队列（历史需求行保留，用于审计与闭包展示）。
      this.db.prepare('DELETE FROM dispatch WHERE job_id=?').run(claim.job_id);

      // 唤醒直接后继：若其后置全部完成，则 ready=1（同样是集合式 UPDATE）。
      const dependents = this.db
        .prepare('SELECT job_id FROM job_deps WHERE dep_id=?')
        .all(claim.job_id) as { job_id: string }[];
      if (dependents.length > 0) {
        const ids = dependents.map((d) => d.job_id);
        const ph = placeholders(ids.length);
        this.db
          .prepare(
            `UPDATE dispatch SET ready = CASE WHEN NOT EXISTS (
               SELECT 1 FROM job_deps jd
               JOIN jobs j ON j.id = jd.dep_id
               WHERE jd.job_id = dispatch.job_id AND j.status <> 'done'
             ) THEN 1 ELSE 0 END
             WHERE job_id IN (${ph})`,
          )
          .run(...ids);
      }
      return this.claimDto(claimId);
    });
  }

  // ---------------------------------------------------------------- 产物交接

  /** 返回该回执名下还缺哪些声明产物（空数组=已交齐）。调用方须在事务中。 */
  private missingArtifactSpecs(jobId: string, claimId: string): string[] {
    const specs = this.db
      .prepare('SELECT name FROM job_artifact_specs WHERE job_id=? ORDER BY seq ASC')
      .all(jobId) as { name: string }[];
    if (specs.length === 0) return [];
    const have = new Set(
      (this.db.prepare('SELECT name FROM artifacts WHERE claim_id=?').all(claimId) as { name: string }[]).map(
        (r) => r.name,
      ),
    );
    return specs.filter((s) => !have.has(s.name)).map((s) => s.name);
  }

  private getSpecs(jobId: string): ArtifactSpecDto[] {
    return (
      this.db
        .prepare('SELECT name FROM job_artifact_specs WHERE job_id=? ORDER BY seq ASC')
        .all(jobId) as { name: string }[]
    ).map((r) => ({ name: r.name }));
  }

  /**
   * 上传前置校验（在开始吸入请求流之前）：
   * 回执必须存在、属于该作业、当前 active 且未过原期限；产物名必须是作业声明过的。
   * 返回作业与回执信息供 HTTP 层落盘使用。
   */
  beginArtifactUpload(claimId: string, jobId: string, name: string): { jobId: string; maxBytes: number } {
    return this.tx(() => {
      const claim = this.db.prepare('SELECT * FROM claims WHERE id=?').get(claimId) as ClaimRow | undefined;
      if (!claim) throw notFound('claim', claimId);
      if (claim.job_id !== jobId) {
        throw badRequest(`回执 ${claimId} 不属于作业 ${jobId}`);
      }
      if (claim.status !== 'active' || claim.expires_at <= nowMs()) {
        // 旧回执的迟到上传一律拒绝，且不能改动接手结果。
        throw conflict('claim_expired', `回执 ${claimId} 已失效，不能再上传产物`, {
          claimId,
          jobId,
          expiresAt: toIso(claim.expires_at),
          serverTime: new Date(nowMs()).toISOString(),
        });
      }
      const spec = this.db
        .prepare('SELECT 1 FROM job_artifact_specs WHERE job_id=? AND name=?')
        .get(jobId, name);
      if (!spec) {
        throw badRequest(`作业 ${jobId} 未声明产物 ${name}；只允许上传登记时声明的产物名`);
      }
      return { jobId, maxBytes: this.config.maxArtifactBytes };
    });
  }

  /**
   * 流式上传完成后在单个事务内登记产物（upsert 覆盖同名旧上传）。
   * 被覆盖的旧内容键若不再被任何行引用，随返回值交给 HTTP 层在提交后删文件。
   */
  commitArtifactUpload(input: {
    claimId: string;
    jobId: string;
    name: string;
    sizeBytes: number;
    sha256: string;
    contentKey: string;
  }): { artifact: ArtifactDto; replacedContentKeys: string[] } {
    return this.tx(() => {
      // 落盘期间回执可能恰好到期/被接手：提交前再权威判定一次，拒绝写入。
      const claim = this.db.prepare('SELECT * FROM claims WHERE id=?').get(input.claimId) as ClaimRow | undefined;
      if (!claim) throw notFound('claim', input.claimId);
      if (claim.status !== 'active' || claim.expires_at <= nowMs()) {
        throw conflict('claim_expired', `回执 ${input.claimId} 已失效，上传结果不予登记`, {
          claimId: input.claimId,
          jobId: input.jobId,
        });
      }
      const existing = this.db
        .prepare('SELECT id, content_key FROM artifacts WHERE claim_id=? AND name=?')
        .get(input.claimId, input.name) as { id: string; content_key: string } | undefined;

      const ts = nowMs();
      let artifactId: string;
      if (existing) {
        artifactId = existing.id;
        this.db
          .prepare(
            `UPDATE artifacts SET size_bytes=?, sha256=?, content_key=?, job_id=?, created_at=? WHERE id=?`,
          )
          .run(input.sizeBytes, input.sha256, input.contentKey, input.jobId, ts, artifactId);
      } else {
        artifactId = newId('art');
        this.db
          .prepare(
            `INSERT INTO artifacts(id, job_id, claim_id, name, size_bytes, sha256, content_key, created_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
          )
          .run(
            artifactId,
            input.jobId,
            input.claimId,
            input.name,
            input.sizeBytes,
            input.sha256,
            input.contentKey,
            ts,
          );
      }
      const replacedContentKeys = existing ? this.distinctReferencedFilter([existing.content_key]) : [];
      return { artifact: this.artifactDto(artifactId), replacedContentKeys };
    });
  }

  /** 某次回执（执行）名下已交的产物。 */
  listClaimArtifacts(claimId: string): { claim: ClaimDto; artifacts: ArtifactDto[] } {
    const claim = this.db.prepare('SELECT 1 FROM claims WHERE id=?').get(claimId);
    if (!claim) throw notFound('claim', claimId);
    const rows = this.db
      .prepare('SELECT id FROM artifacts WHERE claim_id=? ORDER BY name ASC')
      .all(claimId) as { id: string }[];
    return { claim: this.claimDto(claimId), artifacts: rows.map((r) => this.artifactDto(r.id)) };
  }

  /**
   * 后继 worker 读取某作业“获准完成的那次执行”所交的文件：
   * 只暴露 status='done' 的回执名下产物（active/expired 的半成品永不外露）。
   */
  listJobArtifacts(jobId: string): { job: JobDto; artifacts: ArtifactDto[] } {
    const job = this.db.prepare('SELECT id FROM jobs WHERE id=?').get(jobId);
    if (!job) throw notFound('job', jobId);
    const rows = this.db
      .prepare(
        `SELECT a.id FROM artifacts a
         JOIN claims c ON c.id = a.claim_id
         WHERE a.job_id=? AND c.status='done'
         ORDER BY a.name ASC`,
      )
      .all(jobId) as { id: string }[];
    return { job: this.jobDto(jobId), artifacts: rows.map((r) => this.artifactDto(r.id)) };
  }

  /** 下载定位（作业维度）：仅当产物属于该作业已完成执行时才放行。 */
  getJobArtifactForDownload(jobId: string, name: string): ArtifactRow {
    const row = this.db
      .prepare(
        `SELECT a.* FROM artifacts a
         JOIN claims c ON c.id = a.claim_id
         WHERE a.job_id=? AND a.name=? AND c.status='done'`,
      )
      .get(jobId, name) as ArtifactRow | undefined;
    if (!row) throw notFound('artifact', `${jobId}/${name}`);
    return row;
  }

  /** 下载定位（回执维度）：回执必须 done，active 执行的在途文件不可下载。 */
  getClaimArtifactForDownload(claimId: string, name: string): ArtifactRow {
    const claim = this.db.prepare('SELECT status FROM claims WHERE id=?').get(claimId) as
      | { status: ClaimStatus }
      | undefined;
    if (!claim) throw notFound('claim', claimId);
    if (claim.status !== 'done') {
      throw conflict('claim_not_done', `回执 ${claimId} 尚未获准完成，其在途产物不可下载`, { claimId, status: claim.status });
    }
    const row = this.db
      .prepare('SELECT * FROM artifacts WHERE claim_id=? AND name=?')
      .get(claimId, name) as ArtifactRow | undefined;
    if (!row) throw notFound('artifact', `${claimId}/${name}`);
    return row;
  }

  transferMonitor(): TransferRecord[] {
    return this.store?.monitor.recent(100) ?? [];
  }

  private artifactDto(id: string): ArtifactDto {
    const a = this.db.prepare('SELECT * FROM artifacts WHERE id=?').get(id) as ArtifactRow;
    return {
      artifactId: a.id,
      jobId: a.job_id,
      claimId: a.claim_id,
      name: a.name,
      sizeBytes: a.size_bytes,
      sha256: a.sha256,
      createdAt: toIso(a.created_at) ?? new Date(a.created_at).toISOString(),
    };
  }

  // ---------------------------------------------------------------- 查询

  getJob(id: string): JobDto {
    return this.jobDto(id);
  }

  listJobs(query: { status?: unknown; limit?: unknown; offset?: unknown }): { items: JobDto[]; total: number } {
    const status = query.status === undefined || query.status === '' ? null : String(query.status);
    if (status !== null && status !== 'pending' && status !== 'done') {
      throw badRequest("status 只能是 'pending' 或 'done'");
    }
    const limit = clampInt(query.limit, 50, 1, 500);
    const offset = clampInt(query.offset, 0, 0, 1_000_000);
    const where = status ? 'WHERE status=?' : '';
    const total = (this.db.prepare(`SELECT COUNT(*) AS n FROM jobs ${where}`).get(...(status ? [status] : [])) as { n: number }).n;
    const rows = this.db
      .prepare(`SELECT id FROM jobs ${where} ORDER BY seq ASC LIMIT ? OFFSET ?`)
      .all(...(status ? [status, limit, offset] : [limit, offset])) as { id: string }[];
    return { items: rows.map((r) => this.jobDto(r.id)), total };
  }

  getRequest(id: string): RequestDto {
    return this.requestDto(id);
  }

  listRequests(query: { status?: unknown; priority?: unknown; limit?: unknown; offset?: unknown }): {
    items: RequestDto[];
    total: number;
  } {
    const clauses: string[] = [];
    const params: unknown[] = [];
    const status = query.status === undefined || query.status === '' ? null : String(query.status);
    if (status) {
      if (!['active', 'done', 'withdrawn'].includes(status)) throw badRequest("status 只能是 active/done/withdrawn");
      clauses.push('status=?');
      params.push(status);
    }
    if (query.priority !== undefined && query.priority !== '') {
      const p = parsePriority(query.priority);
      clauses.push('pri=?');
      params.push(priOf(p));
    }
    const limit = clampInt(query.limit, 50, 1, 500);
    const offset = clampInt(query.offset, 0, 0, 1_000_000);
    const where = clauses.length ? `WHERE ${clauses.join(' AND ')}` : '';
    const total = (this.db.prepare(`SELECT COUNT(*) AS n FROM requests ${where}`).get(...params) as { n: number }).n;
    const rows = this.db
      .prepare(`SELECT id FROM requests ${where} ORDER BY created_at ASC, id ASC LIMIT ? OFFSET ?`)
      .all(...params, limit, offset) as { id: string }[];
    return { items: rows.map((r) => this.requestDto(r.id)), total };
  }

  getClaim(id: string): ClaimDto {
    return this.claimDto(id);
  }

  listClaims(query: { jobId?: unknown; status?: unknown; limit?: unknown }): { items: ClaimDto[]; total: number } {
    const clauses: string[] = [];
    const params: unknown[] = [];
    if (query.jobId) {
      clauses.push('job_id=?');
      params.push(String(query.jobId));
    }
    if (query.status) {
      const s = String(query.status);
      if (!['active', 'done', 'expired'].includes(s)) throw badRequest("status 只能是 active/done/expired");
      clauses.push('status=?');
      params.push(s);
    }
    const limit = clampInt(query.limit, 100, 1, 500);
    const where = clauses.length ? `WHERE ${clauses.join(' AND ')}` : '';
    const total = (this.db.prepare(`SELECT COUNT(*) AS n FROM claims ${where}`).get(...params) as { n: number }).n;
    const rows = this.db
      .prepare(`SELECT id FROM claims ${where} ORDER BY created_at DESC LIMIT ?`)
      .all(...params, limit) as { id: string }[];
    return { items: rows.map((r) => this.claimDto(r.id)), total };
  }

  // ---------------------------------------------------------------- 内部 DTO/SQL 辅助

  private getRequestRowOr404(id: string): RequestRow {
    const row = this.db.prepare('SELECT * FROM requests WHERE id=?').get(id) as RequestRow | undefined;
    if (!row) throw notFound('request', id);
    return row;
  }

  /** 从目标出发沿 job_deps 向上的传递闭包（含目标自身），递归 CTE + 主键索引。 */
  private closureIds(targetJobId: string): string[] {
    const rows = this.db
      .prepare(
        `WITH RECURSIVE closure(id) AS (
           SELECT id FROM jobs WHERE id = ?
           UNION
           SELECT jd.dep_id FROM job_deps jd
           JOIN closure c ON jd.job_id = c.id
         )
         SELECT id FROM closure`,
      )
      .all(targetJobId) as { id: string }[];
    return rows.map((r) => r.id);
  }

  /** 为给定闭包作业重算 dispatch（新需求插入缺失行，已存在行更新优先级/就绪）。 */
  private refreshDispatch(ids: string[]): void {
    if (ids.length === 0) return;
    const ph = placeholders(ids.length);
    this.db
      .prepare(
        `INSERT INTO dispatch(job_id, pri, ready, claimed, seq)
         SELECT j.id,
                COALESCE((SELECT MAX(d.pri) FROM demand d WHERE d.job_id = j.id), 0),
                CASE WHEN NOT EXISTS (
                  SELECT 1 FROM job_deps jd
                  JOIN jobs j2 ON j2.id = jd.dep_id
                  WHERE jd.job_id = j.id AND j2.status <> 'done'
                ) THEN 1 ELSE 0 END,
                CASE WHEN EXISTS (
                  SELECT 1 FROM claims c WHERE c.job_id = j.id AND c.status='active'
                ) THEN 1 ELSE 0 END,
                j.seq
         FROM jobs j
         WHERE j.id IN (${ph}) AND j.status = 'pending'
         ON CONFLICT(job_id) DO UPDATE SET
           pri = excluded.pri,
           ready = excluded.ready`,
      )
      .run(...ids);
  }

  /**
   * 把所有已到期的 active 回执置 expired，并释放对应队列占用、删除该回执已上传的产物行。
   * 调用方须在事务中。返回每个过期回执的作业与待删内容键（事务提交后再删文件）。
   */
  private expireDueClaims(now: number): { id: string; jobId: string; contentKeys: string[] }[] {
    const due = this.db
      .prepare("SELECT id, job_id FROM claims WHERE status='active' AND expires_at <= ?")
      .all(now) as { id: string; job_id: string }[];
    if (due.length === 0) return [];
    const mark = this.db.prepare("UPDATE claims SET status='expired' WHERE id=? AND status='active'");
    const result: { id: string; jobId: string; contentKeys: string[] }[] = [];
    for (const c of due) {
      mark.run(c.id);
      // 旧回执的迟到上传/确认都不能改动接手结果：先把它名下的全部产物摘除。
      const rows = this.db.prepare('SELECT content_key FROM artifacts WHERE claim_id=?').all(c.id) as {
        content_key: string;
      }[];
      this.db.prepare('DELETE FROM artifacts WHERE claim_id=?').run(c.id);
      result.push({ id: c.id, jobId: c.job_id, contentKeys: rows.map((r) => r.content_key) });
    }
    const jobIds = [...new Set(due.map((c) => c.job_id))];
    const ph = placeholders(jobIds.length);
    this.db
      .prepare(
        `UPDATE dispatch SET claimed=0 WHERE claimed=1 AND job_id IN (${ph})
         AND NOT EXISTS (
           SELECT 1 FROM claims c WHERE c.job_id = dispatch.job_id AND c.status='active'
         )`,
      )
      .run(...jobIds);
    return result;
  }

  /** 过滤出在当前事务内已无任何 artifacts 行引用的内容键（去重）。 */
  private distinctReferencedFilter(keys: string[]): string[] {
    const unique = [...new Set(keys)];
    if (unique.length === 0 || !this.store) return [];
    const stillRef = this.db.prepare('SELECT 1 FROM artifacts WHERE content_key=? LIMIT 1');
    return unique.filter((key) => stillRef.get(key) === undefined);
  }

  /** 事务提交后删除孤儿对象文件；失败只记录、不影响数据库一致性。 */
  private async unlinkContentKeys(keys: string[]): Promise<void> {
    if (!this.store || keys.length === 0) return;
    await Promise.all(
      keys.map(async (key) => {
        try {
          await this.store!.unlinkObjectIfUnreferenced(key, false);
        } catch (err) {
          console.error('[artifacts] 清理孤儿对象文件失败:', key, (err as Error).message);
        }
      }),
    );
  }

  private jobDto(id: string): JobDto {
    const j = this.db.prepare('SELECT * FROM jobs WHERE id=?').get(id) as JobRow | undefined;
    if (!j) throw notFound('job', id);
    const dependencies = this.db
      .prepare(
        `SELECT j2.id, j2.title, j2.status FROM job_deps jd
         JOIN jobs j2 ON j2.id = jd.dep_id
         WHERE jd.job_id = ? ORDER BY j2.seq ASC`,
      )
      .all(id) as JobRef[];
    const dependents = this.db
      .prepare(
        `SELECT j2.id, j2.title, j2.status FROM job_deps jd
         JOIN jobs j2 ON j2.id = jd.job_id
         WHERE jd.dep_id = ? ORDER BY j2.seq ASC`,
      )
      .all(id) as JobRef[];
    const agg = this.db
      .prepare('SELECT COUNT(*) AS n, COALESCE(MAX(pri), 0) AS max_pri FROM demand WHERE job_id=?')
      .get(id) as { n: number; max_pri: number };
    const disp = this.db
      .prepare('SELECT ready, claimed FROM dispatch WHERE job_id=?')
      .get(id) as { ready: number; claimed: number } | undefined;
    const active = this.db
      .prepare("SELECT id FROM claims WHERE job_id=? AND status='active' ORDER BY created_at DESC LIMIT 1")
      .get(id) as { id: string } | undefined;

    const needed = j.status === 'pending' && agg.n > 0;
    // 作业视图只展示“获准完成的那次执行”的产物；未完成作业为空数组。
    const jobArtifacts =
      j.status === 'done'
        ? (
            this.db
              .prepare(
                `SELECT a.id FROM artifacts a
                 JOIN claims c ON c.id = a.claim_id
                 WHERE a.job_id=? AND c.status='done' ORDER BY a.name ASC`,
              )
              .all(id) as { id: string }[]
          ).map((r) => this.artifactDto(r.id))
        : [];
    return {
      id: j.id,
      seq: j.seq,
      title: j.title,
      status: j.status,
      createdAt: toIso(j.created_at) ?? new Date(j.created_at).toISOString(),
      dependencies,
      dependents,
      needed,
      effectivePriority: needed ? priorityOf(agg.max_pri) : null,
      ready: disp ? disp.ready === 1 : false,
      demandRequestCount: agg.n,
      activeClaim: active ? this.claimDto(active.id) : null,
      artifactSpecs: this.getSpecs(id),
      artifacts: jobArtifacts,
    };
  }

  private requestDto(id: string): RequestDto {
    const r = this.getRequestRowOr404(id);
    const target = this.db.prepare('SELECT status FROM jobs WHERE id=?').get(r.target_job_id) as {
      status: JobStatus;
    };
    const closure = this.closureIds(r.target_job_id);
    const nodes = closure.map((jobId) => {
      const j = this.db.prepare('SELECT id, title, status, seq FROM jobs WHERE id=?').get(jobId) as JobRow;
      const agg = this.db
        .prepare('SELECT COUNT(*) AS n, COALESCE(MAX(pri), 0) AS max_pri FROM demand WHERE job_id=?')
        .get(jobId) as { n: number; max_pri: number };
      const disp = this.db.prepare('SELECT ready FROM dispatch WHERE job_id=?').get(jobId) as { ready: number } | undefined;
      return {
        seq: j.seq,
        node: {
          id: j.id,
          title: j.title,
          status: j.status,
          priority: j.status === 'pending' && agg.n > 0 ? priorityOf(agg.max_pri) : null,
          ready: disp ? disp.ready === 1 : false,
        } satisfies ChainNode,
      };
    });
    // 登记顺序保证前置作业 seq 更小，按 seq 升序即“最底层前置 → 目标”。
    nodes.sort((a, b) => a.seq - b.seq);
    return {
      id: r.id,
      targetJobId: r.target_job_id,
      priority: r.priority,
      status: r.status,
      createdAt: toIso(r.created_at) ?? new Date(r.created_at).toISOString(),
      updatedAt: toIso(r.updated_at) ?? new Date(r.updated_at).toISOString(),
      targetStatus: target.status,
      chain: nodes.map((n) => n.node),
    };
  }

  private claimDto(id: string): ClaimDto {
    const c = this.db
      .prepare(
        `SELECT c.*, j.title AS job_title, d.pri AS dispatch_pri
         FROM claims c
         JOIN jobs j ON j.id = c.job_id
         LEFT JOIN dispatch d ON d.job_id = c.job_id
         WHERE c.id = ?`,
      )
      .get(id) as ClaimRow & { job_title: string; dispatch_pri: number | null };
    const now = nowMs();
    const claimArtifacts = (
      this.db.prepare('SELECT id FROM artifacts WHERE claim_id=? ORDER BY name ASC').all(id) as { id: string }[]
    ).map((r) => this.artifactDto(r.id));
    return {
      claimId: c.id,
      jobId: c.job_id,
      workerId: c.worker_id,
      status: c.status,
      createdAt: toIso(c.created_at) ?? new Date(c.created_at).toISOString(),
      expiresAt: toIso(c.expires_at) ?? new Date(c.expires_at).toISOString(),
      expiresAtEpochMs: c.expires_at,
      completedAt: toIso(c.completed_at),
      expired: c.status === 'active' && c.expires_at <= now,
      jobTitle: c.job_title,
      priority: c.dispatch_pri === null ? undefined : priorityOf(c.dispatch_pri),
      artifactSpecs: this.getSpecs(c.job_id),
      artifacts: claimArtifacts,
    };
  }
}

function placeholders(n: number): string {
  return Array.from({ length: n }, () => '?').join(',');
}

function clampInt(value: unknown, fallback: number, min: number, max: number): number {
  if (value === undefined || value === null || value === '') return fallback;
  const n = Number(value);
  if (!Number.isFinite(n)) return fallback;
  return Math.min(Math.max(Math.floor(n), min), max);
}
