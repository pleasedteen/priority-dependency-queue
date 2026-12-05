import { closeSync, fsyncSync, mkdirSync, openSync, readFileSync, renameSync, unlinkSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

/**
 * worker 本地恢复状态：每个 worker 身份对应【唯一一个】JSON 状态文件，
 * 只保存“当前一笔未决操作”（领取意图 / 已领取待完成 / 完成已提交待确认），
 * 每次状态迁移都用 临时文件 + fsync + rename 原子覆盖。
 *
 * 关键约束：空轮询不产生任何持久记录——领取前写的领取意图在拿到 null 响应后
 * 立即删除状态文件；因此持久记录数恒为 0 或 1，文件大小恒定在数百字节，
 * 绝不会随空轮询次数线性增长（也没有追加式 poll 日志/历史表）。
 */

/** 已发出领取请求、但尚未拿到（或未能确认）响应的领取意图；claimKey 是恢复凭证。 */
export interface ClaimIntentRecord {
  kind: 'claim-intent';
  claimKey: string;
  /** 发起该意图时申请的回执期限；幂等回放沿用，服务端不会据此重算期限。 */
  ttlMs: number;
  createdAtEpochMs: number;
}

/** 已拿到回执（或从服务端回放找回）的作业分配，含绝对期限与原回执 ID。 */
export interface AssignmentRecord {
  kind: 'assignment';
  claimKey: string;
  claimId: string;
  jobId: string;
  /** 领取时写入的绝对到期时间；恢复后必须逐毫秒沿用，不延长不重置。 */
  expiresAtEpochMs: number;
  /** claimed=已领待执行/待确认；complete-sent=完成确认已发出（结果可能丢失）。 */
  phase: 'claimed' | 'complete-sent';
  createdAtEpochMs: number;
  updatedAtEpochMs: number;
}

export type PendingRecord = ClaimIntentRecord | AssignmentRecord;

export interface WorkerStateFile {
  version: 1;
  workerId: string;
  updatedAtEpochMs: number;
  pending: PendingRecord | null;
}

/** 把 WORKER_ID 消毒为安全文件名片段（保留字母数字与 _.-）。 */
export function sanitizeWorkerId(id: string): string {
  const cleaned = id.replace(/[^A-Za-z0-9_.-]+/g, '_').slice(0, 120);
  return cleaned || 'worker';
}

export class WorkerStateStore {
  readonly file: string;
  private readonly tmpFile: string;

  constructor(
    private readonly stateDir: string,
    private readonly workerId: string,
  ) {
    mkdirSync(stateDir, { recursive: true });
    this.file = join(this.stateDir, `worker-state-${sanitizeWorkerId(workerId)}.json`);
    this.tmpFile = `${this.file}.tmp`;
  }

  /** 读取当前状态；文件不存在返回 null；内容损坏时按无记录处理（不阻塞 worker）。 */
  load(): WorkerStateFile | null {
    let raw: string;
    try {
      raw = readFileSync(this.file, 'utf8');
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') return null;
      throw err;
    }
    try {
      const doc = JSON.parse(raw) as WorkerStateFile;
      if (doc.version !== 1 || typeof doc.workerId !== 'string' || !doc.pending) return null;
      return doc;
    } catch (err) {
      console.error(`[worker-state] 状态文件损坏，按无未决记录处理: ${this.file}: ${(err as Error).message}`);
      return null;
    }
  }

  /** 原子覆盖写入唯一的当前未决记录。 */
  savePending(pending: PendingRecord): void {
    const doc: WorkerStateFile = {
      version: 1,
      workerId: this.workerId,
      updatedAtEpochMs: Date.now(),
      pending,
    };
    const text = JSON.stringify(doc);
    const fd = openSync(this.tmpFile, 'w');
    try {
      writeFileSync(fd, text);
      fsyncSync(fd);
    } finally {
      closeSync(fd);
    }
    renameSync(this.tmpFile, this.file);
  }

  /** 结果已终态（完成/过期/确认空队列）：删除唯一状态文件，不留历史。 */
  clear(): void {
    try {
      unlinkSync(this.file);
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err;
    }
    // 清理可能残留的临时文件（强杀恰好落在写入窗口时）。
    try {
      unlinkSync(this.tmpFile);
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err;
    }
  }
}
