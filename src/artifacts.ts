import {
  createReadStream,
  createWriteStream,
  type ReadStream,
  type WriteStream,
} from 'node:fs';
import { mkdir, rename, rm, readdir, stat } from 'node:fs/promises';
import { createHash, type Hash } from 'node:crypto';
import { dirname, join, resolve } from 'node:path';
import type { IncomingMessage } from 'node:http';
import { newId } from './util.js';

/** 背压等待：drain 与 error/close 二选一先触发，并保证监听器都被移除（无监听器泄漏/无悬挂等待）。 */
interface Drainable {
  once(ev: 'drain', cb: () => void): unknown;
  once(ev: 'error', cb: (err: Error) => void): unknown;
  once(ev: 'close', cb: () => void): unknown;
  off(ev: 'drain', cb: () => void): unknown;
  off(ev: 'error', cb: (err: Error) => void): unknown;
  off(ev: 'close', cb: () => void): unknown;
}
function onceDrain(writable: Drainable): Promise<void> {
  return new Promise<void>((resolveDrain, rejectDrain) => {
    const cleanup = (): void => {
      writable.off('drain', onDrain);
      writable.off('error', onError);
      writable.off('close', onClose);
    };
    const onDrain = (): void => {
      cleanup();
      resolveDrain();
    };
    const onError = (err: Error): void => {
      cleanup();
      rejectDrain(err);
    };
    const onClose = (): void => {
      cleanup();
      rejectDrain(new Error('stream_closed: 底层流在背压等待期间被关闭'));
    };
    writable.once('drain', onDrain);
    writable.once('error', onError);
    writable.once('close', onClose);
  });
}

/** 固定块大小：所有产物读写都切成 64 KiB 块，内存占用与文件大小无关。 */
export const STREAM_BLOCK = 64 * 1024;

/**
 * 把任意可读流归一化为固定 64 KiB 块（末块可更短）。
 * Node 的 for-await 在背压下可能把底层多个小块合并成大于 highWaterMark 的缓冲，
 * 这里显式按固定尺寸切片，保证写入/统计到的单块永不超过 64 KiB。
 */
async function* fixedBlocks(input: AsyncIterable<Buffer>): AsyncGenerator<Buffer> {
  let carry: Buffer = Buffer.alloc(0);
  for await (const chunk of input) {
    carry = carry.length === 0 ? (chunk as Buffer) : Buffer.concat([carry, chunk as Buffer]);
    while (carry.length >= STREAM_BLOCK) {
      yield carry.subarray(0, STREAM_BLOCK);
      carry = carry.subarray(STREAM_BLOCK);
    }
  }
  if (carry.length > 0) yield carry;
}

/** 对外暴露的固定块归一化（客户端下载侧同样用它保证写盘单块不超过 64 KiB）。 */
export function toFixedBlocks(input: AsyncIterable<Buffer>): AsyncGenerator<Buffer> {
  return fixedBlocks(input);
}

/** 一次流式传输的观测记录（用于证明两端均按块流动、未整文件缓冲）。 */
export interface TransferRecord {
  id: string;
  kind: 'upload' | 'download';
  jobId: string;
  name: string;
  bytes: number;
  chunks: number;
  maxChunkBytes: number;
  sha256: string;
  startedAt: string;
  finishedAt: string;
}

interface TransferStat {
  bytes: number;
  chunks: number;
  maxChunkBytes: number;
}

/**
 * 进程内流式传输观测台：每次上传/下载记录块数与最大单块大小。
 * 验证脚本据此断言“64 MiB 文件由成百上千个小块流过，单块峰值远小于文件大小”，
 * 即服务端任何时刻都只持有块级缓冲，没有整文件驻留内存。
 */
export class TransferMonitor {
  private readonly records: TransferRecord[] = [];

  record(rec: TransferRecord): void {
    this.records.push(rec);
    if (this.records.length > 200) this.records.shift();
  }

  recent(limit = 50): TransferRecord[] {
    return this.records.slice(-limit);
  }

  summary(): {
    total: number;
    uploads: number;
    downloads: number;
    maxFileBytes: number;
    maxChunkBytesEver: number;
  } {
    let uploads = 0;
    let downloads = 0;
    let maxFileBytes = 0;
    let maxChunkBytesEver = 0;
    for (const r of this.records) {
      if (r.kind === 'upload') uploads += 1;
      else downloads += 1;
      maxFileBytes = Math.max(maxFileBytes, r.bytes);
      maxChunkBytesEver = Math.max(maxChunkBytesEver, r.maxChunkBytes);
    }
    return { total: this.records.length, uploads, downloads, maxFileBytes, maxChunkBytesEver };
  }
}

/**
 * 产物文件存储：
 * - tmp/<claimId>__<随机>.part  上传中段文件，上传中断即删除、绝不可被下载/确认；
 * - objects/<sha256 前2位>/<sha256>  内容寻址的最终文件，同内容只占一份磁盘空间，
 *   先写临时文件再原子 rename，进程被 SIGKILL 后已确认文件保持完整；
 * - 所有读写都是 node:fs 流式接口，调用方逐块 pipe，本层不提供任何整文件 readFile。
 */
export class ArtifactStore {
  readonly tmpDir: string;
  readonly objectsDir: string;
  readonly monitor = new TransferMonitor();

  constructor(baseDir: string) {
    this.tmpDir = resolve(baseDir, 'tmp');
    this.objectsDir = resolve(baseDir, 'objects');
  }

  async init(): Promise<{ removedTmpFiles: number }> {
    await mkdir(this.tmpDir, { recursive: true });
    await mkdir(this.objectsDir, { recursive: true });
    // 启动恢复：清理上轮进程残留的上传中段文件（它们从未确认，不属于任何作业）。
    let removedTmpFiles = 0;
    const leftovers = await readdir(this.tmpDir).catch(() => [] as string[]);
    await Promise.all(
      leftovers
        .filter((f) => f.endsWith('.part'))
        .map(async (f) => {
          await rm(join(this.tmpDir, f), { force: true });
          removedTmpFiles += 1;
        }),
    );
    return { removedTmpFiles };
  }

  private tmpPath(claimId: string): string {
    return join(this.tmpDir, `${claimId}__${newId('part')}.part`);
  }

  objectPath(contentKey: string): string {
    return join(this.objectsDir, contentKey.slice(0, 2), contentKey);
  }

  /**
   * 把 HTTP 请求流逐块吸入临时文件，边写边算 sha256 并累计大小。
   * 不做整文件缓冲：内存中同时只存在当前 chunk 与哈希状态。
   * 返回大小与摘要；超过 maxBytes 立即抛错并由调用方清理临时文件。
   */
  async sinkRequest(
    req: IncomingMessage,
    claimId: string,
    jobId: string,
    name: string,
    maxBytes: number,
  ): Promise<{ tmpFile: string; sizeBytes: number; sha256: string; stat: TransferStat }> {
    const tmpFile = this.tmpPath(claimId);
    await mkdir(dirname(tmpFile), { recursive: true });
    const out: WriteStream = createWriteStream(tmpFile);
    const hash: Hash = createHash('sha256');
    const stat: TransferStat = { bytes: 0, chunks: 0, maxChunkBytes: 0 };
    const startedAt = new Date().toISOString();

    try {
      for await (const chunk of fixedBlocks(req as AsyncIterable<Buffer>)) {
        const buf = chunk;
        stat.bytes += buf.length;
        stat.chunks += 1;
        stat.maxChunkBytes = Math.max(stat.maxChunkBytes, buf.length);
        if (stat.bytes > maxBytes) {
          const err = new Error(`artifact_too_large: 产物超过单文件上限 ${maxBytes} 字节`);
          (err as Error & { code?: string }).code = 'artifact_too_large';
          throw err;
        }
        hash.update(buf);
        // 背压：写缓冲满时等待 drain。仅在需要时注册一次监听器，避免 EventEmitter 监听器堆积。
        if (!out.write(buf)) {
          await onceDrain(out);
        }
      }
      await new Promise<void>((r, reject) => {
        out.close((err) => (err ? reject(err) : r()));
      });
    } catch (err) {
      out.destroy();
      await rm(tmpFile, { force: true });
      throw err;
    }

    const sha256 = hash.digest('hex');
    this.monitor.record({
      id: newId('xfer'),
      kind: 'upload',
      jobId,
      name,
      bytes: stat.bytes,
      chunks: stat.chunks,
      maxChunkBytes: stat.maxChunkBytes,
      sha256,
      startedAt,
      finishedAt: new Date().toISOString(),
    });
    return { tmpFile, sizeBytes: stat.bytes, sha256, stat };
  }

  /**
   * 把上传完成的临时文件原子发布到内容寻址对象库。
   * 相同内容（同 sha256）已存在时直接复用对象并删除临时文件。
   */
  async commit(tmpFile: string, sha256: string): Promise<{ contentKey: string; objectPath: string; reused: boolean }> {
    const target = this.objectPath(sha256);
    await mkdir(dirname(target), { recursive: true });
    const exists = await stat(target)
      .then(() => true)
      .catch(() => false);
    if (exists) {
      await rm(tmpFile, { force: true });
      return { contentKey: sha256, objectPath: target, reused: true };
    }
    await rename(tmpFile, target);
    return { contentKey: sha256, objectPath: target, reused: false };
  }

  async discardTmp(tmpFile: string): Promise<void> {
    await rm(tmpFile, { force: true });
  }

  /** 打开对象文件的只读流（下载用）；调用方负责逐块 pipe 给响应。 */
  openObject(contentKey: string): ReadStream {
    return createReadStream(this.objectPath(contentKey), { highWaterMark: 64 * 1024 });
  }

  /**
   * 把对象文件逐块压入 HTTP 响应，边读边复核 sha256。
   * 同样是块级流动：不 readFile、不 concat，内存占用与文件大小无关。
   */
  async pipeObject(
    contentKey: string,
    res: import('node:http').ServerResponse,
    expectedSize: number,
    expectedSha256: string,
    jobId: string,
    name: string,
  ): Promise<TransferStat> {
    const input = this.openObject(contentKey);
    const hash: Hash = createHash('sha256');
    const stat: TransferStat = { bytes: 0, chunks: 0, maxChunkBytes: 0 };
    const startedAt = new Date().toISOString();
    try {
      for await (const chunk of fixedBlocks(input as AsyncIterable<Buffer>)) {
        const buf = chunk;
        stat.bytes += buf.length;
        stat.chunks += 1;
        stat.maxChunkBytes = Math.max(stat.maxChunkBytes, buf.length);
        hash.update(buf);
        if (!res.write(buf)) {
          await onceDrain(res);
        }
      }
    } finally {
      input.destroy();
    }
    await new Promise<void>((r, reject) => res.end((err?: Error | null) => (err ? reject(err) : r())));
    const sha256 = hash.digest('hex');
    if (sha256 !== expectedSha256) {
      throw new Error(`artifact_checksum_mismatch: 期望 ${expectedSha256} 实得 ${sha256}`);
    }
    if (stat.bytes !== expectedSize) {
      throw new Error(`artifact_size_mismatch: 期望 ${expectedSize} 实得 ${stat.bytes}`);
    }
    this.monitor.record({
      id: newId('xfer'),
      kind: 'download',
      jobId,
      name,
      bytes: stat.bytes,
      chunks: stat.chunks,
      maxChunkBytes: stat.maxChunkBytes,
      sha256,
      startedAt,
      finishedAt: new Date().toISOString(),
    });
    return stat;
  }

  /** 删除对象文件，但仅当没有任何 artifacts 行再引用该 contentKey 时（由服务层先判定）。 */
  async unlinkObjectIfUnreferenced(contentKey: string, stillReferenced: boolean): Promise<void> {
    if (stillReferenced) return;
    await rm(this.objectPath(contentKey), { force: true });
  }
}
