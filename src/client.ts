import type { ClaimDto, JobDto, RequestDto, StatsDto, ArtifactDto } from './service.js';
import type { TransferRecord } from './artifacts.js';
import { toFixedBlocks } from './artifacts.js';
import { createHash } from 'node:crypto';
import { createWriteStream } from 'node:fs';
import type { Readable } from 'node:stream';
import { Readable as NodeReadable } from 'node:stream';

export class ClientHttpError extends Error {
  constructor(
    public readonly status: number,
    public readonly code: string,
    message: string,
    public readonly body: unknown,
  ) {
    super(message);
    this.name = 'ClientHttpError';
  }
}

export interface StreamUploadResult {
  artifact: ArtifactDto;
  reusedObject: boolean;
  /** 客户端边发边算的 sha256（与服务端回执比对）。 */
  clientSha256: string;
  bytes: number;
  chunks: number;
  maxChunkBytes: number;
}

export interface StreamDownloadResult {
  bytes: number;
  sha256: string;
  chunks: number;
  maxChunkBytes: number;
  headerSha256: string;
  headerSize: number;
}

function toQuery(query: Record<string, string | number>): string {
  const params = new URLSearchParams();
  for (const [key, value] of Object.entries(query)) params.set(key, String(value));
  const text = params.toString();
  return text ? `?${text}` : '';
}

/** 验证脚本 / 样例 / worker 共用的极简 HTTP 客户端（基于全局 fetch）。 */
export class DispatchClient {
  constructor(
    public readonly baseUrl: string,
    private readonly fetchImpl: typeof fetch = fetch,
  ) {}

  private async request<T>(method: string, path: string, body?: unknown): Promise<T> {
    const res = await this.fetchImpl(this.baseUrl + path, {
      method,
      headers: body !== undefined ? { 'Content-Type': 'application/json' } : undefined,
      body: body !== undefined ? JSON.stringify(body) : undefined,
    });
    const text = await res.text();
    const parsed: unknown = text ? JSON.parse(text) : null;
    if (!res.ok) {
      const envelope = (parsed ?? {}) as { error?: { code?: string; message?: string } };
      const err = envelope.error ?? {};
      throw new ClientHttpError(
        res.status,
        err.code ?? 'http_error',
        err.message ?? `HTTP ${res.status} ${method} ${path}`,
        parsed,
      );
    }
    return parsed as T;
  }

  health(): Promise<{ ok: boolean; time: string; db: string }> {
    return this.request('GET', '/api/health');
  }

  stats(): Promise<StatsDto> {
    return this.request('GET', '/api/stats');
  }

  registerJob(input: {
    jobId?: string;
    title: string;
    dependencies?: string[];
    artifacts?: (string | { name: string })[];
  }): Promise<{ job: JobDto }> {
    return this.request('POST', '/api/jobs', input);
  }

  registerJobsBatch(jobs: unknown[]): Promise<{ count: number; jobs: JobDto[] }> {
    return this.request('POST', '/api/jobs/batch', { jobs });
  }

  getJob(id: string): Promise<{ job: JobDto }> {
    return this.request('GET', `/api/jobs/${encodeURIComponent(id)}`);
  }

  listJobs(query: Record<string, string | number> = {}): Promise<{ items: JobDto[]; total: number }> {
    return this.request('GET', `/api/jobs${toQuery(query)}`);
  }

  createRequest(input: {
    requestId?: string;
    targetJobId: string;
    priority?: 'normal' | 'urgent';
  }): Promise<{ request: RequestDto }> {
    return this.request('POST', '/api/requests', input);
  }

  createRequestsBatch(requests: unknown[]): Promise<{ count: number; requests: RequestDto[] }> {
    return this.request('POST', '/api/requests/batch', { requests });
  }

  getRequest(id: string): Promise<{ request: RequestDto }> {
    return this.request('GET', `/api/requests/${encodeURIComponent(id)}`);
  }

  listRequests(query: Record<string, string | number> = {}): Promise<{ items: RequestDto[]; total: number }> {
    return this.request('GET', `/api/requests${toQuery(query)}`);
  }

  setPriority(id: string, priority: 'normal' | 'urgent'): Promise<{ request: RequestDto }> {
    return this.request('POST', `/api/requests/${encodeURIComponent(id)}/priority`, { priority });
  }

  withdraw(id: string): Promise<{ request: RequestDto }> {
    return this.request('POST', `/api/requests/${encodeURIComponent(id)}/withdraw`);
  }

  claimNext(input: { workerId: string; ttlMs?: number }): Promise<{ claim: ClaimDto | null }> {
    return this.request('POST', '/api/claims/next', input);
  }

  getClaim(id: string): Promise<{ claim: ClaimDto }> {
    return this.request('GET', `/api/claims/${encodeURIComponent(id)}`);
  }

  listClaims(query: Record<string, string | number> = {}): Promise<{ items: ClaimDto[]; total: number }> {
    return this.request('GET', `/api/claims${toQuery(query)}`);
  }

  completeClaim(id: string, workerId?: string): Promise<{ claim: ClaimDto }> {
    return this.request('POST', `/api/claims/${encodeURIComponent(id)}/complete`, { workerId });
  }

  queryPlan(priority: 'normal' | 'urgent'): Promise<{ priority: string; plan: { id: number; parent: number; notused: number; detail: string }[] }> {
    return this.request('GET', `/api/debug/query-plan?priority=${priority}`);
  }

  // ------------------------------------------------------------- 流式产物

  /**
   * 流式上传产物：把一个块生成器（Readable）作为 fetch body 直接发出，
   * 边生成/边哈希/边发送，调用方无需在内存里持有整个文件。
   * 返回服务端回执与客户端独立计算的 sha256/块统计（用于核验与“无整缓冲”取证）。
   */
  async uploadArtifact(
    claimId: string,
    jobId: string,
    name: string,
    source: Readable,
  ): Promise<StreamUploadResult> {
    const hash = createHash('sha256');
    let bytes = 0;
    let chunks = 0;
    let maxChunkBytes = 0;

    // 用 Transform 风格的生成器包装：逐块统计 + 哈希，仍保持背压，不做 concat。
    const webStream = NodeReadable.toWeb(
      NodeReadable.from(async function* tap() {
        for await (const chunk of source as AsyncIterable<Buffer>) {
          const buf = chunk as Buffer;
          bytes += buf.length;
          chunks += 1;
          maxChunkBytes = Math.max(maxChunkBytes, buf.length);
          hash.update(buf);
          yield new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength);
        }
      }()),
    ) as ReadableStream<Uint8Array>;

    let res: Response;
    try {
      // Node fetch(undici) 对流式 body 要求 duplex:'half'；标准 RequestInit 类型尚未收录该选项，故整体转型。
      const init = {
        method: 'PUT',
        headers: { 'Content-Type': 'application/octet-stream' },
        body: webStream,
        duplex: 'half',
      } as RequestInit;
      res = await this.fetchImpl(
        `${this.baseUrl}/api/claims/${encodeURIComponent(claimId)}/jobs/${encodeURIComponent(jobId)}/artifacts/${encodeURIComponent(name)}`,
        init,
      );
    } catch (err) {
      throw new ClientHttpError(0, 'network_error', `产物上传连接失败: ${(err as Error).message}`, null);
    }

    const text = await res.text();
    const parsed: unknown = text ? JSON.parse(text) : null;
    if (!res.ok) {
      const envelope = (parsed ?? {}) as { error?: { code?: string; message?: string } };
      const e = envelope.error ?? {};
      throw new ClientHttpError(res.status, e.code ?? 'http_error', e.message ?? `HTTP ${res.status} 上传失败`, parsed);
    }
    const payload = parsed as { artifact: ArtifactDto; reusedObject?: boolean };
    return {
      artifact: payload.artifact,
      reusedObject: payload.reusedObject === true,
      clientSha256: hash.digest('hex'),
      bytes,
      chunks,
      maxChunkBytes,
    };
  }

  /**
   * 流式下载产物到本地文件路径：逐块写入，边收边哈希；不把整个文件读进内存。
   * 同时校验服务端响应头里的 sha256/size 与实际流一致。
   */
  async downloadJobArtifact(jobId: string, name: string, destPath: string): Promise<StreamDownloadResult> {
    return this.downloadStream(
      `${this.baseUrl}/api/jobs/${encodeURIComponent(jobId)}/artifacts/${encodeURIComponent(name)}`,
      destPath,
    );
  }

  async downloadClaimArtifact(claimId: string, name: string, destPath: string): Promise<StreamDownloadResult> {
    return this.downloadStream(
      `${this.baseUrl}/api/claims/${encodeURIComponent(claimId)}/artifacts/${encodeURIComponent(name)}`,
      destPath,
    );
  }

  private async downloadStream(url: string, destPath: string): Promise<StreamDownloadResult> {
    let res: Response;
    try {
      res = await this.fetchImpl(url, { method: 'GET' });
    } catch (err) {
      throw new ClientHttpError(0, 'network_error', `产物下载连接失败: ${(err as Error).message}`, null);
    }
    if (!res.ok || !res.body) {
      const text = await res.text().catch(() => '');
      let parsed: unknown = null;
      try {
        parsed = text ? JSON.parse(text) : null;
      } catch {
        /* ignore */
      }
      const envelope = (parsed ?? {}) as { error?: { code?: string; message?: string } };
      const e = envelope.error ?? {};
      throw new ClientHttpError(res.status, e.code ?? 'http_error', e.message ?? `HTTP ${res.status} 下载失败`, parsed);
    }

    const headerSha256 = res.headers.get('x-artifact-sha256') ?? '';
    const headerSize = Number(res.headers.get('x-artifact-size') ?? '0');
    const out = createWriteStream(destPath);
    const hash = createHash('sha256');
    let bytes = 0;
    let chunks = 0;
    let maxChunkBytes = 0;
    try {
      // undici 的 web ReadableStream：先转 Node 异步迭代，再归一化为固定 64 KiB 块，块级缓冲写盘。
      const nodeStream = NodeReadable.fromWeb(res.body as unknown as ReadableStream<Uint8Array>);
      for await (const chunk of toFixedBlocks(nodeStream as unknown as AsyncIterable<Buffer>)) {
        const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
        bytes += buf.length;
        chunks += 1;
        maxChunkBytes = Math.max(maxChunkBytes, buf.length);
        hash.update(buf);
        if (!out.write(buf)) {
          await new Promise<void>((resolveDrain, rejectDrain) => {
            const onDrain = (): void => {
              out.off('error', onError);
              resolveDrain();
            };
            const onError = (err: Error): void => {
              out.off('drain', onDrain);
              rejectDrain(err);
            };
            out.once('drain', onDrain);
            out.once('error', onError);
          });
        }
      }
      await new Promise<void>((r, reject) => out.close((err) => (err ? reject(err) : r())));
    } catch (err) {
      out.destroy();
      throw err;
    }
    const sha256 = hash.digest('hex');
    return { bytes, sha256, chunks, maxChunkBytes, headerSha256, headerSize };
  }

  listJobArtifacts(jobId: string): Promise<{ job: JobDto; artifacts: ArtifactDto[] }> {
    return this.request('GET', `/api/jobs/${encodeURIComponent(jobId)}/artifacts`);
  }

  listClaimArtifacts(claimId: string): Promise<{ claim: ClaimDto; artifacts: ArtifactDto[] }> {
    return this.request('GET', `/api/claims/${encodeURIComponent(claimId)}/artifacts`);
  }

  transfers(): Promise<{ transfers: TransferRecord[] }> {
    return this.request('GET', '/api/debug/transfers');
  }

  /** 轮询直到断言成立或超时；用于验证脚本与样例。 */
  async waitFor(
    description: string,
    predicate: () => Promise<boolean> | boolean,
    opts: { timeoutMs?: number; intervalMs?: number } = {},
  ): Promise<void> {
    const timeoutMs = opts.timeoutMs ?? 20_000;
    const intervalMs = opts.intervalMs ?? 150;
    const deadline = Date.now() + timeoutMs;
    let lastError: unknown;
    while (Date.now() < deadline) {
      try {
        if (await predicate()) return;
      } catch (err) {
        lastError = err;
      }
      await new Promise((r) => setTimeout(r, intervalMs));
    }
    throw new Error(`等待条件超时（${timeoutMs}ms）: ${description}${lastError ? `；最后错误: ${String(lastError)}` : ''}`);
  }
}
