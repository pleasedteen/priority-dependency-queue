import type { ClaimDto, JobDto, RequestDto, StatsDto } from './service.js';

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

  registerJob(input: { jobId?: string; title: string; dependencies?: string[] }): Promise<{ job: JobDto }> {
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

  claimNext(input: {
    workerId: string;
    ttlMs?: number;
    /** 领取意图幂等键：响应丢失后用同一 key 重试，服务端回放原回执。 */
    claimKey?: string;
  }): Promise<{ claim: ClaimDto | null; replayed?: boolean }> {
    return this.request('POST', '/api/claims/next', input);
  }

  getClaimByKey(claimKey: string): Promise<{ claim: ClaimDto | null }> {
    return this.request('GET', `/api/claims/by-key?claimKey=${encodeURIComponent(claimKey)}`);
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

  // ---------------------------------------------------------- 故障注入（验证用）

  faultsStatus(): Promise<{ enabled: boolean; armed: Record<'claim-next-drop' | 'complete-drop', number> }> {
    return this.request('GET', '/api/debug/faults');
  }

  faultsArm(spec: { arm?: string[]; fault?: string; times?: number }): Promise<{
    armed: Record<string, number>;
    faults: { enabled: boolean; armed: Record<string, number> };
  }> {
    return this.request('POST', '/api/debug/faults', spec);
  }

  faultsReset(): Promise<{ reset: boolean; faults: unknown }> {
    return this.request('POST', '/api/debug/faults/reset');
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
