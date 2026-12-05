import { createServer as createNodeHttpServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { Config } from './config.js';
import { ApiError, badRequest } from './errors.js';
import { FaultInjector, parseFaultKind, type FaultKind } from './faults.js';
import type { DispatchService } from './service.js';

interface RouteContext {
  params: Record<string, string>;
  query: URLSearchParams;
  body: unknown;
  service: DispatchService;
}

type Handler = (ctx: RouteContext) => unknown | Promise<unknown>;

interface Route {
  method: string;
  segments: string[];
  handler: Handler;
  /** 该路由成功提交后可注入的“响应丢失”故障类型（仅 FAULT_INJECTION 开启时生效）。 */
  fault?: FaultKind;
}

function json(res: ServerResponse, status: number, payload: unknown): void {
  const text = JSON.stringify(payload, null, 2);
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store',
  });
  res.end(text);
}

function errorPayload(err: unknown): { status: number; body: unknown } {
  if (err instanceof ApiError) {
    return {
      status: err.status,
      body: { error: { code: err.code, message: err.message, ...(err.details ? { details: err.details } : {}) } },
    };
  }
  if (err instanceof SyntaxError) {
    return { status: 400, body: { error: { code: 'invalid_json', message: `请求体不是合法 JSON: ${err.message}` } } };
  }
  const message = err instanceof Error ? err.message : String(err);
  return { status: 500, body: { error: { code: 'internal_error', message } } };
}

async function readJsonBody(req: IncomingMessage, maxBytes: number): Promise<unknown> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of req) {
    size += chunk.length;
    if (size > maxBytes) {
      throw new ApiError(413, 'body_too_large', `请求体超过上限 ${maxBytes} 字节`);
    }
    chunks.push(chunk as Buffer);
  }
  if (chunks.length === 0) return {};
  const text = Buffer.concat(chunks).toString('utf8');
  if (text.trim() === '') return {};
  return JSON.parse(text);
}

function compileRoutes(service: DispatchService, config: Config, faults: FaultInjector): Route[] {
  const routes: Route[] = [];
  const add = (method: string, pattern: string, handler: Handler, fault?: FaultKind) => {
    routes.push({ method, segments: pattern.split('/').filter(Boolean), handler, fault });
  };

  add('GET', '/api/health', () => service.health());
  add('GET', '/api/stats', () => service.stats());
  add('GET', '/api/debug/query-plan', ({ query }) => ({
    priority: query.get('priority') === 'normal' ? 'normal' : 'urgent',
    plan: service.queryPlan(query.get('priority') === 'normal' ? 'normal' : 'urgent'),
  }));

  // 响应丢失故障注入控制（仅 FAULT_INJECTION=1 的验证服务挂载）。
  if (config.faultInjection) {
    add('GET', '/api/debug/faults', () => faults.status(true));
    add('POST', '/api/debug/faults/reset', () => {
      faults.reset();
      return { reset: true, faults: faults.status(true) };
    });
    add('POST', '/api/debug/faults', ({ body }) => {
      const input = asRecord(body);
      const names: unknown[] = Array.isArray(input.arm)
        ? (input.arm as unknown[])
        : input.fault !== undefined
          ? [input.fault]
          : [];
      if (names.length === 0) throw badRequest('请求体需包含 arm: string[] 或 fault: string');
      const times = input.times;
      const armed: Record<string, number> = {};
      for (const name of names) {
        const kind = parseFaultKind(name);
        if (!kind) throw badRequest(`未知故障类型: ${String(name)}（支持 claim-next-drop / complete-drop）`);
        armed[kind] = faults.arm(kind, times ?? 1);
      }
      return { armed, faults: faults.status(true) };
    });
  }

  add('POST', '/api/jobs', ({ body }) => ({ job: service.registerJob(body) }));
  add('POST', '/api/jobs/batch', ({ body }) => service.registerJobsBatch(body));
  add('GET', '/api/jobs', ({ query }) => service.listJobs({
    status: query.get('status'), limit: query.get('limit'), offset: query.get('offset'),
  }));
  add('GET', '/api/jobs/:id', ({ params }) => ({ job: service.getJob(params.id) }));

  add('POST', '/api/requests', ({ body }) => ({ request: service.createRequest(body) }));
  add('POST', '/api/requests/batch', ({ body }) => service.createRequestsBatch(body));
  add('GET', '/api/requests', ({ query }) => service.listRequests({
    status: query.get('status'), priority: query.get('priority'),
    limit: query.get('limit'), offset: query.get('offset'),
  }));
  add('GET', '/api/requests/:id', ({ params }) => ({ request: service.getRequest(params.id) }));
  add('POST', '/api/requests/:id/priority', ({ params, body }) => ({
    request: service.setRequestPriority(params.id, (body as Record<string, unknown> | null)?.priority),
  }));
  add('POST', '/api/requests/:id/withdraw', ({ params }) => ({
    request: service.withdrawRequest(params.id),
  }));

  // 注意：/api/claims/by-key 是字面量段，必须排在 /api/claims/:id 之前。
  add('GET', '/api/claims/by-key', ({ query }) => ({
    claim: service.getClaimByKey(query.get('claimKey')),
  }));
  add('POST', '/api/claims/next', ({ body }) => {
    const result = service.claimNext(body);
    return { claim: result.claim, replayed: result.replayed };
  }, 'claim-next-drop');
  add('GET', '/api/claims', ({ query }) => service.listClaims({
    jobId: query.get('jobId'), status: query.get('status'), limit: query.get('limit'),
  }));
  add('GET', '/api/claims/:id', ({ params }) => ({ claim: service.getClaim(params.id) }));
  add('POST', '/api/claims/:id/complete', ({ params, body }) => ({
    claim: service.completeClaim(params.id, (body as Record<string, unknown> | null)?.workerId),
  }), 'complete-drop');

  return routes;
}

function asRecord(raw: unknown): Record<string, unknown> {
  if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) {
    throw badRequest('请求体必须是 JSON 对象');
  }
  return raw as Record<string, unknown>;
}

function matchRoute(routes: Route[], method: string, pathname: string): { route: Route; params: Record<string, string> } | null {
  const parts = pathname.split('/').filter(Boolean);
  for (const route of routes) {
    if (route.method !== method || route.segments.length !== parts.length) continue;
    const params: Record<string, string> = {};
    let ok = true;
    for (let i = 0; i < parts.length; i += 1) {
      const seg = route.segments[i];
      const actual = decodeURIComponent(parts[i]);
      if (seg.startsWith(':')) {
        params[seg.slice(1)] = actual;
      } else if (seg !== actual) {
        ok = false;
        break;
      }
    }
    if (ok) return { route, params };
  }
  return null;
}

export function createHttpServer(service: DispatchService, config: Config, faults: FaultInjector = new FaultInjector()) {
  const routes = compileRoutes(service, config, faults);
  return createNodeHttpServer((req, res) => {
    const url = new URL(req.url ?? '/', 'http://localhost');

    // 简单 CORS，方便本地 curl/浏览器联调。
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Methods', 'GET,POST,OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
    if (req.method === 'OPTIONS') {
      res.writeHead(204);
      res.end();
      return;
    }

    const matched = matchRoute(routes, req.method ?? 'GET', url.pathname);
    if (!matched) {
      json(res, 404, { error: { code: 'not_found', message: `未找到路由: ${req.method} ${url.pathname}` } });
      return;
    }

    (async () => {
      try {
        const needsBody = req.method === 'POST';
        const body = needsBody ? await readJsonBody(req, config.maxBodyBytes) : undefined;
        const result = await matched.route.handler({
          params: matched.params,
          query: url.searchParams,
          body,
          service,
        });

        // 故障注入点：业务处理（含 SQLite 提交）已完成，这里只丢 HTTP 响应。
        // 强制销毁 socket，客户端表现为连接重置/抓取失败，与真实“响应丢失”一致。
        if (config.faultInjection && matched.route.fault && faults.consume(matched.route.fault)) {
          console.log(
            `[fault] 已提交但丢弃响应: ${req.method} ${url.pathname}（类型=${matched.route.fault}）→ 强制断开连接`,
          );
          try {
            req.socket.destroy();
          } catch {
            /* ignore */
          }
          try {
            res.destroy();
          } catch {
            /* ignore */
          }
          return;
        }

        json(res, 200, result ?? { ok: true });
      } catch (err) {
        const { status, body: payload } = errorPayload(err);
        if (status === 500) {
          console.error('[http] 未处理错误:', err);
        }
        if (!res.headersSent) json(res, status, payload);
        else res.end();
      }
    })();
  });
}
