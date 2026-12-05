import { createServer as createNodeHttpServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { Config } from './config.js';
import { ApiError } from './errors.js';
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

function compileRoutes(service: DispatchService): Route[] {
  const routes: Route[] = [];
  const add = (method: string, pattern: string, handler: Handler) => {
    routes.push({ method, segments: pattern.split('/').filter(Boolean), handler });
  };

  add('GET', '/api/health', () => service.health());
  add('GET', '/api/stats', () => service.stats());
  add('GET', '/api/debug/query-plan', ({ query }) => ({
    priority: query.get('priority') === 'normal' ? 'normal' : 'urgent',
    plan: service.queryPlan(query.get('priority') === 'normal' ? 'normal' : 'urgent'),
  }));
  // 调试用：异步持有写锁 ms 毫秒（验证多实例下“持锁期间读可用、写等待后继续”）。
  add('POST', '/api/debug/hold-lock', ({ body }) =>
    service.holdWriteLock((body as Record<string, unknown> | null)?.ms),
  );

  add('POST', '/api/jobs', async ({ body }) => ({ job: await service.registerJob(body) }));
  add('POST', '/api/jobs/batch', ({ body }) => service.registerJobsBatch(body));
  add('GET', '/api/jobs', ({ query }) => service.listJobs({
    status: query.get('status'), limit: query.get('limit'), offset: query.get('offset'),
  }));
  add('GET', '/api/jobs/:id', ({ params }) => ({ job: service.getJob(params.id) }));

  add('POST', '/api/requests', async ({ body }) => ({ request: await service.createRequest(body) }));
  add('POST', '/api/requests/batch', ({ body }) => service.createRequestsBatch(body));
  add('GET', '/api/requests', ({ query }) => service.listRequests({
    status: query.get('status'), priority: query.get('priority'),
    limit: query.get('limit'), offset: query.get('offset'),
  }));
  add('GET', '/api/requests/:id', ({ params }) => ({ request: service.getRequest(params.id) }));
  add('POST', '/api/requests/:id/priority', async ({ params, body }) => ({
    request: await service.setRequestPriority(params.id, (body as Record<string, unknown> | null)?.priority),
  }));
  add('POST', '/api/requests/:id/withdraw', async ({ params }) => ({
    request: await service.withdrawRequest(params.id),
  }));

  add('POST', '/api/claims/next', async ({ body }) => ({ claim: await service.claimNext(body) }));
  add('GET', '/api/claims', ({ query }) => service.listClaims({
    jobId: query.get('jobId'), status: query.get('status'), limit: query.get('limit'),
  }));
  add('GET', '/api/claims/:id', ({ params }) => ({ claim: service.getClaim(params.id) }));
  add('POST', '/api/claims/:id/complete', async ({ params, body }) => ({
    claim: await service.completeClaim(params.id, (body as Record<string, unknown> | null)?.workerId),
  }));

  return routes;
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

export function createHttpServer(service: DispatchService, config: Config) {
  const routes = compileRoutes(service);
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
