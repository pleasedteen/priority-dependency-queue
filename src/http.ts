import { createServer as createNodeHttpServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { Config } from './config.js';
import { ApiError } from './errors.js';
import type { DispatchService } from './service.js';
import type { ArtifactStore } from './artifacts.js';

interface RouteContext {
  params: Record<string, string>;
  query: URLSearchParams;
  body: unknown;
  service: DispatchService;
}

type Handler = (ctx: RouteContext) => unknown | Promise<unknown>;
type StreamHandler = (ctx: StreamRouteContext) => Promise<void>;

interface Route {
  method: string;
  segments: string[];
  handler: Handler;
}

interface StreamRoute {
  method: string;
  segments: string[];
  handler: StreamHandler;
}

interface StreamRouteContext {
  params: Record<string, string>;
  query: URLSearchParams;
  req: IncomingMessage;
  res: ServerResponse;
  service: DispatchService;
  store: ArtifactStore;
  config: Config;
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
  // 存储层用 error.code 标记的超大产物，映射为 413。
  if ((err as { code?: string } | null)?.code === 'artifact_too_large') {
    return { status: 413, body: { error: { code: 'artifact_too_large', message } } };
  }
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

// ---------------------------------------------------------------- 流式产物路由

/**
 * 流式上传：PUT /api/claims/:claimId/jobs/:jobId/artifacts/:name
 * 请求体即文件原始字节（任意 Content-Type）。服务端逐块吸入临时文件，
 * 边写边算 sha256；上传中断（连接 abort / req.complete=false）只删临时文件，
 * 数据库不写任何产物行，作业保持未完成。
 */
async function uploadArtifact(ctx: StreamRouteContext): Promise<void> {
  const { req, res, service, store, config, params } = ctx;
  const claimId = decodeURIComponent(params.claimId);
  const jobId = decodeURIComponent(params.jobId);
  const name = decodeURIComponent(params.name);

  // 先快速拒绝声明的 Content-Length 已超限（避免白吸一遍流量）。
  const declaredLen = req.headers['content-length'];
  if (declaredLen !== undefined && Number(declaredLen) > config.maxArtifactBytes) {
    throw new ApiError(413, 'artifact_too_large', `产物超过单文件上限 ${config.maxArtifactBytes} 字节`);
  }

  // 权限/状态/规格校验（事务）：过期回执、未声明产物名在这里被拒。
  const precheck = service.beginArtifactUpload(claimId, jobId, name);

  let aborted = false;
  const onAbort = (): void => {
    aborted = true;
  };
  req.on('aborted', onAbort);

  let tmpFile = '';
  try {
    const sunk = await store.sinkRequest(req, claimId, jobId, name, precheck.maxBytes);
    tmpFile = sunk.tmpFile;
    // 关键：连接提前断开时 IncomingMessage.complete=false，绝不能把截断文件当产物提交。
    if (aborted || req.complete === false) {
      await store.discardTmp(tmpFile);
      throw new ApiError(400, 'upload_interrupted', '上传中断：请求体未完整接收，本次上传已丢弃，作业保持未完成', {
        claimId,
        jobId,
        name,
        receivedBytes: sunk.sizeBytes,
      });
    }

    const committed = await store.commit(sunk.tmpFile, sunk.sha256);
    tmpFile = ''; // 已被 rename/复用删除
    let result;
    try {
      result = service.commitArtifactUpload({
        claimId,
        jobId,
        name,
        sizeBytes: sunk.sizeBytes,
        sha256: sunk.sha256,
        contentKey: committed.contentKey,
      });
    } catch (err) {
      // 登记被拒（典型：落盘期间回执到期被接手）：新对象无人引用，立即清理。
      if (!committed.reused) await store.unlinkObjectIfUnreferenced(committed.contentKey, false).catch(() => undefined);
      throw err;
    }
    // 覆盖上传：旧对象若已无引用，提交后删除。
    await Promise.all(
      result.replacedContentKeys.map((key) => store.unlinkObjectIfUnreferenced(key, false).catch(() => undefined)),
    );
    json(res, 200, { artifact: result.artifact, reusedObject: committed.reused });
  } catch (err) {
    if (tmpFile) await store.discardTmp(tmpFile).catch(() => undefined);
    throw err;
  } finally {
    req.off('aborted', onAbort);
  }
}

/** 流式下载：逐块 pipe 对象文件到响应，边发边复核 sha256，不整文件缓冲。 */
async function downloadArtifact(
  ctx: StreamRouteContext,
  locator: () => { contentKey: string; sizeBytes: number; sha256: string; name: string; jobId: string },
): Promise<void> {
  const { res, store } = ctx;
  const meta = locator();
  res.writeHead(200, {
    'Content-Type': 'application/octet-stream',
    'Content-Length': meta.sizeBytes,
    'Content-Disposition': `attachment; filename="${meta.name.replace(/[^A-Za-z0-9._-]/g, '_')}"`,
    'X-Artifact-Sha256': meta.sha256,
    'X-Artifact-Size': String(meta.sizeBytes),
    'Cache-Control': 'no-store',
  });
  await store.pipeObject(meta.contentKey, res, meta.sizeBytes, meta.sha256, meta.jobId, meta.name);
}

function compileStreamRoutes(): StreamRoute[] {
  const routes: StreamRoute[] = [];
  const add = (method: string, pattern: string, handler: StreamHandler): void => {
    routes.push({ method, segments: pattern.split('/').filter(Boolean), handler });
  };

  add('PUT', '/api/claims/:claimId/jobs/:jobId/artifacts/:name', uploadArtifact);

  add('GET', '/api/jobs/:jobId/artifacts/:name', (ctx) =>
    downloadArtifact(ctx, () => {
      const a = ctx.service.getJobArtifactForDownload(
        decodeURIComponent(ctx.params.jobId),
        decodeURIComponent(ctx.params.name),
      );
      return { contentKey: a.content_key, sizeBytes: a.size_bytes, sha256: a.sha256, name: a.name, jobId: a.job_id };
    }),
  );

  add('GET', '/api/claims/:claimId/artifacts/:name', (ctx) =>
    downloadArtifact(ctx, () => {
      const a = ctx.service.getClaimArtifactForDownload(
        decodeURIComponent(ctx.params.claimId),
        decodeURIComponent(ctx.params.name),
      );
      return { contentKey: a.content_key, sizeBytes: a.size_bytes, sha256: a.sha256, name: a.name, jobId: a.job_id };
    }),
  );

  return routes;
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
  add('GET', '/api/debug/transfers', () => ({ transfers: service.transferMonitor() }));

  add('POST', '/api/jobs', ({ body }) => ({ job: service.registerJob(body) }));
  add('POST', '/api/jobs/batch', ({ body }) => service.registerJobsBatch(body));
  add('GET', '/api/jobs', ({ query }) => service.listJobs({
    status: query.get('status'), limit: query.get('limit'), offset: query.get('offset'),
  }));
  add('GET', '/api/jobs/:id', ({ params }) => ({ job: service.getJob(params.id) }));
  add('GET', '/api/jobs/:id/artifacts', ({ params }) => service.listJobArtifacts(params.id));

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

  add('POST', '/api/claims/next', ({ body }) => ({ claim: service.claimNext(body) }));
  add('GET', '/api/claims', ({ query }) => service.listClaims({
    jobId: query.get('jobId'), status: query.get('status'), limit: query.get('limit'),
  }));
  add('GET', '/api/claims/:id', ({ params }) => ({ claim: service.getClaim(params.id) }));
  add('GET', '/api/claims/:id/artifacts', ({ params }) => service.listClaimArtifacts(params.id));
  add('POST', '/api/claims/:id/complete', ({ params, body }) => ({
    claim: service.completeClaim(params.id, (body as Record<string, unknown> | null)?.workerId),
  }));

  return routes;
}

function matchSegments(segments: string[], parts: string[]): Record<string, string> | null {
  if (segments.length !== parts.length) return null;
  const params: Record<string, string> = {};
  for (let i = 0; i < parts.length; i += 1) {
    const seg = segments[i];
    const actual = parts[i];
    if (seg.startsWith(':')) {
      params[seg.slice(1)] = actual;
    } else if (seg !== actual) {
      return null;
    }
  }
  return params;
}

export function createHttpServer(service: DispatchService, config: Config, store: ArtifactStore) {
  const routes = compileRoutes(service);
  const streamRoutes = compileStreamRoutes();
  return createNodeHttpServer((req, res) => {
    const url = new URL(req.url ?? '/', 'http://localhost');

    // 简单 CORS，方便本地 curl/浏览器联调（产物上传使用 PUT）。
    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Methods', 'GET,POST,PUT,OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
    res.setHeader('Access-Control-Expose-Headers', 'X-Artifact-Sha256,X-Artifact-Size,Content-Disposition');
    if (req.method === 'OPTIONS') {
      res.writeHead(204);
      res.end();
      return;
    }

    const method = req.method ?? 'GET';
    const parts = url.pathname.split('/').filter(Boolean);

    // 1) 流式路由优先匹配（这些路由自行消费原始字节流，绝不走 JSON 缓冲）。
    for (const route of streamRoutes) {
      if (route.method !== method) continue;
      const params = matchSegments(route.segments, parts);
      if (!params) continue;
      void route
        .handler({ params, query: url.searchParams, req, res, service, store, config })
        .catch((err: unknown) => {
          if (res.headersSent) {
            // 头已发出（下载中途失败）：只能截断连接，让客户端按 Content-Length/校验和发现不一致。
            res.destroy(err instanceof Error ? err : undefined);
            return;
          }
          const { status, body: payload } = errorPayload(err);
          if (status === 500) console.error('[http] 流式路由未处理错误:', err);
          json(res, status, payload);
        });
      return;
    }

    // 2) 普通 JSON 路由。
    let matched: { route: Route; params: Record<string, string> } | null = null;
    for (const route of routes) {
      if (route.method !== method) continue;
      const params = matchSegments(route.segments, parts);
      if (params) {
        matched = { route, params };
        break;
      }
    }
    if (!matched) {
      json(res, 404, { error: { code: 'not_found', message: `未找到路由: ${method} ${url.pathname}` } });
      return;
    }

    (async () => {
      try {
        const needsBody = req.method === 'POST';
        const body = needsBody ? await readJsonBody(req, config.maxBodyBytes) : undefined;
        const result = await matched!.route.handler({
          params: matched!.params,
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
