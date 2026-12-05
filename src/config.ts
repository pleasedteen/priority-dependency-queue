/** 服务配置：全部可通过环境变量覆盖，便于验证脚本为每个阶段分配独立端口/数据库。 */
export interface Config {
  host: string;
  port: number;
  dbPath: string;
  /** 领取回执默认有效期（毫秒）。领取时也可按请求传入 ttlMs。 */
  claimTtlMs: number;
  /** 后台到期清扫间隔（毫秒）；领取/完成时也会惰性到期。 */
  sweepIntervalMs: number;
  /** HTTP JSON 请求体上限（批量种子接口需要较大 body）。 */
  maxBodyBytes: number;
  /** 作业产物文件落盘目录（tmp/ 存放上传中段，objects/ 存放内容寻址的最终文件）。 */
  artifactDir: string;
  /** 单个产物上传大小上限（字节）；默认 128 MiB，保证 64 MiB 文件可流式传输。 */
  maxArtifactBytes: number;
}

function intEnv(name: string, fallback: number): number {
  const raw = process.env[name];
  if (raw === undefined || raw === '') return fallback;
  const n = Number(raw);
  return Number.isFinite(n) && n > 0 ? Math.floor(n) : fallback;
}

export function loadConfig(env: NodeJS.ProcessEnv = process.env): Config {
  return {
    host: env.HOST ?? '127.0.0.1',
    port: intEnv('PORT', 8787),
    dbPath: env.DB_PATH ?? 'data/dispatch.db',
    claimTtlMs: intEnv('CLAIM_TTL_MS', 30_000),
    sweepIntervalMs: intEnv('SWEEP_INTERVAL_MS', 2_000),
    maxBodyBytes: intEnv('MAX_BODY_BYTES', 32 * 1024 * 1024),
    artifactDir: env.ARTIFACT_DIR ?? 'data/artifacts',
    maxArtifactBytes: intEnv('MAX_ARTIFACT_BYTES', 128 * 1024 * 1024),
  };
}
