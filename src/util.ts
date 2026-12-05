import { randomBytes } from 'node:crypto';

/** 生成带前缀的不可猜 ID（领取回执同时作为 Bearer 凭证，需要随机性）。 */
export function newId(prefix: string): string {
  return `${prefix}_${randomBytes(12).toString('base64url')}`;
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export function nowMs(): number {
  return Date.now();
}

const ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9:_-]{0,63}$/;

/** 校验客户端提供的 ID；未提供时返回 undefined（由调用方生成）。 */
export function normalizeClientId(value: unknown): string | undefined {
  if (value === undefined || value === null || value === '') return undefined;
  if (typeof value !== 'string' || !ID_PATTERN.test(value)) {
    throw new Error(`ID 只能包含字母、数字、:、_、-，长度 1..64，收到: ${String(value)}`);
  }
  return value;
}

export function requireString(value: unknown, field: string, maxLen = 500): string {
  if (typeof value !== 'string' || value.trim().length === 0) {
    throw new Error(`字段 ${field} 必须是非空字符串`);
  }
  const trimmed = value.trim();
  if (trimmed.length > maxLen) throw new Error(`字段 ${field} 长度不能超过 ${maxLen}`);
  return trimmed;
}

export function toIso(epochMs: number | null | undefined): string | null {
  if (epochMs === null || epochMs === undefined) return null;
  return new Date(epochMs).toISOString();
}

const ARTIFACT_NAME_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;
export const MAX_ARTIFACTS_PER_JOB = 32;

/** 校验产物名：允许字母数字、点、下划线、连字符，1..128，禁止路径分隔符。 */
export function normalizeArtifactName(value: unknown): string {
  if (typeof value !== 'string' || !ARTIFACT_NAME_PATTERN.test(value)) {
    throw new Error(`产物名只能包含字母、数字、.、_、-，长度 1..128，收到: ${String(value)}`);
  }
  return value;
}
