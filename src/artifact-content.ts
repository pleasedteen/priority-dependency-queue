import { Readable } from 'node:stream';
import { createHash } from 'node:crypto';

/**
 * 确定性产物内容生成：同一 (jobId, artifactName, sizeBytes) 永远产出相同字节，
 * 因此 worker 端、验证端可以各自独立算出期望 sha256，做端到端完整性核验。
 *
 * 内容按 64 KiB 块由一个以字符串种子初始化的 LCG 填充，
 * 生成与消费都是流式的，调用方不需要在内存里持有整个文件。
 */
export const ARTIFACT_BLOCK = 64 * 1024;

function seedFromString(text: string): number {
  let h = 2166136261 >>> 0;
  for (let i = 0; i < text.length; i += 1) {
    h ^= text.charCodeAt(i);
    h = Math.imul(h, 16777619) >>> 0;
  }
  return h >>> 0;
}

/** 计算确定性内容的期望 sha256（流式分块，不整文件缓冲）。 */
export async function expectedSha256(jobId: string, artifactName: string, sizeBytes: number): Promise<string> {
  const hash = createHash('sha256');
  for await (const block of artifactContent(jobId, artifactName, sizeBytes)) {
    hash.update(block);
  }
  return hash.digest('hex');
}

/**
 * 返回一个产出确定性字节的 Node Readable：每次 push 一个 64 KiB 块（末块可能更短）。
 * 直接作为 DispatchClient.uploadArtifact 的 source，实现生成即发送、零整文件驻留。
 */
export function artifactContent(jobId: string, artifactName: string, sizeBytes: number): Readable {
  const seed = seedFromString(`${jobId}::${artifactName}`);
  let state = seed;
  let remaining = sizeBytes;
  let blockIndex = 0;
  const next = (): number => {
    // 32 位 LCG（Numerical Recipes 常数），只产出确定性伪随机字节。
    state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
    return state;
  };
  return Readable.from(
    (async function* generate(): AsyncGenerator<Buffer> {
      while (remaining > 0) {
        const n = Math.min(ARTIFACT_BLOCK, remaining);
        const buf = Buffer.allocUnsafe(n);
        // 每块写入块序与种子，保证内容可复现且非全零。
        buf.writeUInt32BE(seed >>> 0, 0);
        buf.writeUInt32BE(blockIndex >>> 0, 4);
        for (let i = 8; i < n; i += 1) {
          buf[i] = next() & 0xff;
        }
        yield buf;
        remaining -= n;
        blockIndex += 1;
      }
    })(),
  );
}

/** 流式读取并计算 sha256（验证端复核下载到本地的文件时使用）。 */
export async function hashFileStream(stream: Readable): Promise<{ sha256: string; bytes: number }> {
  const hash = createHash('sha256');
  let bytes = 0;
  for await (const chunk of stream) {
    const buf = chunk as Buffer;
    bytes += buf.length;
    hash.update(buf);
  }
  return { sha256: hash.digest('hex'), bytes };
}
