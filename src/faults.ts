/**
 * 响应丢失故障注入器（仅在服务以 FAULT_INJECTION=1 启动时由 /api/debug/faults 武装）。
 *
 * 模拟的是“服务端业务事务已提交、但 HTTP 响应在回传途中丢失”这一真实故障：
 * 路由处理函数正常返回（SQLite 事务已提交、synchronous=FULL 已落盘）之后，
 * HTTP 层按武装的故障类型一次性强制销毁 socket，客户端只能拿到连接重置/抓取失败。
 *
 * 故障状态只存在于内存：服务被 SIGKILL 重启后自动清空（这也符合“崩溃后重新验证”
 * 的编排——故障由验证脚本在每个场景开始时重新武装）。
 */
export type FaultKind = 'claim-next-drop' | 'complete-drop';

export const FAULT_KINDS: readonly FaultKind[] = ['claim-next-drop', 'complete-drop'];

const ALIASES: Record<string, FaultKind> = {
  'claim-next-drop': 'claim-next-drop',
  'claim-next': 'claim-next-drop',
  'claim': 'claim-next-drop',
  'claim-response': 'claim-next-drop',
  'claim-loss': 'claim-next-drop',
  'complete-drop': 'complete-drop',
  complete: 'complete-drop',
  'complete-response': 'complete-drop',
  'complete-loss': 'complete-drop',
  'complete-response-loss': 'complete-drop',
};

/** 把外部传入的故障名（含别名）解析为内部类型；无法识别返回 null。 */
export function parseFaultKind(value: unknown): FaultKind | null {
  if (typeof value !== 'string') return null;
  return ALIASES[value.trim().toLowerCase()] ?? null;
}

export interface FaultStatus {
  enabled: boolean;
  armed: Record<FaultKind, number>;
}

export class FaultInjector {
  private readonly remaining = new Map<FaultKind, number>();

  /** 武装某类故障 times 次（可累加），返回该类剩余触发次数。 */
  arm(kind: FaultKind, times: unknown = 1): number {
    const n = Math.min(Math.max(Math.floor(Number(times) || 1), 1), 100);
    const next = (this.remaining.get(kind) ?? 0) + n;
    this.remaining.set(kind, next);
    return next;
  }

  /** 若该故障已武装且还有次数，消费一次并返回 true（HTTP 层据此丢响应）。 */
  consume(kind: FaultKind): boolean {
    const n = this.remaining.get(kind) ?? 0;
    if (n <= 0) return false;
    if (n === 1) this.remaining.delete(kind);
    else this.remaining.set(kind, n - 1);
    return true;
  }

  reset(): void {
    this.remaining.clear();
  }

  status(enabled: boolean): FaultStatus {
    return {
      enabled,
      armed: {
        'claim-next-drop': this.remaining.get('claim-next-drop') ?? 0,
        'complete-drop': this.remaining.get('complete-drop') ?? 0,
      },
    };
  }
}
