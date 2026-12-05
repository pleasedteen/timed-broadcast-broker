/**
 * 时钟抽象。
 * - 生产环境用 SystemClock，直接读墙上时间；预约到点用真实定时器唤醒。
 * - 测试用 FakeClock，可随意推进/回拨（含“停机”：代理关闭期间时间照走，
 *   重新打开后把时钟拨到未来即可，保留期把停机时间算进去）。
 *
 * scheduleAt 用于“预约到点”的等待唤醒：它永远按代理时钟计时，
 * 因此 FakeClock 下拨表会立刻触发，SystemClock 下等价于墙上时间定时器。
 * 同一到点时刻只需登记一次，实现内部按时刻去重（FakeClock 用一张时刻表）。
 */
export interface Clock {
  now(): number;
  /**
   * 当代理时钟到达 at（或已超过）时调用 fn，返回取消函数。
   * 调用方（Broker）只保留一个“最早到点”的登记，因此多个等待请求
   * 共享同一次定时唤醒。at 应大于当前 now；已到点的项由领取事务里的
   * reap 直接激活，不需要再登记。
   */
  scheduleAt(at: number, fn: () => void): () => void;
}

export class SystemClock implements Clock {
  now(): number {
    return Date.now();
  }

  scheduleAt(at: number, fn: () => void): () => void {
    // setTimeout 的延时上限约 2^31-1 ms（约 24.8 天）；更远的预约到点必须分段续约，
    // 否则浏览器/Node 会当成 0 延时立即触发，唤醒空转。
    let cancelled = false;
    let timer: ReturnType<typeof setTimeout> | null = null;
    const arm = (): void => {
      if (cancelled) return;
      const remaining = at - this.now();
      if (remaining <= 0) {
        fn();
        return;
      }
      timer = setTimeout(arm, Math.min(remaining, MAX_TIMER_DELAY_MS));
    };
    arm();
    return () => {
      cancelled = true;
      if (timer) clearTimeout(timer);
      timer = null;
    };
  }
}

/** Node/Web 定时器单次延时的安全上限。 */
const MAX_TIMER_DELAY_MS = 2_147_483_647;

export class FakeClock implements Clock {
  private t: number;
  /** 到点时刻 → 该时刻的唤醒回调集合。同一时刻天然共用一条登记。 */
  private timers = new Map<number, Set<() => void>>();

  constructor(start: number) {
    this.t = start;
  }

  now(): number {
    return this.t;
  }

  scheduleAt(at: number, fn: () => void): () => void {
    let set = this.timers.get(at);
    if (!set) {
      set = new Set();
      this.timers.set(at, set);
    }
    set.add(fn);
    return () => {
      const s = this.timers.get(at);
      if (!s) return;
      s.delete(fn);
      if (s.size === 0) this.timers.delete(at);
    };
  }

  /** 当前待触发的到点时刻（升序，测试观测用）。 */
  scheduledTimes(): number[] {
    return [...this.timers.keys()].sort((a, b) => a - b);
  }

  advance(ms: number): void {
    this.t += ms;
    this.fireDue();
  }

  set(t: number): void {
    this.t = t;
    this.fireDue();
  }

  /** 按代理时钟顺序触发所有已到点的登记（回调里新登记的到点项也会被处理）。 */
  private fireDue(): void {
    for (;;) {
      let minAt: number | null = null;
      for (const at of this.timers.keys()) {
        if (at <= this.t && (minAt === null || at < minAt)) minAt = at;
      }
      if (minAt === null) return;
      const set = this.timers.get(minAt);
      this.timers.delete(minAt);
      if (set) for (const fn of set) fn();
    }
  }
}
