/**
 * 时钟抽象。
 * - 生产环境用 SystemClock，直接读墙上时间。
 * - 测试用 FakeClock，可随意推进/回拨（含“停机”：代理关闭期间时间照走，
 *   重新打开后把时钟拨到未来即可，保留期把停机时间算进去）。
 */
export interface Clock {
  now(): number;
}

export class SystemClock implements Clock {
  now(): number {
    return Date.now();
  }
}

export class FakeClock implements Clock {
  private t: number;
  constructor(start: number) {
    this.t = start;
  }
  now(): number {
    return this.t;
  }
  advance(ms: number): void {
    this.t += ms;
  }
  set(t: number): void {
    this.t = t;
  }
}
