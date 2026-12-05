import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach } from 'node:test';
import { openDatabase } from '../src/db.js';
import { Broker } from '../src/broker.js';
import { FakeClock } from '../src/clock.js';
import type { DatabaseSync } from 'node:sqlite';

export const T0 = 1_000_000_000_000; // 固定基准时间，测试结果可读且确定
export const RETENTION = 10_000; // 10 秒保留期，毫秒可控

export interface Harness {
  dir: string;
  dbPath: string;
  clock: FakeClock;
  broker: Broker;
  db: DatabaseSync;
}

/** 新建一套带独立临时目录、可控时钟的代理。 */
export function makeBroker(start = T0, retentionMs = RETENTION): Harness {
  const dir = mkdtempSync(join(tmpdir(), 'msgbroker-'));
  const dbPath = join(dir, 'broker.sqlite');
  const clock = new FakeClock(start);
  const db = openDatabase(dbPath);
  const broker = new Broker(db, clock, { retentionMs });
  return { dir, dbPath, clock, broker, db };
}

/** 关掉实例并丢弃数据目录。 */
export function cleanup(h: Harness): void {
  try {
    h.broker.close(); // 释放任何挂起的限时等待与到点定时器
  } catch {
    // 已关停则忽略
  }
  try {
    h.db.close();
  } catch {
    // reopen 后旧连接可能已关闭，忽略即可
  }
  rmSync(h.dir, { recursive: true, force: true });
}

/** 用同一个数据文件重新打开代理，模拟进程重启（时钟从给定时刻继续）。 */
export function reopen(h: Harness, now: number): Harness {
  try {
    h.broker.close(); // 释放旧实例可能挂起的等待与定时器
  } catch {
    // 忽略
  }
  try {
    h.db.close();
  } catch {
    // 已关闭则忽略
  }
  const clock = new FakeClock(now);
  const db = openDatabase(h.dbPath);
  const broker = new Broker(db, clock, { retentionMs: h.broker.retentionMs });
  return { ...h, clock, db, broker };
}

/** 连续领取直到 empty，返回收到的通知正文序列。 */
export function drainNotices(broker: Broker, subId: string): string[] {
  const out: string[] = [];
  for (;;) {
    const r = broker.receive(subId);
    if (r.kind === 'empty') break;
    if (r.kind === 'gap') throw new Error(`意外收到缺口: ${JSON.stringify(r)}`);
    out.push(r.body);
    broker.ack(subId, r.seq);
  }
  return out;
}

/** 注册测试结束自动清理。 */
export function autoCleanup(): { current: Harness | null } {
  const holder: { current: Harness | null } = { current: null };
  afterEach(() => {
    if (holder.current) {
      cleanup(holder.current);
      holder.current = null;
    }
  });
  return holder;
}
