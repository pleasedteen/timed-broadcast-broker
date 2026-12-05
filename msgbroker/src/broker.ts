import { randomUUID } from 'node:crypto';
import type { DatabaseSync } from 'node:sqlite';
import { getMeta } from './db.js';
import type {
  AdminNotice,
  DeliverResult,
  NoticeRow,
  PublishResult,
  SubRow,
  WaitHandle,
} from './types.js';
import type { Clock } from './clock.js';

/** 单次等待时长上限，避免异常大的值把定时器顶到 2^31 之外。 */
const MAX_WAIT_MS = 2_147_483_647;

function settled(r: DeliverResult): WaitHandle {
  return { result: Promise.resolve(r), cancel: () => {} };
}

export interface BrokerOptions {
  /** 保留时长（毫秒），从每条通知的可投递时刻起算，停机时间也包含在内。 */
  retentionMs: number;
}

/** 一个等待中的领取请求：wake() 重新尝试领取，nextAt 是它自己下一次该被唤醒的时刻。 */
interface Waiter {
  wake(): void;
  /** 立刻以 empty 兑现并释放资源（关停用）。 */
  cancel(): void;
  /** 该订阅游标之后最近一条通知的可投递时刻；null 表示只能等发布/超时。 */
  nextAt: number | null;
}

/**
 * 本地消息代理。
 *
 * 全局投递顺序固定为键元组 (deliver_at, publish_at, seq)：
 *   先比可投递时刻，时刻相同按代理受理发布的先后（publish_at/seq）。
 * 订阅游标就是这个键元组，“下一条”即键元组严格大于游标的第一个序列元素。
 * 预约通知到点才进入序列；撤回成功的通知立即删除且不占序列位置；
 * 过期通知从主表回收、仅留账本，订阅遇到账本位置时先报连续缺口。
 */
export class Broker {
  private readonly db: DatabaseSync;
  private readonly clock: Clock;
  readonly retentionMs: number;
  private readonly seqStmt;
  private nextSeqValue = 0;

  /** 当前所有在等待的领取请求（按登记顺序）。 */
  private waiters = new Set<Waiter>();
  /** 当前登记着的“最早预约到点”唤醒；同一时刻只留一份。 */
  private wakeTimer: { at: number; cancel: () => void } | null = null;
  /** 服务退出时置位：之后不再接受等待，立即返回 empty。 */
  private closed = false;

  constructor(db: DatabaseSync, clock: Clock, opts: BrokerOptions) {
    if (!Number.isInteger(opts.retentionMs) || opts.retentionMs <= 0) {
      throw new Error('retentionMs 必须是正整数');
    }
    this.db = db;
    this.clock = clock;
    this.retentionMs = opts.retentionMs;
    const stored = getMeta(db, 'next_seq');
    this.nextSeqValue = stored ? Number(stored) : 1;
    this.seqStmt = db.prepare(
      `INSERT INTO meta(key, value) VALUES('next_seq', ?)
       ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
    );
  }

  private now(): number {
    return this.clock.now();
  }

  /** 投递序列键元组的严格大于比较（与 SQL 的 (a,b,c) > (x,y,z) 同义）。 */
  private static keyGt(
    a: [number, number, number],
    b: [number, number, number],
  ): boolean {
    return (
      a[0] > b[0] ||
      (a[0] === b[0] &&
        (a[1] > b[1] || (a[1] === b[1] && a[2] > b[2])))
    );
  }

  // ---------------- 等待 / 唤醒 ----------------

  /**
   * 唤醒所有等待的领取请求：让它们重新（异步地）跑一次领取事务。
   * 不在这里直接读库——每个订阅的下一条要按它自己的游标在事务里重算。
   * 每次唤醒后整体重算并收缩到点定时器。
   */
  private wakeAll(): void {
    if (!this.closed) this.wakeTimer = this.cancelTimer(this.wakeTimer);
    if (this.waiters.size === 0) return;
    const batch = [...this.waiters];
    this.waiters.clear();
    for (const w of batch) w.wake();
    // 各 waiter.wake() 里会重新 add + 刷新 wakeTimer，见 refreshWake。
  }

  private cancelTimer(t: { at: number; cancel: () => void } | null): null {
    if (t) t.cancel();
    return null;
  }

  /**
   * 按订阅自己的游标算出“下一次该唤醒时刻”：游标之后最早一条通知的可投递时刻。
   * scheduled 未到点的项也算，因为到点后它就是可领内容；已被冻结缺口挡住、
   * 或根本没有后续通知时返回 null（这种情况只能靠发布/撤回或超时来推进）。
   * 需在事务内调用。
   */
  private nextWakeAt(sub: SubRow): number | null {
    if (sub.pending_to_seq !== null) return null;
    const row = this.db
      .prepare(
        `SELECT deliver_at FROM notices
           WHERE status IN ('active', 'scheduled')
             AND (deliver_at, publish_at, seq) > (?, ?, ?)
           ORDER BY deliver_at, publish_at, seq
           LIMIT 1`,
      )
      .get(sub.cur_deliver_at, sub.cur_publish_at, sub.cur_seq) as
      | { deliver_at: number }
      | undefined;
    return row ? row.deliver_at : null;
  }

  /**
   * 按所有等待器各自的 nextAt 重算“全局最早的到点时刻”，只保留一个定时器。
   * 多个等待请求指向同一到点时刻时天然共用这一次唤醒；撤回缩短/删除了最近的
   * 预约后，下一次 refreshWake 会把定时器收缩到新的最早时刻，不会残留僵尸登记。
   */
  private refreshWake(): void {
    if (this.closed) {
      this.wakeTimer = this.cancelTimer(this.wakeTimer);
      return;
    }
    let earliest: number | null = null;
    for (const w of this.waiters) {
      if (w.nextAt !== null && (earliest === null || w.nextAt < earliest)) {
        earliest = w.nextAt;
      }
    }
    if (earliest === null) {
      this.wakeTimer = this.cancelTimer(this.wakeTimer);
      return;
    }
    if (this.wakeTimer && this.wakeTimer.at === earliest) return; // 已覆盖
    this.wakeTimer = this.cancelTimer(this.wakeTimer);
    const entry = { at: earliest, cancel: () => {} };
    entry.cancel = this.clock.scheduleAt(earliest, () => {
      if (this.wakeTimer === entry) this.wakeTimer = null;
      this.wakeAll();
    });
    this.wakeTimer = entry;
  }

  /** 当前是否还有登记中的定时唤醒（测试观测用）。 */
  hasPendingWake(): boolean {
    return this.wakeTimer !== null;
  }

  /** 当前在等待的请求数（测试观测用）。 */
  pendingWaitCount(): number {
    return this.waiters.size;
  }

  /** 在当前事务里取下一个受理序号，并立刻持久化（重启不发重号）。 */
  private nextSeq(): number {
    const seq = this.nextSeqValue++;
    this.seqStmt.run(String(this.nextSeqValue));
    return seq;
  }

  private tx<T>(fn: () => T): T {
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const out = fn();
      this.db.exec('COMMIT');
      return out;
    } catch (err) {
      this.db.exec('ROLLBACK');
      throw err;
    }
  }

  // ---------------- 发布 / 撤回 ----------------

  /**
   * 受理一条发布。
   * @param body       通知正文
   * @param deliverAt  可投递时刻；省略或 <= 当前时间表示即时发布
   */
  publish(body: string, deliverAt?: number): PublishResult {
    if (typeof body !== 'string' || body.length === 0) {
      throw new Error('body 不能为空');
    }
    if (deliverAt !== undefined && !Number.isInteger(deliverAt)) {
      throw new Error('deliverAt 必须是整数毫秒时间戳');
    }
    const result = this.tx(() => {
      this.reapLocked();
      const now = this.now();
      const at = deliverAt !== undefined && deliverAt > now ? deliverAt : now;
      const seq = this.nextSeq();
      const id = randomUUID();
      const expiresAt = at + this.retentionMs;
      const status: 'active' | 'scheduled' = at > now ? 'scheduled' : 'active';
      this.db
        .prepare(
          `INSERT INTO notices
             (id, seq, body, publish_at, deliver_at, expires_at, status)
           VALUES (?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(id, seq, body, now, at, expiresAt, status);
      return { id, seq, status, deliverAt: at, expiresAt };
    });
    // 提交之后再唤醒：等待者会各自开事务、按自己的游标重新领取。
    this.wakeAll();
    return result;
  }

  /**
   * 撤回预约通知。只有“尚未到点”的预约通知可以撤回；
   * 撤回成功后该通知立即删除，不进入投递序列、不占序列位置（仅留 revoked 账本供查看）。
   * @returns true 撤回成功；false 通知不存在 / 已到点 / 已回收
   */
  revoke(id: string): boolean {
    const ok = this.tx(() => {
      this.reapLocked();
      const row = this.db
        .prepare('SELECT * FROM notices WHERE id = ?')
        .get(id) as NoticeRow | undefined;
      if (!row || row.status !== 'scheduled' || row.deliver_at <= this.now()) {
        return false;
      }
      this.db.prepare('DELETE FROM notices WHERE id = ?').run(id);
      this.db
        .prepare(
          `INSERT INTO notice_log (seq, kind, publish_at, deliver_at, expires_at, reaped_at)
           VALUES (?, 'revoked', ?, ?, ?, ?)`,
        )
        .run(row.seq, row.publish_at, row.deliver_at, row.expires_at, this.now());
      return true;
    });
    // 撤回可能取消了某个等待者正在等的“最近预约”：唤醒它们重算唤醒时刻/结果。
    if (ok) this.wakeAll();
    return ok;
  }

  // ---------------- 订阅登记 ----------------

  /**
   * 登记一个新订阅。它从“登记时仍在保留期内的最早一条”开始读。
   *
   * 回收后存在不变量：存活通知的 deliver_at 必然 > now-retention（窗口起点），
   * 而过期账本的 deliver_at 必然 <= 窗口起点。因此把游标放在
   * (窗口起点, MAX, MAX)，即可让所有窗口外的位置都落在游标之前、
   * 所有保留期内的通知都落在游标之后，且不依赖具体数据。
   */
  register(subscriberId?: string): SubRow {
    return this.tx(() => {
      this.reapLocked();
      const id = subscriberId ?? randomUUID();
      const existing = this.db
        .prepare('SELECT * FROM subscriptions WHERE id = ?')
        .get(id) as SubRow | undefined;
      if (existing) return existing;

      const windowStart = this.now() - this.retentionMs;
      const maxSuffix = Number.MAX_SAFE_INTEGER;

      const row: SubRow = {
        id,
        cur_deliver_at: windowStart,
        cur_publish_at: maxSuffix,
        cur_seq: maxSuffix,
        pending_from_seq: null,
        pending_to_seq: null,
        pending_count: null,
        pending_to_deliver: null,
        pending_to_publish: null,
        created_at: this.now(),
      };
      this.db
        .prepare(
          `INSERT INTO subscriptions
             (id, cur_deliver_at, cur_publish_at, cur_seq,
              pending_from_seq, pending_to_seq, pending_count,
              pending_to_deliver, pending_to_publish, created_at)
           VALUES (?, ?, ?, ?, NULL, NULL, NULL, NULL, NULL, ?)`,
        )
        .run(
          row.id,
          row.cur_deliver_at,
          row.cur_publish_at,
          row.cur_seq,
          row.created_at,
        );
      return row;
    });
  }

  // ---------------- 回收 ----------------

  /**
   * 回收（每个事务开头顺带执行，保证读到的状态总是最新的）：
   *  1. 到点的预约通知转为 active（同事务内激活，之后立刻可领）；
   *  2. 过保留期的通知从主表删除，并在 notice_log 逐条补账本。
   * 账本只按通知条数写入，与有多少离线订阅无关。
   */
  private reapLocked(): void {
    const now = this.now();

    this.db
      .prepare(
        `UPDATE notices SET status = 'active'
          WHERE status = 'scheduled' AND deliver_at <= ?`,
      )
      .run(now);

    const expired = this.db
      .prepare(
        `SELECT seq, publish_at, deliver_at, expires_at FROM notices
          WHERE expires_at <= ? ORDER BY seq`,
      )
      .all(now) as Pick<
      NoticeRow,
      'seq' | 'publish_at' | 'deliver_at' | 'expires_at'
    >[];

    if (expired.length > 0) {
      const insLog = this.db.prepare(
        `INSERT INTO notice_log (seq, kind, publish_at, deliver_at, expires_at, reaped_at)
         VALUES (?, 'expired', ?, ?, ?, ?)`,
      );
      const del = this.db.prepare('DELETE FROM notices WHERE seq = ?');
      for (const n of expired) {
        insLog.run(n.seq, n.publish_at, n.deliver_at, n.expires_at, now);
        del.run(n.seq);
      }
    }
  }

  /** 手动触发一次回收（HTTP 管理接口/测试用），返回本次过期回收条数。 */
  runReaper(): number {
    return this.tx(() => {
      const before = (
        this.db
          .prepare('SELECT COUNT(*) AS c FROM notice_log WHERE kind = ?')
          .get('expired') as { c: number }
      ).c;
      this.reapLocked();
      const after = (
        this.db
          .prepare('SELECT COUNT(*) AS c FROM notice_log WHERE kind = ?')
          .get('expired') as { c: number }
      ).c;
      return after - before;
    });
  }

  // ---------------- 领取 / 确认 ----------------

  private getSub(id: string): SubRow {
    const sub = this.db
      .prepare('SELECT * FROM subscriptions WHERE id = ?')
      .get(id) as SubRow | undefined;
    if (!sub) throw new Error(`未知订阅: ${id}`);
    return sub;
  }

  /**
   * 领当下一次内容（立即返回，不等待）。按订阅自己的游标返回三种结果：
   *  - gap：游标之后的序列位置已过期，先给连续缺口的范围与准确条数，
   *          需调用 ackGap 确认后才能继续；
   *  - notice：一条可投递通知（未确认且未过期的会原样重投）；
   *  - empty：暂时没有可领内容（含预约未到点的情况）。
   *
   * 登记等待的 nextAt：如果调用方是在等待中，尚有可等内容时用它安排
   * “预约到点/超时/发布唤醒”。立即路径不传，免得空闲轮询也挂定时器。
   */
  private tryReceive(
    subscriberId: string,
    registerWait: boolean,
  ): { result: DeliverResult; nextAt: number | null } {
    return this.tx(() => {
      this.reapLocked();
      const sub = this.getSub(subscriberId);
      const empty = (nextAt: number | null): {
        result: DeliverResult;
        nextAt: number | null;
      } => ({ result: { kind: 'empty' }, nextAt });

      // 上一次报告的缺口还没确认，继续报告同一份（范围与条数已冻结，不随后续变化而改变）。
      // 有冻结缺口时不算“可等”，等待请求会立即返回 gap。
      if (sub.pending_to_seq !== null) {
        return {
          result: {
            kind: 'gap',
            fromSeq: sub.pending_from_seq as number,
            toSeq: sub.pending_to_seq,
            count: sub.pending_count as number,
          },
          nextAt: null,
        };
      }

      // 投递序列 = 主表中已到点的通知（scheduled 不可见）UNION 仅过期账本。
      // revoked 账本不进序列（撤回不占位置）。按投递顺序读出游标之后的一段。
      const stream = this.db
        .prepare(
          `SELECT seq, kind, id, body, publish_at, deliver_at, expires_at FROM (
             SELECT seq, 'notice' AS kind, id, body, publish_at, deliver_at, expires_at
               FROM notices WHERE status = 'active'
             UNION ALL
             SELECT seq, 'expired' AS kind, NULL AS id, NULL AS body,
                    publish_at, deliver_at, expires_at
               FROM notice_log WHERE kind = 'expired'
           )
           WHERE (deliver_at, publish_at, seq) > (?, ?, ?)
           ORDER BY deliver_at, publish_at, seq
           LIMIT 100000`,
        )
        .all(sub.cur_deliver_at, sub.cur_publish_at, sub.cur_seq) as {
        seq: number;
        kind: 'notice' | 'expired';
        id: string | null;
        body: string | null;
        publish_at: number;
        deliver_at: number;
        expires_at: number;
      }[];

      const head = stream[0];
      if (!head) {
        // 没内容可领：等待中的请求按“游标之后最近的可投递时刻”安排定时唤醒。
        return empty(registerWait ? this.nextWakeAt(sub) : null);
      }

      if (head.kind === 'notice') {
        return {
          result: {
            kind: 'notice',
            id: head.id as string,
            seq: head.seq,
            body: head.body as string,
            publishAt: head.publish_at,
            deliverAt: head.deliver_at,
            expiresAt: head.expires_at,
          },
          nextAt: null,
        };
      }

      // 头部是过期账本：沿投递顺序收集连续的过期账本，
      // 遇到第一条活通知即结束，形成一段连续缺口。
      let count = 0;
      let last = head;
      for (const r of stream) {
        if (r.kind !== 'expired') break;
        count++;
        last = r;
      }

      this.db
        .prepare(
          `UPDATE subscriptions
              SET pending_from_seq = ?, pending_to_seq = ?, pending_count = ?,
                  pending_to_deliver = ?, pending_to_publish = ?
            WHERE id = ?`,
        )
        .run(head.seq, last.seq, count, last.deliver_at, last.publish_at, sub.id);

      return {
        result: {
          kind: 'gap',
          fromSeq: head.seq,
          toSeq: last.seq,
          count,
        },
        nextAt: null,
      };
    });
  }

  /**
   * 领取下一条，立即返回。
   *
   * 带 waitMs（>0）时：若此刻没有可领内容，就挂起等待，直到
   *  - 即时发布提交后唤醒（拿到 notice）；
   *  - 预约到点被定时唤醒（拿到 notice，或到点后已过期的 gap）；
   *  - 达到 waitMs 仍没有内容（返回 empty）；
   *  - 调用方 cancel（连接断开）或服务关停（返回 empty）。
   * 若一开始就有可领通知或冻结缺口，照常立即返回。等待不占写事务、
   * 也不轮询数据库：每次唤醒只重新跑一次领取事务。
   * 等待按请求实际耗时（墙上单调时间）计，与代理时钟无关。
   */
  receive(subscriberId: string): DeliverResult {
    return this.tryReceive(subscriberId, false).result;
  }

  /** 限时等待领取：返回可取消的句柄。waitMs 必须为正整数。 */
  receiveWait(
    subscriberId: string,
    waitMs: number,
    signal?: AbortSignal,
  ): WaitHandle {
    if (!Number.isInteger(waitMs) || waitMs <= 0 || waitMs > MAX_WAIT_MS) {
      throw new Error('waitMs 必须是 1 到 2147483647 之间的整数');
    }
    // 先同步跑一次并算出 nextAt：已有可领通知/冻结缺口时立即返回，不挂起。
    // 这一次的结果直接交给 waitFor 复用，避免挂起后再多开一次事务。
    const first = this.tryReceive(subscriberId, true);
    if (first.result.kind !== 'empty') return settled(first.result);
    if (this.closed || signal?.aborted) return settled({ kind: 'empty' });
    return this.waitFor(subscriberId, waitMs, first.nextAt, signal);
  }

  /** 挂起一个等待请求。等待按请求实际耗时（墙上单调时间）计，与代理时钟无关。 */
  private waitFor(
    subscriberId: string,
    waitMs: number,
    initialNextAt: number | null,
    signal: AbortSignal | undefined,
  ): WaitHandle {
    const deadline = performance.now() + waitMs;
    let resolve!: (r: DeliverResult) => void;
    const result = new Promise<DeliverResult>((res) => {
      resolve = res;
    });

    let done = false;
    let timer: ReturnType<typeof setTimeout> | null = null;
    let onAbort: (() => void) | null = null;

    const cleanup = (): void => {
      if (timer) {
        clearTimeout(timer);
        timer = null;
      }
      if (signal && onAbort) signal.removeEventListener('abort', onAbort);
      onAbort = null;
      this.waiters.delete(waiter);
      // 释放后按剩余等待者各自的 first 到点时刻重算最早的定时唤醒，
      // 避免残留已无人等待的僵尸登记。
      this.refreshWake();
    };

    const finish = (r: DeliverResult): void => {
      if (done) return;
      done = true;
      cleanup();
      resolve(r);
    };

    const attempt = (): void => {
      if (done) return;
      let r: DeliverResult;
      let nextAt: number | null;
      try {
        const out = this.tryReceive(subscriberId, true);
        r = out.result;
        nextAt = out.nextAt;
      } catch (err) {
        // 订阅被删等错误不在接口错误模型内，等待路径直接兑现为空；
        // 未知订阅在最初的同步校验里已经抛出。
        r = { kind: 'empty' };
        nextAt = null;
      }
      if (r.kind !== 'empty') {
        finish(r);
        return;
      }
      // empty：把本次等待纳入全局唤醒集合，并按剩余时间重挂超时。
      waiter.nextAt = nextAt;
      this.waiters.add(waiter);
      this.refreshWake();
      const remaining = deadline - performance.now();
      if (remaining <= 0) {
        finish({ kind: 'empty' });
        return;
      }
      // 释放之前的超时器再按剩余时间重挂，保证“按实际耗时”而非每轮重置。
      if (timer) clearTimeout(timer);
      timer = setTimeout(() => finish({ kind: 'empty' }), remaining);
    };

    const waiter: Waiter = {
      wake: attempt,
      cancel: () => finish({ kind: 'empty' }),
      nextAt: initialNextAt,
    };

    if (signal) {
      onAbort = () => finish({ kind: 'empty' });
      signal.addEventListener('abort', onAbort, { once: true });
    }

    // 首轮的空结果已在 receiveWait 里算过，这里只登记等待，不重复开事务。
    this.waiters.add(waiter);
    this.refreshWake();
    const remaining = deadline - performance.now();
    if (remaining <= 0) {
      finish({ kind: 'empty' });
    } else {
      timer = setTimeout(() => finish({ kind: 'empty' }), remaining);
    }
    return {
      result,
      cancel: () => finish({ kind: 'empty' }),
    };
  }

  /**
   * 服务关停：立刻兑现所有等待请求为 empty，并撤销定时唤醒登记。
   * 之后新的等待请求也直接返回 empty。
   */
  close(): void {
    this.closed = true;
    if (this.wakeTimer) {
      this.wakeTimer.cancel();
      this.wakeTimer = null;
    }
    // 直接兑现为空，而不是唤醒后继续等待（closed 已让后续等待直接返回）。
    const batch = [...this.waiters];
    this.waiters.clear();
    for (const w of batch) w.cancel();
  }

  /**
   * 确认一条通知。游标只推进到该通知对应的键元组；
   * 未确认且未过期的通知下次 receive 会原样重投（至少一次）。
   */
  ack(subscriberId: string, seq: number): { cursorSeq: number } {
    if (!Number.isInteger(seq) || seq <= 0) throw new Error('seq 必须是正整数');
    return this.tx(() => {
      this.reapLocked();
      const sub = this.getSub(subscriberId);
      if (sub.pending_to_seq !== null) {
        throw new Error('存在待确认的缺口，请先调用 ackGap');
      }
      const target = this.db
        .prepare(
          `SELECT deliver_at, publish_at, seq FROM notices WHERE seq = ?
           UNION ALL
           SELECT deliver_at, publish_at, seq FROM notice_log
             WHERE seq = ? AND kind = 'expired'`,
        )
        .get(seq, seq) as
        | { deliver_at: number; publish_at: number; seq: number }
        | undefined;
      if (!target) throw new Error(`未知或已撤回的位置: ${seq}`);

      const targetKey: [number, number, number] = [
        target.deliver_at,
        target.publish_at,
        target.seq,
      ];
      const curKey: [number, number, number] = [
        sub.cur_deliver_at,
        sub.cur_publish_at,
        sub.cur_seq,
      ];
      if (Broker.keyGt(targetKey, curKey)) {
        this.db
          .prepare(
            `UPDATE subscriptions
                SET cur_deliver_at = ?, cur_publish_at = ?, cur_seq = ?
              WHERE id = ?`,
          )
          .run(target.deliver_at, target.publish_at, target.seq, sub.id);
      }
      return { cursorSeq: target.seq };
    });
  }

  /**
   * 确认当前缺口。游标只推进到“那次领取时看到的缺口末尾”，
   * 即使缺口后来又变长，也不影响本次确认的边界。
   */
  ackGap(subscriberId: string): { cursorSeq: number } {
    return this.tx(() => {
      this.reapLocked();
      const sub = this.getSub(subscriberId);
      if (sub.pending_to_seq === null) {
        throw new Error('当前没有待确认的缺口');
      }
      this.db
        .prepare(
          `UPDATE subscriptions
              SET cur_deliver_at = ?, cur_publish_at = ?, cur_seq = ?,
                  pending_from_seq = NULL, pending_to_seq = NULL, pending_count = NULL,
                  pending_to_deliver = NULL, pending_to_publish = NULL
            WHERE id = ?`,
        )
        .run(
          sub.pending_to_deliver,
          sub.pending_to_publish,
          sub.pending_to_seq,
          sub.id,
        );
      return { cursorSeq: sub.pending_to_seq };
    });
  }

  // ---------------- 观测 / 管理接口 ----------------

  listNotices(): AdminNotice[] {
    return this.tx(() => {
      this.reapLocked();
      const live = this.db
        .prepare('SELECT * FROM notices ORDER BY seq')
        .all() as unknown as NoticeRow[];
      const logs = this.db
        .prepare('SELECT * FROM notice_log ORDER BY seq')
        .all() as {
        seq: number;
        kind: 'expired' | 'revoked';
        publish_at: number;
        deliver_at: number;
        expires_at: number;
        reaped_at: number;
      }[];
      const out: AdminNotice[] = live.map((n) => ({
        id: n.id,
        seq: n.seq,
        body: n.body,
        status: n.status,
        publishAt: n.publish_at,
        deliverAt: n.deliver_at,
        expiresAt: n.expires_at,
        reaped: false,
      }));
      for (const l of logs) {
        out.push({
          id: `log:${l.seq}`,
          seq: l.seq,
          body: '',
          status: l.kind === 'revoked' ? 'revoked' : 'active',
          publishAt: l.publish_at,
          deliverAt: l.deliver_at,
          expiresAt: l.expires_at,
          reaped: true,
        });
      }
      return out.sort((a, b) => a.seq - b.seq);
    });
  }

  listSubscriptions(): SubRow[] {
    return this.tx(() => {
      this.reapLocked();
      return this.db
        .prepare('SELECT * FROM subscriptions ORDER BY id')
        .all() as unknown as SubRow[];
    });
  }
}
