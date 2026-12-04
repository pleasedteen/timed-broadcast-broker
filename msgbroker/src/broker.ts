import { randomUUID } from 'node:crypto';
import type { DatabaseSync } from 'node:sqlite';
import { getMeta } from './db.js';
import type {
  AdminNotice,
  DeliverResult,
  NoticeRow,
  PublishResult,
  SubRow,
} from './types.js';
import type { Clock } from './clock.js';

export interface BrokerOptions {
  /** 保留时长（毫秒），从每条通知的可投递时刻起算，停机时间也包含在内。 */
  retentionMs: number;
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
    return this.tx(() => {
      this.reapLocked();
      const now = this.now();
      const at = deliverAt !== undefined && deliverAt > now ? deliverAt : now;
      const seq = this.nextSeq();
      const id = randomUUID();
      const expiresAt = at + this.retentionMs;
      const status = at > now ? 'scheduled' : 'active';
      this.db
        .prepare(
          `INSERT INTO notices
             (id, seq, body, publish_at, deliver_at, expires_at, status)
           VALUES (?, ?, ?, ?, ?, ?, ?)`,
        )
        .run(id, seq, body, now, at, expiresAt, status);
      return { id, seq, status, deliverAt: at, expiresAt };
    });
  }

  /**
   * 撤回预约通知。只有“尚未到点”的预约通知可以撤回；
   * 撤回成功后该通知立即删除，不进入投递序列、不占序列位置（仅留 revoked 账本供查看）。
   * @returns true 撤回成功；false 通知不存在 / 已到点 / 已回收
   */
  revoke(id: string): boolean {
    return this.tx(() => {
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
   * 领取下一条。按订阅自己的游标返回三种结果：
   *  - gap：游标之后的序列位置已过期，先给连续缺口的范围与准确条数，
   *          需调用 ackGap 确认后才能继续；
   *  - notice：一条可投递通知（未确认且未过期的会原样重投）；
   *  - empty：暂时没有可领内容（含预约未到点的情况）。
   */
  receive(subscriberId: string): DeliverResult {
    return this.tx(() => {
      this.reapLocked();
      const sub = this.getSub(subscriberId);

      // 上一次报告的缺口还没确认，继续报告同一份（范围与条数已冻结，不随后续变化而改变）。
      if (sub.pending_to_seq !== null) {
        return {
          kind: 'gap',
          fromSeq: sub.pending_from_seq as number,
          toSeq: sub.pending_to_seq,
          count: sub.pending_count as number,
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
      if (!head) return { kind: 'empty' };

      if (head.kind === 'notice') {
        return {
          kind: 'notice',
          id: head.id as string,
          seq: head.seq,
          body: head.body as string,
          publishAt: head.publish_at,
          deliverAt: head.deliver_at,
          expiresAt: head.expires_at,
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
        kind: 'gap',
        fromSeq: head.seq,
        toSeq: last.seq,
        count,
      };
    });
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
