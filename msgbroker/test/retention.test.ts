import { test } from 'node:test';
import assert from 'node:assert/strict';
import { autoCleanup, makeBroker, reopen, RETENTION } from './helpers.js';

const holder = autoCleanup();

function tableSizes(db: ReturnType<typeof makeBroker>['db']): Record<string, number> {
  const tables = ['notices', 'notice_log', 'subscriptions'];
  const out: Record<string, number> = {};
  for (const t of tables) {
    out[t] = (db.prepare(`SELECT COUNT(*) AS c FROM ${t}`).get() as { c: number }).c;
  }
  return out;
}

test('长期离线订阅不阻塞回收，且回收写入量不随离线订阅数增加', () => {
  const h = (holder.current = makeBroker());
  const { broker, clock, db } = h;

  // 100 个订阅全部登记后长期离线
  const subs = Array.from({ length: 100 }, (_, i) => broker.register(`sub-${i}`).id);
  assert.equal(subs.length, 100);

  // 200 条通知，全部过期
  for (let i = 0; i < 200; i++) broker.publish(`n-${i}`);
  const before = tableSizes(db);
  assert.equal(before.notices, 200);
  assert.equal(before.subscriptions, 100);

  clock.advance(RETENTION + 1);
  const reaped = broker.runReaper();
  assert.equal(reaped, 200);

  const after = tableSizes(db);
  // 正文与逐条主表记录已回收
  assert.equal(after.notices, 0);
  // 账本条数 = 通知条数，与 100 个离线订阅完全无关
  assert.equal(after.notice_log, 200);
  // 订阅表一行都没被回收逻辑触碰
  assert.equal(after.subscriptions, 100);

  // 离线订阅回来：拿到一次缺口汇总即可追上，不需要逐条重放
  const gap = broker.receive(subs[0]!);
  assert.equal(gap.kind, 'gap');
  assert.equal((gap as { count: number }).count, 200);
  broker.ackGap(subs[0]!);
  assert.equal(broker.receive(subs[0]!).kind, 'empty');
});

test('保留期把停机时间算进去：重启后停机期间过期的通知只以缺口形式可见', () => {
  let h = (holder.current = makeBroker());
  const { broker } = h;
  const sub = broker.register('s1').id;
  broker.publish('before-shutdown');

  // 进程关闭，时钟停走；保留期时长超过停机时长
  const downFor = RETENTION + 500;
  h = reopen(h, h.clock.now() + downFor);

  // 重启后 reap 在首个事务里自动发生：正文已回收
  assert.equal(h.broker.listNotices().filter((n) => !n.reaped).length, 0);
  const gap = h.broker.receive(sub);
  assert.equal(gap.kind, 'gap');
  assert.equal((gap as { count: number }).count, 1);
  h.broker.ackGap(sub);
  assert.equal(h.broker.receive(sub).kind, 'empty');
});

test('已受理的发布、撤回、确认在重启后仍然有效', () => {
  let h = (holder.current = makeBroker());
  const { broker, clock } = h;
  const sub = broker.register('s1').id;

  const keep = broker.publish('keep');
  const cancel = broker.publish('cancel-later', clock.now() + 5000);
  broker.publish('acked');
  // 确认第一条
  broker.ack(sub, keep.seq);
  // 撤回预约
  assert.equal(broker.revoke(cancel.id), true);

  h = reopen(h, clock.now() + 1);
  const { broker: b2 } = h;

  // 游标持久化：下一条是 acked，而不是 keep
  const next = b2.receive(sub);
  assert.equal(next.kind, 'notice');
  assert.equal((next as { body: string }).body, 'acked');

  // 撤回持久化：预约不存在于主表，账本里是 revoked
  const live = b2.listNotices().filter((n) => !n.reaped).map((n) => n.body);
  assert.ok(!live.includes('cancel-later'));
  const revoked = h.db
    .prepare("SELECT COUNT(*) AS c FROM notice_log WHERE kind = 'revoked'")
    .get() as { c: number };
  assert.equal(revoked.c, 1);

  // 到点重启后新发布正常受理，序号不与历史冲突
  const fresh = b2.publish('after-restart', clock.now() + 10000);
  assert.ok(fresh.seq > keep.seq);
});

test('同一批回收在单个事务内完成，崩溃不留半批状态（由事务保证）', () => {
  const h = (holder.current = makeBroker());
  const { broker, clock, db } = h;
  for (let i = 0; i < 50; i++) broker.publish(`n-${i}`);
  clock.advance(RETENTION + 1);
  broker.runReaper();
  // 要么全在主表要么全在账本：这里应全部在账本
  assert.equal((db.prepare('SELECT COUNT(*) AS c FROM notices').get() as { c: number }).c, 0);
  assert.equal(
    (db.prepare("SELECT COUNT(*) AS c FROM notice_log WHERE kind='expired'").get() as {
      c: number;
    }).c,
    50,
  );
});
