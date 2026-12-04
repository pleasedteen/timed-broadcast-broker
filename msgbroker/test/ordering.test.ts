import { test } from 'node:test';
import assert from 'node:assert/strict';
import { autoCleanup, drainNotices, makeBroker, RETENTION, T0 } from './helpers.js';

const holder = autoCleanup();

test('即时发布：所有订阅按同一全局顺序收消息，时刻相同按受理先后', () => {
  const h = (holder.current = makeBroker());
  const { broker } = h;

  const a = broker.register('terminal-A').id;
  const p1 = broker.publish('n1'); // deliver_at = T0
  const p2 = broker.publish('n2'); // deliver_at = T0
  const p3 = broker.publish('n3');
  const b = broker.register('inspector-B').id; // 后登记，也从保留期内最早一条读

  assert.deepEqual(drainNotices(broker, a), ['n1', 'n2', 'n3']);
  assert.deepEqual(drainNotices(broker, b), ['n1', 'n2', 'n3']);
  assert.ok(p1.seq < p2.seq && p2.seq < p3.seq);
});

test('预约发布：到点前不可领，到点后按可投递时刻排序（可早于后受理的即时消息）', () => {
  const h = (holder.current = makeBroker());
  const { broker, clock } = h;

  const sub = broker.register('s1').id;

  // 先受理一条 T0+5000 的预约，再受理即时消息（T0）。
  broker.publish('scheduled-future', T0 + 5000);
  broker.publish('immediate-now');
  assert.deepEqual(drainNotices(broker, sub), ['immediate-now']);

  // 未到点领取为空
  clock.advance(4999);
  assert.equal(broker.receive(sub).kind, 'empty');

  // 到点激活，顺序位置正确
  clock.advance(1);
  assert.deepEqual(drainNotices(broker, sub), ['scheduled-future']);

  // 再发一条 deliver_at 相同的预约，受理先后决定次序
  clock.set(T0 + 10000);
  broker.publish('same-time-1', T0 + 20000);
  broker.publish('same-time-2', T0 + 20000);
  clock.set(T0 + 20000);
  assert.deepEqual(drainNotices(broker, sub), ['same-time-1', 'same-time-2']);
});

test('撤回：到点前可撤回且成功后不占投递序列位置；到点后不可撤回', () => {
  const h = (holder.current = makeBroker());
  const { broker, clock } = h;
  const sub = broker.register('s1').id;

  const scheduled = broker.publish('will-cancel', T0 + 5000);
  broker.publish('keep-1');
  assert.equal(broker.revoke(scheduled.id), true);
  // 幂等/重复撤回：已删除，返回 false
  assert.equal(broker.revoke(scheduled.id), false);

  assert.deepEqual(drainNotices(broker, sub), ['keep-1']);

  // 到点后的预约不能撤回
  const s2 = broker.publish('cannot-cancel', clock.now() + 1000);
  clock.advance(1000);
  assert.equal(broker.revoke(s2.id), false);
  assert.deepEqual(drainNotices(broker, sub), ['cannot-cancel']);

  // 撤回记录留在 revoked 账本，但不进序列、不产生缺口
  const logs = h.db
    .prepare("SELECT seq, kind FROM notice_log WHERE kind = 'revoked'")
    .all() as { seq: number; kind: string }[];
  assert.equal(logs.length, 1);
  assert.equal(logs[0]!.seq, scheduled.seq);
  assert.equal(broker.receive(sub).kind, 'empty');
});

test('新订阅从登记时仍在保留期内的最早一条开始，更早的已过期内容不补', () => {
  const h = (holder.current = makeBroker());
  const { broker, clock } = h;

  broker.publish('old'); // T0 发布，T0+RETENTION 过期
  clock.advance(RETENTION + 1);
  broker.publish('fresh'); // 仍在保留期
  const sub = broker.register('late').id;

  assert.deepEqual(drainNotices(broker, sub), ['fresh']);
});

test('边界：通知恰在登记时刻过期时，新订阅不会先收到缺口', () => {
  const h = (holder.current = makeBroker());
  const { broker, clock } = h;

  broker.publish('boundary-old'); // deliver T0，expires T0+RETENTION
  clock.advance(RETENTION); // now 恰好等于 expires_at
  const reaped = broker.runReaper();
  assert.equal(reaped, 1);
  broker.publish('fresh');

  const sub = broker.register('late').id;
  const first = broker.receive(sub);
  assert.equal(first.kind, 'notice');
  assert.equal((first as { body: string }).body, 'fresh');
});

test('新订阅登记后，登记时存在的远期预约通知到点仍会送达', () => {
  const h = (holder.current = makeBroker());
  const { broker, clock } = h;

  broker.publish('future', T0 + 30000);
  const sub = broker.register('s').id;
  assert.equal(broker.receive(sub).kind, 'empty');
  clock.set(T0 + 30000);
  assert.deepEqual(drainNotices(broker, sub), ['future']);
});

test('空系统登记订阅后领取为空', () => {
  const h = (holder.current = makeBroker());
  const sub = h.broker.register('empty').id;
  assert.equal(h.broker.receive(sub).kind, 'empty');
});
