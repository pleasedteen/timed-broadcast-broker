import { test } from 'node:test';
import assert from 'node:assert/strict';
import type { DeliverResult } from '../src/types.js';
import { autoCleanup, makeBroker, RETENTION } from './helpers.js';

const holder = autoCleanup();

function asNotice(r: DeliverResult): { seq: number; body: string } {
  assert.equal(r.kind, 'notice');
  return r as unknown as { seq: number; body: string };
}

test('未确认且未过期的通知断线重连后原样重投，确认后才推进', () => {
  const h = (holder.current = makeBroker());
  const { broker } = h;
  const sub = broker.register('s1').id;

  broker.publish('m1');
  broker.publish('m2');

  const first = asNotice(broker.receive(sub));
  assert.equal(first.body, 'm1');
  // 不确认，再次领取仍是同一条（至少一次投递）
  const redeliver = asNotice(broker.receive(sub));
  assert.equal(redeliver.seq, first.seq);

  broker.ack(sub, first.seq);
  assert.equal(asNotice(broker.receive(sub)).body, 'm2');
});

test('轮到的通知过期：先报连续缺口范围与准确条数，确认后才能继续', () => {
  const h = (holder.current = makeBroker());
  const { broker, clock } = h;
  const sub = broker.register('s1').id;

  const p1 = broker.publish('expiring-1');
  const p2 = broker.publish('expiring-2');
  const p3 = broker.publish('expiring-3');

  // 订阅一直不确认；推进到前三条过保留期之后，再发第四条（它的保留期重新起算）
  clock.advance(RETENTION + 1);
  const alive = broker.publish('alive');
  broker.runReaper();

  const gap = broker.receive(sub);
  assert.equal(gap.kind, 'gap');
  assert.deepEqual(gap, {
    kind: 'gap',
    fromSeq: p1.seq,
    toSeq: p3.seq,
    count: 3,
  });

  // 缺口未确认时，不能确认后面的通知，也领不到 alive
  assert.throws(() => broker.ack(sub, alive.seq), /缺口/);
  assert.deepEqual(broker.receive(sub), gap); // 重复领取仍是同一份冻结缺口

  broker.ackGap(sub);
  const next = asNotice(broker.receive(sub));
  assert.equal(next.seq, alive.seq);
  assert.equal(next.body, 'alive');
});

test('缺口确认只推进到那次看到的末尾：确认后才变长的缺口留到下一轮', () => {
  const h = (holder.current = makeBroker());
  const { broker, clock } = h;
  const sub = broker.register('s1').id;

  const p1 = broker.publish('old-1');
  const p2 = broker.publish('old-2');
  clock.advance(RETENTION + 1);
  // 此时 p1/p2 过期；mid 在过期点之后发布，此刻还活着
  const mid = broker.publish('mid');
  broker.runReaper();

  // 领取并冻结缺口 [p1, p2]，但先不确认
  const gap = broker.receive(sub);
  assert.equal(gap.kind, 'gap');
  assert.equal((gap as { count: number }).count, 2);

  // 缺口挂起期间 mid 也过期了
  clock.advance(RETENTION + 1);
  broker.runReaper();

  // 确认旧缺口：游标只推进到 p2，不吞掉后来变长的部分
  broker.ackGap(sub);

  const gap2 = broker.receive(sub);
  assert.equal(gap2.kind, 'gap');
  assert.deepEqual(gap2, {
    kind: 'gap',
    fromSeq: mid.seq,
    toSeq: mid.seq,
    count: 1,
  });
  broker.ackGap(sub);
  assert.equal(broker.receive(sub).kind, 'empty');
});

test('活通知把过期段隔开时，缺口分段报告', () => {
  const h = (holder.current = makeBroker());
  const { broker, clock } = h;
  const sub = broker.register('s1').id;

  broker.publish('gone'); // 即将过期
  clock.advance(RETENTION + 1);
  const keeper = broker.publish('keeper'); // 在过期点之后发布，不会被这轮回收
  broker.runReaper(); // 只有 gone 过期

  const gap = broker.receive(sub);
  assert.equal((gap as { count: number }).count, 1);
  broker.ackGap(sub);

  const n = asNotice(broker.receive(sub));
  assert.equal(n.seq, keeper.seq);
});
