import { test } from 'node:test';
import assert from 'node:assert/strict';
import type { DeliverResult } from '../src/types.js';
import { autoCleanup, makeBroker, RETENTION, T0 } from './helpers.js';

const holder = autoCleanup();

function asNotice(r: DeliverResult): { seq: number; body: string } {
  assert.equal(r.kind, 'notice');
  return r as unknown as { seq: number; body: string };
}

/** 等一小段真实时间，让异步等待有机会推进。 */
function tick(ms = 0): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

test('带 waitMs：一开始就有可领通知/冻结缺口时照常立即返回，不挂起', async () => {
  const h = (holder.current = makeBroker());
  const { broker } = h;
  const sub = broker.register('s1').id;
  broker.publish('ready');

  const handle = broker.receiveWait(sub, 60_000);
  const result = await handle.result;
  assert.equal(result.kind, 'notice');
  assert.equal(broker.pendingWaitCount(), 0);

  // 冻结缺口也立即返回 gap（g 登记于 T0，窗口起点之前的三条都算进缺口）
  const g = broker.register('s2').id;
  broker.publish('will-expire');
  const p = broker.publish('will-expire-2');
  h.clock.advance(RETENTION + 1);
  broker.runReaper();
  assert.equal(broker.receive(g).kind, 'gap');
  const gap = await broker.receiveWait(g, 60_000).result;
  assert.equal(gap.kind, 'gap');
  assert.equal((gap as { count: number }).count, 3); // ready + will-expire + will-expire-2
  assert.ok(p.seq > 0);
});

test('即时发布提交后唤醒等待请求，各订阅按自己的游标领取', async () => {
  const h = (holder.current = makeBroker());
  const { broker } = h;

  const a = broker.register('A').id;
  const b = broker.register('B').id;
  broker.publish('first');
  // 两个订阅各自确认 first，追平后再等待新内容
  for (const s of [a, b]) broker.ack(s, asNotice(broker.receive(s)).seq);

  const wa = broker.receiveWait(a, 60_000);
  const wb = broker.receiveWait(b, 60_000);
  assert.equal(broker.pendingWaitCount(), 2);

  broker.publish('second');
  const ra = await wa.result;
  const rb = await wb.result;
  assert.equal((ra as { body: string }).body, 'second');
  assert.equal((rb as { body: string }).body, 'second');
  assert.equal(broker.pendingWaitCount(), 0);

  // 各自游标独立：A 确认第二条，B 不确认，再发第三条；B 等待时先重投 second
  broker.ack(a, (ra as { seq: number }).seq);
  broker.publish('third');
  const ra2 = await broker.receiveWait(a, 60_000).result;
  assert.equal((ra2 as { body: string }).body, 'third');
  const rb2 = await broker.receiveWait(b, 60_000).result;
  assert.equal((rb2 as { body: string }).body, 'second'); // B 未确认，原样重投
});

test('预约到点由可控时钟唤醒；同一到点时刻只登记一个定时器', async () => {
  const h = (holder.current = makeBroker());
  const { broker, clock } = h;

  const a = broker.register('A').id;
  const b = broker.register('B').id;
  broker.publish('future', T0 + 5000);

  const wa = broker.receiveWait(a, 60_000);
  const wb = broker.receiveWait(b, 60_000);
  assert.equal(broker.pendingWaitCount(), 2);
  // 两个等待都指向同一个到点时刻，只应有一个唤醒登记
  assert.equal(clock.scheduledTimes().length, 1);
  assert.equal(clock.scheduledTimes()[0], T0 + 5000);

  clock.advance(4999);
  assert.equal(broker.pendingWaitCount(), 2); // 还没到点
  await tick();
  assert.equal(broker.pendingWaitCount(), 2);

  clock.advance(1); // 到点
  const [ra, rb] = await Promise.all([wa.result, wb.result]);
  assert.equal(ra.kind, 'notice');
  assert.equal(rb.kind, 'notice');
  assert.equal(broker.pendingWaitCount(), 0);
  assert.deepEqual(clock.scheduledTimes(), []);
});

test('撤回预约不投递：唤醒后重新收缩到次早时刻，不会误触发', async () => {
  const h = (holder.current = makeBroker());
  const { broker, clock } = h;
  const sub = broker.register('s').id;

  const early = broker.publish('early', T0 + 3000);
  broker.publish('later', T0 + 9000);
  const w = broker.receiveWait(sub, 60_000);
  assert.equal(clock.scheduledTimes()[0], T0 + 3000);

  assert.equal(broker.revoke(early.id), true);
  await tick();
  // 撤回后最早的登记应收缩到 later 的到点时刻
  assert.deepEqual(clock.scheduledTimes(), [T0 + 9000]);
  assert.equal(broker.pendingWaitCount(), 1);

  // 推进到被撤回时刻，不应投递任何东西
  clock.advance(3000);
  await tick();
  assert.equal(broker.pendingWaitCount(), 1);

  clock.advance(6000); // 到 later 的到点时刻
  const r = await w.result;
  assert.equal(r.kind, 'notice');
  assert.equal((r as { body: string }).body, 'later');
});

test('超时按请求实际耗时计，到点返回 empty', async () => {
  const h = (holder.current = makeBroker());
  const { broker } = h;
  const sub = broker.register('s').id;

  const start = performance.now();
  const r = await broker.receiveWait(sub, 120).result;
  const elapsed = performance.now() - start;
  assert.equal(r.kind, 'empty');
  assert.ok(elapsed >= 110, `应至少等待约 120ms，实际 ${elapsed.toFixed(1)}ms`);
  assert.equal(broker.pendingWaitCount(), 0);
  assert.equal(broker.hasPendingWake(), false);
});

test('连接断开/取消：AbortSignal 或 cancel 立即释放等待资源并返回 empty', async () => {
  const h = (holder.current = makeBroker());
  const { broker, clock } = h;
  const sub = broker.register('s').id;

  // cancel()
  const h1 = broker.receiveWait(sub, 60_000);
  broker.publish('x', T0 + 5000); // 让等待登记一个到点定时器
  assert.equal(broker.pendingWaitCount(), 1);
  h1.cancel();
  assert.equal((await h1.result).kind, 'empty');
  assert.equal(broker.pendingWaitCount(), 0);
  assert.deepEqual(clock.scheduledTimes(), []); // 释放后定时器一并撤销

  // AbortSignal
  const ac = new AbortController();
  const h2 = broker.receiveWait(sub, 60_000, ac.signal);
  assert.equal(broker.pendingWaitCount(), 1);
  ac.abort();
  assert.equal((await h2.result).kind, 'empty');
  assert.equal(broker.pendingWaitCount(), 0);
});

test('服务退出：broker.close() 立即兑现所有等待为空并撤销定时器', async () => {
  const h = (holder.current = makeBroker());
  const { broker, clock } = h;
  const a = broker.register('A').id;
  const b = broker.register('B').id;
  broker.publish('future', T0 + 5000);
  const wa = broker.receiveWait(a, 60_000);
  const wb = broker.receiveWait(b, 60_000);
  assert.equal(broker.pendingWaitCount(), 2);

  broker.close();
  const [ra, rb] = await Promise.all([wa.result, wb.result]);
  assert.equal(ra.kind, 'empty');
  assert.equal(rb.kind, 'empty');
  assert.equal(broker.pendingWaitCount(), 0);
  assert.equal(broker.hasPendingWake(), false);
  assert.deepEqual(clock.scheduledTimes(), []);
  // 关停后新的等待请求直接返回 empty
  assert.equal((await broker.receiveWait(a, 60_000).result).kind, 'empty');
});

test('空闲等待不占写事务、不周期查库：等待期间订阅行与库文件都不变化', async () => {
  const h = (holder.current = makeBroker());
  const { broker, db } = h;
  const sub = broker.register('s').id;

  const before = db
    .prepare('SELECT * FROM subscriptions WHERE id = ?')
    .get(sub) as Record<string, unknown>;

  const w = broker.receiveWait(sub, 300);
  // 开始等待后立即检查：should 处于等待、没有到点定时器（没有预约）
  assert.equal(broker.pendingWaitCount(), 1);
  assert.equal(broker.hasPendingWake(), false);

  // 等一段时间：期间不应产生任何写入（用 notice_log 计数与订阅行做观测）
  await tick(100);
  const during = db
    .prepare('SELECT * FROM subscriptions WHERE id = ?')
    .get(sub) as Record<string, unknown>;
  assert.deepEqual(during, before);
  const logCount = (
    db.prepare('SELECT COUNT(*) AS c FROM notice_log').get() as { c: number }
  ).c;
  assert.equal(logCount, 0);

  const r = await w.result;
  assert.equal(r.kind, 'empty'); // 300ms 内没有内容
});

test('等待中的请求仍按游标顺序领取：既有未确认内容会先重投', async () => {
  const h = (holder.current = makeBroker());
  const { broker } = h;
  const sub = broker.register('s').id;
  broker.publish('one');
  // 未确认地领取一次，带等待也应立刻拿到同一条（同一游标）
  const first = asNotice(broker.receive(sub));
  const res = await broker.receiveWait(sub, 60_000).result;
  assert.equal(res.kind, 'notice');
  assert.equal((res as { seq: number }).seq, first.seq);
});
