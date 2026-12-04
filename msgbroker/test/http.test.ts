import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { AddressInfo } from 'node:net';
import { openDatabase } from '../src/db.js';
import { Broker } from '../src/broker.js';
import { FakeClock } from '../src/clock.js';
import { createBrokerServer } from '../src/server.js';
import { RETENTION, T0 } from './helpers.js';

const dir = mkdtempSync(join(tmpdir(), 'msgbroker-http-'));
const dbPath = join(dir, 'http.sqlite');
const clock = new FakeClock(T0);
const db = openDatabase(dbPath);
const broker = new Broker(db, clock, { retentionMs: RETENTION });
const server = createBrokerServer(broker, clock);

await new Promise<void>((resolve) => server.listen(0, resolve));
const port = (server.address() as AddressInfo).port;
const base = `http://127.0.0.1:${port}`;

after(async () => {
  await new Promise<void>((resolve) => server.close(() => resolve()));
  db.close();
  rmSync(dir, { recursive: true, force: true });
});

async function call(
  method: string,
  path: string,
  payload?: unknown,
): Promise<{ status: number; body: any }> {
  const res = await fetch(base + path, {
    method,
    headers: { 'content-type': 'application/json' },
    body: payload === undefined ? undefined : JSON.stringify(payload),
  });
  const body = await res.json();
  return { status: res.status, body };
}

test('HTTP 全链路：发布→订阅→领取→确认→预约到点→过期缺口→推进时钟', async () => {
  // 即时发布
  const p1 = await call('POST', '/publish', { body: '机房空调维护' });
  assert.equal(p1.status, 200);
  assert.equal(p1.body.status, 'active');

  // 预约发布 + 撤回
  const sched = await call('POST', '/publish', {
    body: '预约停电',
    deliverAt: T0 + 60_000,
  });
  assert.equal(sched.body.status, 'scheduled');
  const revoked = await call('POST', `/notices/${sched.body.id}/revoke`, {});
  assert.equal(revoked.body.revoked, true);

  // 登记订阅并领取
  const reg = await call('POST', '/subscribe', { id: 'terminal-1' });
  assert.equal(reg.status, 200);
  const r1 = await call('POST', '/subscribe/terminal-1/receive', {});
  assert.equal(r1.body.kind, 'notice');
  assert.equal(r1.body.body, '机房空调维护');
  // 未确认前重投同一条
  const r1b = await call('POST', '/subscribe/terminal-1/receive', {});
  assert.equal(r1b.body.seq, r1.body.seq);
  const ack = await call('POST', '/subscribe/terminal-1/ack', { seq: r1.body.seq });
  assert.equal(ack.status, 200);

  // 再发一条但故意不确认，留给后面过期产生缺口
  const unacked = await call('POST', '/publish', { body: '未确认通知' });
  assert.equal(unacked.status, 200);
  const unackedRecv = await call('POST', '/subscribe/terminal-1/receive', {});
  assert.equal(unackedRecv.body.body, '未确认通知');
  // 不调用 ack：重投仍是同一条
  const redeliver = await call('POST', '/subscribe/terminal-1/receive', {});
  assert.equal(redeliver.body.seq, unackedRecv.body.seq);

  // 可控时钟：推进到保留期之后，未确认的通知过期，订阅先看到缺口
  await call('POST', '/admin/advance', { ms: RETENTION + 1 });
  const gap = await call('POST', '/subscribe/terminal-1/receive', {});
  assert.equal(gap.body.kind, 'gap');
  assert.equal(gap.body.count, 1);
  await call('POST', '/subscribe/terminal-1/ack-gap', {});

  // 新的即时消息在过期点之后发布，保留期重新起算，正常投递
  const p2 = await call('POST', '/publish', { body: '新通知' });
  assert.equal(p2.body.status, 'active');
  const r2 = await call('POST', '/subscribe/terminal-1/receive', {});
  assert.equal(r2.body.kind, 'notice');
  assert.equal(r2.body.body, '新通知');

  // 管理视图与健康检查
  const notices = await call('GET', '/notices');
  assert.equal(notices.status, 200);
  assert.ok(Array.isArray(notices.body.notices));
  const health = await call('GET', '/health');
  assert.equal(health.body.ok, true);

  // 错误路径：未知订阅
  const bad = await call('POST', '/subscribe/nope/receive', {});
  assert.equal(bad.status, 400);
  assert.match(bad.body.error, /未知订阅/);
});
