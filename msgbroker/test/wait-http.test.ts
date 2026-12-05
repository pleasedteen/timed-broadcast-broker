import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { connect } from 'node:net';
import type { AddressInfo } from 'node:net';
import { openDatabase } from '../src/db.js';
import { Broker } from '../src/broker.js';
import { FakeClock } from '../src/clock.js';
import { createBrokerServer } from '../src/server.js';
import { RETENTION, T0 } from './helpers.js';

const dir = mkdtempSync(join(tmpdir(), 'msgbroker-waithttp-'));
const dbPath = join(dir, 'wait.sqlite');
const clock = new FakeClock(T0);
const db = openDatabase(dbPath);
const broker = new Broker(db, clock, { retentionMs: RETENTION });
const server = createBrokerServer(broker, clock);

await new Promise<void>((resolve) => server.listen(0, resolve));
const port = (server.address() as AddressInfo).port;
const base = `http://127.0.0.1:${port}`;

after(async () => {
  broker.close();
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

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

/** 把订阅追平到当前末尾（新订阅会先看到保留期内的历史通知）。 */
async function drain(subId: string): Promise<void> {
  for (;;) {
    const r = await call('POST', `/subscribe/${subId}/receive`, {});
    if (r.body.kind === 'empty') return;
    if (r.body.kind === 'gap') {
      await call('POST', `/subscribe/${subId}/ack-gap`, {});
      continue;
    }
    await call('POST', `/subscribe/${subId}/ack`, { seq: r.body.seq });
  }
}

/** 直接用带 Content-Length 的原始 socket 发请求，方便中途断开连接。 */
function rawReceive(subId: string, waitMs: number): {
  socket: ReturnType<typeof connect>;
  response: Promise<string>;
} {
  const socket = connect(port, '127.0.0.1');
  const body = JSON.stringify({ waitMs });
  const response = new Promise<string>((resolve, reject) => {
    let buf = '';
    socket.setEncoding('utf8');
    socket.on('data', (c) => (buf += c));
    socket.on('end', () => resolve(buf));
    socket.on('close', () => resolve(buf));
    socket.on('error', reject);
  });
  socket.on('connect', () => {
    socket.write(
      `POST /subscribe/${subId}/receive HTTP/1.1\r\n` +
        `Host: 127.0.0.1\r\nContent-Type: application/json\r\n` +
        `Content-Length: ${Buffer.byteLength(body)}\r\nConnection: close\r\n\r\n` +
        body,
    );
  });
  return { socket, response };
}

test('HTTP 限时等待：无 waitMs 立即返回 empty；waitMs 超时返回 empty 且按实际耗时', async () => {
  await call('POST', '/subscribe', { id: 'timeout-sub' });

  // 不带 waitMs：立即 empty
  const r0 = await call('POST', '/subscribe/timeout-sub/receive', {});
  assert.equal(r0.body.kind, 'empty');

  // waitMs=150：等待后 empty，且确实等了约 150ms
  const start = performance.now();
  const r1 = await call('POST', '/subscribe/timeout-sub/receive', { waitMs: 150 });
  const elapsed = performance.now() - start;
  assert.equal(r1.status, 200);
  assert.equal(r1.body.kind, 'empty');
  assert.ok(elapsed >= 140, `应至少等待约 150ms，实际 ${elapsed.toFixed(1)}ms`);
  assert.equal(broker.pendingWaitCount(), 0);
});

test('HTTP 限时等待：归档的即时发布提交后唤醒等待连接', async () => {
  await call('POST', '/subscribe', { id: 'wake-sub' });

  // 发起一个长的等待请求，150ms 后 publish 触发唤醒
  const waitPromise = call('POST', '/subscribe/wake-sub/receive', { waitMs: 5000 });
  await sleep(150);
  assert.equal(broker.pendingWaitCount(), 1);

  const pub = await call('POST', '/publish', { body: '唤醒我' });
  assert.equal(pub.status, 200);

  const r = await waitPromise;
  assert.equal(r.status, 200);
  assert.equal(r.body.kind, 'notice');
  assert.equal(r.body.body, '唤醒我');
  assert.equal(broker.pendingWaitCount(), 0);
});

test('HTTP 限时等待：预约到点由可控时钟唤醒，撤回的原预约不投递', async () => {
  await call('POST', '/subscribe', { id: 'sched-sub' });
  await drain('sched-sub');

  const early = await call('POST', '/publish', {
    body: '会被撤回',
    deliverAt: T0 + 3000,
  });
  const keep = await call('POST', '/publish', {
    body: '到点送达',
    deliverAt: T0 + 9000,
  });
  assert.equal(early.body.status, 'scheduled');
  assert.equal(keep.body.status, 'scheduled');
  await call('POST', `/notices/${early.body.id}/revoke`, {});

  // 等待连接在时钟推进时被唤醒；同一到点时刻只登记一个定时器（可观测）
  const waitPromise = call('POST', '/subscribe/sched-sub/receive', { waitMs: 8000 });
  await sleep(100);
  assert.equal(broker.pendingWaitCount(), 1);

  await call('POST', '/admin/advance', { now: T0 + 4000 }); // 越过被撤回时刻
  await sleep(100);
  // 被撤回的预约不投递：仍应继续等待（尚未到 keep 的到点）
  assert.equal(broker.pendingWaitCount(), 1);

  await call('POST', '/admin/advance', { now: T0 + 9000 });
  const r = await waitPromise;
  assert.equal(r.body.kind, 'notice');
  assert.equal(r.body.body, '到点送达');
});

test('HTTP 限时等待：连接断开立即释放等待资源，不占用服务', async () => {
  await call('POST', '/subscribe', { id: 'drop-sub' });
  await drain('drop-sub');

  const { socket, response } = rawReceive('drop-sub', 30_000);
  await new Promise<void>((resolve) => socket.on('connect', () => resolve()));
  await sleep(80);
  assert.equal(broker.pendingWaitCount(), 1);

  socket.destroy(); // 客户端断开
  await response.catch(() => {});
  // 给服务端 close 事件一点时间传播
  await sleep(50);
  assert.equal(broker.pendingWaitCount(), 0);

  // 服务仍可用：别的订阅正常领取
  const ok = await call('GET', '/health');
  assert.equal(ok.body.ok, true);
  await call('POST', '/publish', { body: 'after-drop' });
  await call('POST', '/subscribe', { id: 'other' });
  const got: string[] = [];
  for (;;) {
    const r = await call('POST', '/subscribe/other/receive', {});
    if (r.body.kind === 'empty') break;
    if (r.body.kind === 'gap') {
      await call('POST', '/subscribe/other/ack-gap', {});
      continue;
    }
    got.push(r.body.body);
    await call('POST', '/subscribe/other/ack', { seq: r.body.seq });
  }
  // 新订阅会先补上保留期内的历史通知，其中包含断线后新发布的 after-drop
  assert.ok(got.includes('after-drop'));
});

test('HTTP 限时等待：非法 waitMs 返回 400', async () => {
  await call('POST', '/subscribe', { id: 'bad-sub' });
  const neg = await call('POST', '/subscribe/bad-sub/receive', { waitMs: -1 });
  assert.equal(neg.status, 400);
  assert.match(neg.body.error, /waitMs/);
  const frac = await call('POST', '/subscribe/bad-sub/receive', { waitMs: 1.5 });
  assert.equal(frac.status, 400);
});
