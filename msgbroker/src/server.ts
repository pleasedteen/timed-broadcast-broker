import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import type { Broker } from './broker.js';
import type { FakeClock } from './clock.js';

/**
 * 极简 HTTP 接口（无第三方依赖）。所有请求/响应均为 JSON。
 *
 * 发布者：
 *   POST /publish                 { body, deliverAt? }          即时/预约发布
 *   POST /notices/:id/revoke      {}                            到点前撤回预约
 * 订阅者（值班终端/巡检程序）：
 *   POST /subscribe               { id? }                       登记订阅
 *   POST /subscribe/:id/receive   { waitMs? }                   领取下一条（可选限时等待）
 *   POST /subscribe/:id/ack       { seq }                       确认通知
 *   POST /subscribe/:id/ack-gap   {}                            确认连续缺口
 * 管理：
 *   GET  /notices                                               查看全部通知与账本
 *   GET  /subscriptions                                         查看订阅状态
 *   POST /admin/reap              {}                            立即执行回收
 *   POST /admin/advance           { ms } / { now }              仅可控时钟模式可用
 */
export function createBrokerServer(broker: Broker, clock: FakeClock | null): Server {
  return createServer((req, res) => {
    handle(req, res, broker, clock).catch((err: unknown) => {
      sendError(res, 400, err instanceof Error ? err.message : String(err));
    });
  });
}

async function handle(
  req: IncomingMessage,
  res: ServerResponse,
  broker: Broker,
  clock: FakeClock | null,
): Promise<void> {
  const url = new URL(req.url ?? '/', 'http://localhost');
  const path = url.pathname.replace(/\/+$/, '') || '/';
  const method = req.method ?? 'GET';

  if (method === 'GET' && path === '/health') {
    sendJson(res, 200, {
      ok: true,
      now: clock ? clock.now() : Date.now(),
      clock: clock ? 'fake' : 'system',
      retentionMs: broker.retentionMs,
    });
    return;
  }

  if (method === 'GET' && path === '/notices') {
    sendJson(res, 200, { notices: broker.listNotices() });
    return;
  }

  if (method === 'GET' && path === '/subscriptions') {
    sendJson(res, 200, { subscriptions: broker.listSubscriptions() });
    return;
  }

  if (method !== 'POST') {
    sendError(res, 404, `没有该接口: ${method} ${path}`);
    return;
  }

  const body = await readJson(req);

  if (path === '/publish') {
    const bodyText = body?.body;
    if (typeof bodyText !== 'string' || bodyText.length === 0) {
      throw new Error('字段 body 为必填非空字符串');
    }
    const deliverAt =
      body.deliverAt === undefined ? undefined : Number(body.deliverAt);
    sendJson(res, 200, broker.publish(bodyText, deliverAt));
    return;
  }

  if (path === '/subscribe') {
    sendJson(res, 200, broker.register(typeof body?.id === 'string' ? body.id : undefined));
    return;
  }

  if (path === '/admin/reap') {
    sendJson(res, 200, { reaped: broker.runReaper() });
    return;
  }

  if (path === '/admin/advance') {
    if (!clock) throw new Error('服务未以可控时钟模式启动（--fake-clock）');
    if (typeof body?.ms === 'number') clock.advance(Number(body.ms));
    else if (typeof body?.now === 'number') clock.set(Number(body.now));
    else throw new Error('需要字段 ms（推进毫秒数）或 now（绝对时间戳）');
    sendJson(res, 200, { now: clock.now() });
    return;
  }

  let m = path.match(/^\/notices\/([^/]+)\/revoke$/);
  if (m) {
    const ok = broker.revoke(decodeURIComponent(m[1] as string));
    sendJson(res, 200, { revoked: ok });
    return;
  }

  m = path.match(/^\/subscribe\/([^/]+)\/receive$/);
  if (m) {
    const subId = decodeURIComponent(m[1] as string);
    const waitMs = body?.waitMs === undefined ? 0 : Number(body.waitMs);
    if (!Number.isInteger(waitMs) || waitMs < 0) {
      throw new Error('字段 waitMs 必须是非负整数毫秒');
    }
    if (waitMs === 0) {
      sendJson(res, 200, broker.receive(subId));
      return;
    }
    await waitAndRespond(res, broker, subId, waitMs);
    return;
  }

  m = path.match(/^\/subscribe\/([^/]+)\/ack$/);
  if (m) {
    const seq = Number(body?.seq);
    if (!Number.isInteger(seq)) throw new Error('字段 seq 必须是整数');
    sendJson(res, 200, broker.ack(decodeURIComponent(m[1] as string), seq));
    return;
  }

  m = path.match(/^\/subscribe\/([^/]+)\/ack-gap$/);
  if (m) {
    sendJson(res, 200, broker.ackGap(decodeURIComponent(m[1] as string)));
    return;
  }

  sendError(res, 404, `没有该接口: ${method} ${path}`);
}

function readJson(req: IncomingMessage): Promise<Record<string, unknown>> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    req.on('data', (c: Buffer) => chunks.push(c));
    req.on('end', () => {
      if (chunks.length === 0) return resolve({});
      try {
        resolve(JSON.parse(Buffer.concat(chunks).toString('utf8')) as Record<string, unknown>);
      } catch (err) {
        reject(new Error(`请求体不是合法 JSON: ${(err as Error).message}`));
      }
    });
    req.on('error', reject);
  });
}

function sendJson(res: ServerResponse, status: number, payload: unknown): void {
  const text = JSON.stringify(payload, null, 2);
  res.writeHead(status, { 'content-type': 'application/json; charset=utf-8' });
  res.end(text);
}

function sendError(res: ServerResponse, status: number, message: string): void {
  sendJson(res, status, { error: message });
}

/**
 * 限时等待后回包。等待期间连接断开（响应流的 close 且尚未回包）立刻取消等待、
 * 释放定时器与全局唤醒登记；服务关停时 broker.close() 也会让等待立即兑现为空。
 * 超时/收到内容一律以 200 回包（超时就是 { kind: 'empty' }）。
 */
async function waitAndRespond(
  res: ServerResponse,
  broker: Broker,
  subscriberId: string,
  waitMs: number,
): Promise<void> {
  const abort = new AbortController();
  // 用响应的 close：请求体已读完后 req 的 close 可能已触发，不能用来判断断线。
  // 响应流正常结束时 writableEnded 已为 true，不会误判。
  const onClose = (): void => {
    if (!res.writableEnded) abort.abort();
  };
  res.once('close', onClose);
  const handle = broker.receiveWait(subscriberId, waitMs, abort.signal);
  try {
    const result = await handle.result;
    // 连接已断开/已回包就不再写；handle 已在 aborted 时以空结果收尾。
    if (!res.writableEnded && !abort.signal.aborted) sendJson(res, 200, result);
  } finally {
    res.removeListener('close', onClose);
  }
}
