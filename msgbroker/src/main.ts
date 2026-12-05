import { parseArgs } from 'node:util';
import { openDatabase } from './db.js';
import { Broker } from './broker.js';
import { FakeClock, SystemClock, type Clock } from './clock.js';
import { createBrokerServer } from './server.js';

const { values } = parseArgs({
  options: {
    port: { type: 'string', default: process.env.PORT ?? '8080' },
    db: { type: 'string', default: process.env.DB_PATH ?? './data/broker.sqlite' },
    'retention-ms': {
      type: 'string',
      default: process.env.RETENTION_MS ?? '86400000', // 默认保留 24 小时
    },
    'fake-clock': { type: 'boolean', default: false },
    'start-time': { type: 'string', default: process.env.START_TIME },
  },
});

const retentionMs = Number(values['retention-ms']);
if (!Number.isInteger(retentionMs) || retentionMs <= 0) {
  throw new Error('--retention-ms 必须是正整数毫秒');
}

const clock: Clock = values['fake-clock']
  ? new FakeClock(
      values['start-time'] !== undefined
        ? Number(values['start-time'])
        : Date.now(),
    )
  : new SystemClock();

const db = openDatabase(values.db as string);
const broker = new Broker(db, clock, { retentionMs });
const server = createBrokerServer(broker, values['fake-clock'] ? (clock as FakeClock) : null);

const port = Number(values.port);
server.listen(port, () => {
  console.log(JSON.stringify({
    msg: '消息代理已启动',
    port,
    db: values.db,
    retentionMs,
    clock: values['fake-clock'] ? 'fake（可控，用 POST /admin/advance 推进）' : 'system',
    now: clock.now(),
  }, null, 2));
});

const shutdown = (): void => {
  // 先把所有挂起的限时等待立刻释放为空、撤销到点定时器，再关监听与数据库。
  broker.close();
  server.close(() => {
    db.close();
    process.exit(0);
  });
};
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
