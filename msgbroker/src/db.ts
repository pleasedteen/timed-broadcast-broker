import { DatabaseSync } from 'node:sqlite';
import { mkdirSync } from 'node:fs';
import { dirname } from 'node:path';

/**
 * 打开/创建 SQLite 数据库并初始化表结构。
 * 全部状态只落在这一个文件里，进程重启后已确认的发布、撤回、确认依旧有效。
 */
export function openDatabase(path: string): DatabaseSync {
  if (path !== ':memory:') {
    mkdirSync(dirname(path), { recursive: true });
  }
  const db = new DatabaseSync(path);
  // WAL 保证写入持久且并发读不阻塞；NORMAL 在 WAL 下足够安全且更快。
  db.exec('PRAGMA journal_mode=WAL;');
  db.exec('PRAGMA synchronous=NORMAL;');
  db.exec('PRAGMA foreign_keys=ON;');
  db.exec(SCHEMA);
  return db;
}

const SCHEMA = `
CREATE TABLE IF NOT EXISTS meta (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
);

-- 通知主表。仍在保留期内的通知（active / scheduled / revoked 中前两种）都在这里。
-- seq 是代理受理顺序的单调递增整数，也是通知的对外身份；撤回成功的通知立即删除。
CREATE TABLE IF NOT EXISTS notices (
  id         TEXT PRIMARY KEY,
  seq        INTEGER NOT NULL UNIQUE,
  body       TEXT NOT NULL,
  publish_at INTEGER NOT NULL,  -- 受理时刻，deliver_at 相同时的第二排序键
  deliver_at INTEGER NOT NULL,  -- 可投递时刻，第一排序键
  expires_at INTEGER NOT NULL,  -- deliver_at + 保留时长
  status     TEXT NOT NULL CHECK (status IN ('active','scheduled','revoked'))
);

CREATE INDEX IF NOT EXISTS idx_notices_delivery
  ON notices (deliver_at, publish_at, seq);
CREATE INDEX IF NOT EXISTS idx_notices_expires ON notices (expires_at);

-- 订阅（值班终端 / 巡检程序各一个）。
-- 游标是全局投递序列中的一个不可变键元组 (cur_deliver_at, cur_publish_at, cur_seq)，
-- 下一条 = 键元组严格大于游标的第一个序列元素。
CREATE TABLE IF NOT EXISTS subscriptions (
  id                  TEXT PRIMARY KEY,
  cur_deliver_at      INTEGER NOT NULL DEFAULT 0,
  cur_publish_at      INTEGER NOT NULL DEFAULT 0,
  cur_seq             INTEGER NOT NULL DEFAULT 0,
  pending_from_seq    INTEGER,  -- 冻结的缺口：起点 seq
  pending_to_seq      INTEGER,  -- 冻结的缺口：末端 seq
  pending_count       INTEGER,  -- 冻结的缺口：准确条数
  pending_to_deliver  INTEGER,  -- 缺口末端的键元组（ackGap 时把游标推进到这里）
  pending_to_publish  INTEGER,
  created_at          INTEGER NOT NULL
);

-- 回收账本：通知过保留期后，主表记录被删除，只在这里留一条轻量账本，
-- 供长期离线的订阅补算连续缺口。撤回（revoked）也留痕供管理查看，
-- 但不进入投递序列、不参与缺口计算。
-- 写入量按“通知条数”计，与订阅数量无关。
CREATE TABLE IF NOT EXISTS notice_log (
  seq        INTEGER PRIMARY KEY,
  kind       TEXT NOT NULL CHECK (kind IN ('expired','revoked')),
  publish_at INTEGER NOT NULL,
  deliver_at INTEGER NOT NULL,
  expires_at INTEGER NOT NULL,
  reaped_at  INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_log_delivery
  ON notice_log (deliver_at, publish_at, seq);
`;

/** 读取一个 meta 值。 */
export function getMeta(db: DatabaseSync, key: string): string | undefined {
  const row = db.prepare('SELECT value FROM meta WHERE key = ?').get(key) as
    | { value: string }
    | undefined;
  return row?.value;
}

/** 写一个 meta 值（UPSERT）。 */
export function setMeta(db: DatabaseSync, key: string, value: string): void {
  db.prepare(
    `INSERT INTO meta(key, value) VALUES(?, ?)
     ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
  ).run(key, value);
}
