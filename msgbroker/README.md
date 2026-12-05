# 本地消息代理：机房维护通知广播

把机房维护通知广播给值班终端和巡检程序的本地代理。多个发布者可以即时发布或预约发布；
预约通知到点才能领取、到点前可以撤回；所有订阅按同一条全局顺序消费，各自独立确认，
断线重连从最后确认位置续读，过期通知按统一保留期回收，回收成本与离线订阅数无关。

- 语言/运行时：TypeScript + Node.js（要求 Node ≥ 22.13，使用内置 `node:sqlite`，**运行期零第三方依赖**）
- 存储：本地 SQLite 单文件（WAL 模式），所有发布、撤回、确认、回收均落盘
- 测试：内置 `node:test` + 可控假时钟，`npm test` 一条命令跑完

## 快速开始

```bash
npm install          # 依赖安装（仅 typescript / tsx / 类型定义，用于开发与测试）
npm test             # 类型检查 + 全部测试，通常 1 秒内完成，远低于 80 秒预算
npm start            # 启动服务，默认 http://127.0.0.1:8080，数据在 ./data/broker.sqlite
```

启动参数（均可省略，括号内为对应环境变量）：

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--port` (`PORT`) | `8080` | HTTP 端口 |
| `--db` (`DB_PATH`) | `./data/broker.sqlite` | SQLite 文件路径，目录自动创建 |
| `--retention-ms` (`RETENTION_MS`) | `86400000`（24h） | 统一保留时长，毫秒，从每条通知的可投递时刻起算 |
| `--fake-clock` | 关 | 可控时钟模式，测试/演示用，用 `/admin/advance` 拨时间 |
| `--start-time` | 当前时间 | 可控时钟的起始毫秒时间戳 |

生产模式直接 `npm start` 即可（墙上时钟）。本地演示/验收建议用可控时钟：

```bash
npm start -- --fake-clock --start-time 1000000000000 --retention-ms 10000 --port 8080
```

## 接口（HTTP + JSON）

### 发布者

**`POST /publish`** — 即时或预约发布
```json
// 即时（省略 deliverAt 或给当前/过去时间）
{ "body": "3 号机房空调维护" }
// 预约（deliverAt 为毫秒时间戳，到点前状态为 scheduled，不可领取）
{ "body": "计划停电", "deliverAt": 1000000005000 }
```
响应：`{ id, seq, status, deliverAt, expiresAt }`，`seq` 是代理受理序号。

**`POST /notices/:id/revoke`** — 撤回预约
```json
{ "revoked": true }
```
仅未到点的预约可撤回；返回 `false` 表示不存在、已到点或已回收。撤回成功的通知立即删除，
**不进入投递序列、不占序列位置**（仅在内部账本留一条 `revoked` 供管理查看）。

### 订阅者（值班终端 / 巡检程序）

**`POST /subscribe`** — 登记订阅，可带 `{ "id": "terminal-1" }`，不带则自动生成 ID。
新订阅自动从「登记时仍在保留期内的最早一条」开始读。

**`POST /subscribe/:id/receive`** — 领取下一条，可带可选的 `waitMs` 限时等待。三种响应：

```json
{ "kind": "notice", "id": "...", "seq": 3, "body": "...",
  "publishAt": ..., "deliverAt": ..., "expiresAt": ... }
{ "kind": "gap", "fromSeq": 1, "toSeq": 4, "count": 4 }   // 连续缺口，先确认缺口
{ "kind": "empty" }                                        // 暂时没有可领内容
```

- 不带 `waitMs`（或 `waitMs: 0`）：与旧行为一致，立即返回。
- 带 `waitMs > 0`：**仅当此刻没有可领内容时才挂起等待**。若一开始就有可领通知
  （含未确认的重投）或已冻结的缺口，照常立即返回，不等待。
  - 即时发布提交后唤醒等待中的请求；
  - 预约到点由可控时钟/真实定时器唤醒（一旦到点即可领取，撤回的预约不投递）；
  - 等待满 `waitMs`（按请求实际耗时计）仍无内容则返回 `{"kind":"empty"}`；
  - 等待不占写事务、不周期查库，每次唤醒只重跑一次领取事务；
  - 连接断开或服务退出时立即释放等待资源并取消定时唤醒。
- 同一预约到点时刻的多个等待请求共用一次定时唤醒（内部只保留最早的一个定时器）。

**`POST /subscribe/:id/ack`** — 确认通知：`{ "seq": 3 }`。
未确认且未过期的通知下次 `receive` 原样重投（至少一次语义）；确认推进游标。

**`POST /subscribe/:id/ack-gap`** — 确认当前缺口。游标只推进到**那次领取时看到的缺口末尾**，
即使缺口后来继续变长，也不影响本次确认边界，新增部分下一轮再报。

### 管理 / 观测

- `GET /notices` — 主表通知 + 回收账本（`reaped: true` 为已回收条目）
- `GET /subscriptions` — 各订阅游标与待确认缺口状态
- `POST /admin/reap` — 立即执行一次回收，返回本次过期回收条数
- `POST /admin/advance` — 仅 `--fake-clock` 模式：`{ "ms": 5000 }` 相对推进，或 `{ "now": 1000000009000 }` 绝对拨时
- `GET /health` — 健康检查与当前时钟

错误统一返回 `400/404` 与 `{ "error": "..." }`。

## 端到端调用示例

```bash
B=http://127.0.0.1:8080
curl -s -X POST $B/publish -d '{"body":"空调维护"}'
curl -s -X POST $B/subscribe -d '{"id":"term-1"}'
curl -s -X POST $B/subscribe/term-1/receive -d '{}'
curl -s -X POST $B/subscribe/term-1/ack   -d '{"seq":1}'
# 可控时钟演示过期缺口
curl -s -X POST $B/admin/advance -d '{"ms":86400001}'
curl -s -X POST $B/subscribe/term-1/receive -d '{}'   # -> {"kind":"gap",...}
curl -s -X POST $B/subscribe/term-1/ack-gap -d '{}'
```

## 设计要点与需求对应

1. **统一全局顺序**：投递序列按不可变键元组 `(deliver_at, publish_at, seq)` 排序——
   先比可投递时刻，相同再比代理受理先后。订阅游标就是这个键元组，
   因此预约消息即使受理得早，也严格按到点时刻归位。
2. **预约与撤回**：预约通知以 `scheduled` 落盘，每个事务开头先把到点项激活为 `active`；
   撤回仅允许作用于未到点的预约，成功即删除，不占序列位置。
3. **独立确认与重连续读**：每个订阅各自保存游标和待确认缺口，互不影响；
   未确认未过期的通知重复 `receive` 会重投；重启后从同一位置继续。
4. **保留期与回收**：所有通知共用一个保留时长，`expires_at = deliver_at + retentionMs`，
   停机时间自然包含在内（时间照走，重启后首个事务自动回收）。过期通知从主表删除，
   只在 `notice_log` 留轻量账本，供离线订阅补算缺口。
5. **缺口协议**：订阅游标之后若头部是已回收位置，沿投递顺序收集连续过期账本，
   一次性返回 `{fromSeq, toSeq, count}` 并**冻结**在订阅行上；`ack-gap` 只推进到冻结末尾。
6. **回收写放大为零**：回收只按通知条数写一次账本，全程不扫描、不更新订阅表，
   离线订阅数量不影响回收的持久化写入量（测试 `retention.test.ts` 用 100 个离线订阅验证）。
7. **持久性**：每个操作一个 `BEGIN IMMEDIATE` 事务，WAL + `synchronous=NORMAL`，
   已受理的发布、撤回、确认重启后均有效；回收在单事务内批量完成，不会留半批状态。
8. **限时等待（省轮询）**：`receive` 可选 `waitMs`。没有可领内容时挂起，由「即时发布提交」
   或「预约到点定时器」唤醒，各订阅被唤醒后仍按自己的游标重算下一条，互不影响。
   预约到点唤醒按代理时钟走：可控时钟拨表即触发；生产用真实定时器，对超过单次定时器
   上限（约 24.8 天）的远期预约分段续约。同一到点时刻只保留一份定时器。等待按请求
   墙上实际耗时计时，超时返回 `empty`；等待空闲时不占写事务、不轮询数据库；
   连接断开（响应流 close）与服务退出（`broker.close()`）都会立即释放等待并撤销定时器。

## 数据模型（SQLite）

- `notices`：在保留期内的通知（`active` / `scheduled`）
- `subscriptions`：订阅游标（键元组）+ 冻结的待确认缺口
- `notice_log`：回收账本（`expired` 过期 / `revoked` 撤回），撤回项不参与投递序列
- `meta`：单调受理序号 `next_seq`，保证重启不发重号

## 测试

```bash
npm test
```

| 测试文件 | 覆盖内容 |
| --- | --- |
| `test/ordering.test.ts` | 全局顺序、受理先后、预约到点激活、撤回不占位、新订阅起点 |
| `test/gaps.test.ts` | 未确认重投、连续缺口范围/条数、缺口冻结与分段、确认边界 |
| `test/retention.test.ts` | 回收不被离线订阅阻塞、写入量与订阅数无关、停机计入保留期、重启持久化 |
| `test/http.test.ts` | 真实 HTTP 端口全链路（发布/撤回/订阅/领取/确认/时钟推进/错误路径） |
| `test/wait.test.ts` | 限时等待（可控时钟）：立即返回、发布唤醒、预约到点唤醒、撤回不投递、超时、取消/断开、关停释放、空闲不写库 |
| `test/wait-http.test.ts` | 真实 HTTP 限时等待：超时、发布唤醒、可控时钟到点唤醒、连接断开释放、非法 waitMs |

全部测试使用临时目录中的独立 SQLite 文件和 `FakeClock`，时间完全可控、确定性可复现，
结束自动清理。
