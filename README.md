# 地图发布派工服务（Map Publish Dispatch）

用 **TypeScript + Node.js + SQLite（better-sqlite3）** 从零实现的地图发布派工服务。
提交方登记作业与前置依赖、发起普通/紧急发布请求、调级或撤回未完成请求、查询状态；
多个**独立工作进程**通过 HTTP 从同一服务竞争领活；紧急优先级沿依赖链逐层传播；
请求调级/撤回后，共享作业的去留与优先级由剩余请求决定；回执到期失效、可被接手；
**同机可起两个服务实例共用同一个 SQLite 文件（WAL），两个端口都能接单和竞争派工，
支持滚动重启**；任一实例被 `SIGKILL` 强杀后，存活实例保留已确认状态与原领取期限，
能继续确认或到期接手；单实例崩溃重启后状态同样完整恢复。

- 一键端到端验证：`npm install && npm run verify`（本机实测 **105 项断言全部通过，约 15 秒**，远低于 80 秒预算）
- 自带可交互样例：`npm run sample`（自动起服务 + 3 个 worker，约 10 秒）
- 手动 curl 样例：先 `npm start`，再 `bash examples/demo-curl.sh`

---

## 1. 快速开始

```bash
# 1) 安装依赖（better-sqlite3 对主流平台提供预编译二进制；无预编译时用本机 gcc 编译）
npm install

# 2) 一条命令启动“验证所需的服务和工作进程”并完成全部断言
npm run verify
```

`npm run verify` 会在 `data/verify/<时间戳>/` 下建立运行目录（日志、result.json），
SQLite 库文件放在本机临时目录（保障多实例 WAL 共享内存可用，结束后复制回运行目录），
自动拉起 **A/B/C 各 1 个 + D 阶段 2 个服务子进程**（不同端口）与 4 个真实 worker 子进程，依次覆盖：

| 阶段 | 覆盖内容 |
| --- | --- |
| A | 20 路并发领取突发竞争 8 个作业；4 个独立 worker 进程跑完 12 个作业；共享依赖的紧急优先级传播、降级/升级、撤回；在途领取撤回后仍可在原期限完成；已完成作业直接复用；回执到期 409 失效与他人接手；状态机/参数负例 |
| B | 三层依赖链上领取并完成底层、中层在途领取、调级已确认 → 对**真实服务进程**发 `SIGKILL`（校验 PID 死亡）→ 同库同端口重启 → 请求变更/完成状态/在途领取恢复，`expiresAtEpochMs` 逐毫秒不变 → 原回执完成 → 目标以紧急优先级被领并完成 |
| C | 批量播种 **20 000 个无关普通可领作业**；测量“调级短链请求 / 撤回短链请求 / 领取下一项”三个操作耗时（实测各约 **2 ms**，阈值 1000 ms）；用 `EXPLAIN QUERY PLAN` 证明领取走 `idx_dispatch_pick` 覆盖索引、无全表扫描；撤回后 2 万噪声队列数量不变 |
| D | **双实例共用同一 SQLite 文件**：两个端口都能接单/争领；单条查询基于同一已提交视图并实时读到另一实例已确认写入（并发写下 80+ 次观察零矛盾）；领取按紧急优先、同级按登记顺序，16 路跨实例并发争领 8 个作业恰好 8 个回执（每作业最多一个有效回执）；**持有 2 秒写锁期间**两实例健康检查与单条状态查询均 **<500ms**、等待中的写请求解锁后自行继续、跨过原期限的在途确认返回 409 到期、已合法完成的重复确认保持幂等；**SIGKILL 强杀一个实例**后存活实例保留已确认状态与原领取期限、继续确认/到期接手；同库同端口**滚动重启**新实例、老实例下线后新实例独立支撑 |

结束后控制台打印中文 `✅/❌` 明细与汇总；产物在运行目录：`result.json`（机器可读结果）、
`verify.log`（完整转录）、`logs/*.log`（每个服务/worker 的原始日志）、四个 `*.db`。
全部通过时退出码 `0`，有失败 `1`，75 秒硬超时 `2`。

其他命令：

```bash
npm run sample      # 引导样例：自动起服务+3 worker，演示完整业务流与调级/撤回/到期
npm start           # 启动派工服务（默认 http://127.0.0.1:8787，库 data/dispatch.db）
npm run worker      # 启动一个工作进程；可在多个终端重复执行，形成多进程竞争
npm run typecheck   # TypeScript 严格类型检查
bash examples/demo-curl.sh   # 对已运行的 npm start 做 curl 走查
```

环境要求：Node.js ≥ 20.19（开发与验证环境为 Node v22.23 / linux-arm64），npm；
`npm install` 会安装 `better-sqlite3`、`tsx`、`typescript` 等。

---

## 2. 本地启动与配置

### 服务端环境变量

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `HOST` | `127.0.0.1` | 监听地址；需要跨机访问可设 `0.0.0.0` |
| `PORT` | `8787` | 监听端口 |
| `DB_PATH` | `data/dispatch.db` | SQLite 文件路径（自动创建目录；WAL 模式，同目录会有 `-wal`/`-shm`） |
| `CLAIM_TTL_MS` | `30000` | 领取回执默认有效期；领取请求也可用 body 里的 `ttlMs` 覆盖（服务端钳制到 500ms–1h） |
| `SWEEP_INTERVAL_MS` | `2000` | 后台到期清扫间隔；领取/完成时也会惰性到期 |
| `MAX_BODY_BYTES` | `33554432` | HTTP 请求体上限（批量播种需要较大 body） |
| `WRITE_LOCK_WAIT_MS` | `9000` | 写请求等待 SQLite 写锁的最长时间（异步退避重试，不阻塞事件循环） |

示例：

```bash
PORT=9000 DB_PATH=/data/map-dispatch.db CLAIM_TTL_MS=15000 npm start
```

### 同机双实例（滚动重启）

```bash
# 终端 1：实例 A
PORT=8787 DB_PATH=/data/map-dispatch.db npm start
# 终端 2：实例 B（同一个 SQLite 文件，另一个端口）
PORT=8788 DB_PATH=/data/map-dispatch.db npm start
```

两个实例都能接单（登记作业/创建请求）和竞争派工（领取/确认）；数据经 SQLite WAL 实时共享。
滚动重启：先启动替换实例（同库新端口或同端口），再下线老实例，全程不中断服务。
**注意**：多实例共用 WAL 依赖共享内存（mmap）与 POSIX 锁，库文件必须位于**本机文件系统**
（本机磁盘、tmpfs）；NFS、Docker/桌面版宿主机共享挂载等不支持（服务检测到不可用时会给出明确报错）。

### 工作进程环境变量（`npm run worker`）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `SERVER_URL` | `http://127.0.0.1:8787` | 服务地址（双实例时任一端口均可） |
| `WORKER_ID` | `worker-<pid>-<随机>` | 进程标识，会记入领取记录与统计 |
| `POLL_INTERVAL_MS` | `150` | 无活时轮询间隔（带随机抖动） |
| `WORK_MS` | `120` | 模拟单个作业执行耗时基数（实际加 0–60% 抖动） |
| `CLAIM_TTL_MS` | `30000` | 申请的回执期限，随 `claims/next` 上送 |

worker 循环：`POST /api/claims/next` → 有活则模拟执行 → `POST /api/claims/:id/complete`；
收到 `claim_expired` 会记录“回执已失效、作业被他人接手”并继续；`SIGINT/SIGTERM` 优雅退出。
**可以在任意多台机器/多个终端启动任意多个 worker 进程**，它们只通过 HTTP 与服务交互。

---

## 3. HTTP 接口说明

- Base URL：`http://127.0.0.1:8787`
- 请求/响应均为 `application/json; charset=utf-8`；时间字段同时给 ISO 字符串与（回执）毫秒时间戳。
- 成功响应通常为 `{ "job": ... }` / `{ "request": ... }` / `{ "claim": ... }`；
  列表为 `{ "items": [...], "total": n }`；批量为 `{ "count": n, "jobs": [...] }`。
- 错误响应统一为：

```json
{ "error": { "code": "claim_expired", "message": "...", "details": { } } }
```

常见状态码：`400 bad_request`（参数/依赖非法）、`404 <resource>_not_found`、
`409 job_exists / request_exists / request_not_active / job_already_claimed / claim_expired`、
`413 body_too_large`、`500 internal_error`。

### 3.1 作业（Jobs）

作业是一张地图发布任务；`dependencies` 引用的必须是**已经登记**的作业 ID（登记时强校验，
因此不可能构造出环；新作业不可能成为已存在作业的前置）。

#### 登记作业

```http
POST /api/jobs
{
  "jobId": "map-publish",            // 可选；不传则生成 job_<随机>。字母数字 : _ -，1..64
  "title": "地图发布上线",
  "dependencies": ["map-tiles"]      // 可选；直接前置作业 ID 列表，必须已登记
}
```

响应 `200 { "job": JobDto }`；前置不存在返回 `400`；`jobId` 重复返回 `409 job_exists`。

#### 批量登记（性能播种/导入用，单事务）

```http
POST /api/jobs/batch
{ "jobs": [ { "jobId": "noise-job-0", "title": "..." }, ... ] }   // 最多 50000 条
```

任一非法则整批回滚并返回对应错误。

#### 查询作业 / 列表

```http
GET /api/jobs/:id
GET /api/jobs?status=pending&limit=50&offset=0   // status: pending|done
```

`JobDto` 关键字段：

```jsonc
{
  "id": "shared-leaf",
  "seq": 12,                         // 登记顺序，同优先级 FIFO 排序键
  "title": "共享底层影像作业",
  "status": "pending",               // pending | done
  "createdAt": "2026-12-03T01:34:00.000Z",
  "dependencies":  [{ "id": "x", "title": "...", "status": "done" }], // 直接前置
  "dependents":     [{ "id": "y", "title": "...", "status": "pending" }],
  "needed": true,                    // 未完成且仍有请求需求（demand 非空）
  "effectivePriority": "urgent",     // 剩余请求赋予的最高优先级 normal|urgent|null
  "ready": true,                     // 全部直接前置均已完成
  "demandRequestCount": 2,           // 关联的需求贡献条数（每个请求一条）
  "activeClaim": { "claimId": "...", "status": "active", "expiresAtEpochMs": ... } | null
}
```

### 3.2 发布请求（Requests）

请求针对一个**目标作业**；服务端自动把需求与优先级传播到目标的**全部传递前置闭包**。

#### 创建请求（普通/紧急）

```http
POST /api/requests
{
  "requestId": "req-map-urgent",     // 可选
  "targetJobId": "map-publish",
  "priority": "urgent"               // normal（默认）| urgent
}
```

响应 `{ "request": RequestDto }`。若目标作业**已经完成**，请求直接以 `status:"done"` 返回
（已完成作业可直接复用，不再派工）。

```jsonc
RequestDto {
  "id": "req-map-urgent",
  "targetJobId": "map-publish",
  "priority": "urgent",              // 当前优先级（调级后更新）
  "status": "active",                // active | done | withdrawn
  "createdAt": "...", "updatedAt": "...",
  "targetStatus": "pending",
  "chain": [                         // 依赖闭包，按“最底层前置 → 目标”排序
    { "id": "map-base",     "title": "...", "status": "pending", "priority": "urgent", "ready": true  },
    { "id": "map-tiles",    "title": "...", "status": "pending", "priority": "urgent", "ready": false },
    { "id": "map-publish",  "title": "...", "status": "pending", "priority": "urgent", "ready": false }
  ]
}
```

#### 批量创建请求

```http
POST /api/requests/batch
{ "requests": [ { "requestId": "noise-req-0", "targetJobId": "noise-job-0", "priority": "normal" } ] }
```

#### 调级（升级/降级）未完成请求

```http
POST /api/requests/:id/priority
{ "priority": "normal" | "urgent" }
```

仅 `active` 请求可调级；对 `done/withdrawn` 请求返回 `409 request_not_active`。
该操作只更新本请求在 `demand` 表中的贡献行，并重算**闭包内**作业的聚合优先级，成本 O(链长)。

#### 撤回未完成请求

```http
POST /api/requests/:id/withdraw
```

仅 `active` 可撤回（重复撤回 `409`）。服务删除该请求的全部需求贡献：
- 闭包中仍被**其他剩余请求**需要的作业：按剩余贡献重算 `effectivePriority`（紧急可能降为普通）；
- 不再被任何剩余请求需要的作业：移出派工队列（`dispatch` 删除），worker 不再领取；
- **已经在途的领取不受影响**：回执仍按原 `expires_at` 有效，worker 可在原期限内确认完成。

#### 查询请求 / 列表

```http
GET /api/requests/:id
GET /api/requests?status=active&priority=urgent&limit=50&offset=0
```

目标作业被任一有效领取确认完成时，以它为目标的 `active` 请求在同一事务内变为 `done`
（前置作业完成不会提前把目标请求置完成）。

### 3.3 领取与回执（Claims）

#### 领取下一项（worker 核心接口）

```http
POST /api/claims/next
{ "workerId": "worker-1", "ttlMs": 30000 }   // ttlMs 可选，默认服务端 CLAIM_TTL_MS
```

返回：

```jsonc
{ "claim": {
  "claimId": "clm_...",          // 回执凭证（随机不可猜，确认完成时持此 ID）
  "jobId": "shared-leaf",
  "workerId": "worker-1",
  "status": "active",
  "createdAt": "2026-12-03T01:34:00.000Z",
  "expiresAt": "2026-12-03T01:34:30.000Z",
  "expiresAtEpochMs": 1796261040000,   // 原到期时间，调级/撤回/重启均不改变
  "completedAt": null,
  "expired": false,
  "jobTitle": "共享底层影像作业",
  "priority": "urgent"               // 本次领取时该作业的派工优先级
} }
```

当前没有可领作业时返回 `200 { "claim": null }`（worker 据此轮询）。

**领取规则（在一个 SQLite 同步事务内完成）**：

1. 先把所有已过 `expires_at` 的 `active` 回执置 `expired` 并释放队列占用；
2. 在派工队列中先取 `ready=1 AND claimed=0 AND pri=1`（当前可领的紧急作业）按 `seq ASC LIMIT 1`；
3. 没有紧急项再取 `pri=0` 的普通项（FIFO）；
4. 插入回执，并把队列行 `claimed=1`。

“可领”的完整条件：作业未完成、存在剩余请求需求（`dispatch` 中有行）、
全部直接前置已完成（`ready=1`）、没有有效未到期领取（`claimed=0` + 部分唯一索引兜底）。

#### 确认完成

```http
POST /api/claims/:claimId/complete
{ "workerId": "worker-1" }     // workerId 可选，仅记录用途；claimId 即Bearer凭证
```

- 回执有效（`status=active` 且 `now < expires_at`）：同一事务内
  回执→`done`、作业→`done`、以该作业为目标的 active 请求→`done`、删除该作业队列行、
  集合式重算其直接后继的 `ready`。返回更新后的 `ClaimDto`。
- 回执已 `done`：幂等返回当前状态（worker 重试安全）。
- 回执已 `expired` 或已过原期限：**到期状态先独立提交**，然后返回
  `409 claim_expired`（含 `expiresAt/serverTime`）；原回执立即失效，
  作业若仍有需求会在后续 `claims/next` 中被其他进程重新领取（新回执 ID）。

#### 查询回执 / 列表

```http
GET /api/claims/:id
GET /api/claims?jobId=exp-job&status=active&limit=100   // status: active|done|expired
```

### 3.4 运维与诊断

```http
GET  /api/health                                  // { ok, time, db }（真实读一次已提交快照）
GET  /api/stats                                    // jobs/requests/claims/dispatch 计数
GET  /api/debug/query-plan?priority=urgent|normal  // 领取 SQL 的 EXPLAIN QUERY PLAN
POST /api/debug/hold-lock  { "ms": 2000 }          // 调试：异步持有写锁 ms 毫秒（≤10000）
```

`POST /api/debug/hold-lock` 用于复现“长时间写事务”场景：它在独立连接上
`BEGIN IMMEDIATE` 获取写锁、真实写入一条探针记录（`kv_meta.write_lock_probe`），
**异步**持有指定时长后提交（响应在锁释放后返回）。持有期间：
本实例事件循环不阻塞，两个实例的健康检查/单条查询仍读已提交快照（WAL 读不阻塞写）；
两个实例的写请求进入异步等待，锁释放后自行继续。已有其他写事务时返回 `409 write_lock_busy`。

`GET /api/stats` 示例（空队列时计数均为 `0` 而非 `null`）：

```json
{
  "jobs":      { "total": 20003, "pending": 20002, "done": 1 },
  "requests":  { "total": 20002, "active": 20002, "done": 0, "withdrawn": 1,
                 "activeUrgent": 1, "activeNormal": 20001 },
  "claims":    { "total": 1, "active": 1, "done": 0, "expired": 0 },
  "dispatch":  { "readyUrgentFree": 0, "readyNormalFree": 20000,
                 "readyClaimed": 1, "blocked": 2 }
}
```

---

## 4. 核心设计与语义保证

### 4.1 数据模型（`src/db.ts`）

| 表 | 作用 | 关键约束/索引 |
| --- | --- | --- |
| `jobs` | 作业 | `id` PK；`seq` 单调登记序（FIFO）；`status pending/done` |
| `job_deps` | 依赖边 `(job_id → dep_id)` | PK `(job_id, dep_id) WITHOUT ROWID`；反向索引 `(dep_id, job_id)` 用于完成后唤醒后继 |
| `requests` | 发布请求 | `priority/pri`（文本 + 0/1 数值）；部分索引 `target_job_id WHERE status='active'` |
| `demand` | 每个请求对闭包内每个作业的需求贡献 `(job_id, request_id, pri)` | PK `(job_id, request_id)`；`(request_id)` 支撑调级/撤回；`(job_id,pri)` 支撑聚合 |
| `claims` | 领取回执 | **部分唯一索引 `UNIQUE(job_id) WHERE status='active'`**：同一作业最多一个有效领取；`(status, expires_at)` 支撑到期清扫 |
| `dispatch` | 派工队列物化表 | `(ready, claimed, pri, seq)` 复合索引支撑领取；`pri`=剩余需求最高优先级，`ready`=前置全完成，`claimed`=有有效领取 |
| `kv_meta` | 通用元信息 | 调试写锁探针等内部记录 |

SQLite 打开参数：`journal_mode=WAL`、`synchronous=FULL`（进程被 `SIGKILL` 也不丢已提交事务）、
`foreign_keys=ON`；启动期 `busy_timeout=5000`（建表/对账可等待对端写锁），
运行期 `busy_timeout=0`（写等待改由服务层异步退避重试，事件循环永不阻塞）。

### 4.2 优先级如何传播、降级与撤回

- 创建请求时，用**递归 CTE** 从目标沿 `job_deps` 求传递闭包（含目标），
  为闭包内每个作业写一条 `demand` 贡献；`dispatch.pri = MAX(demand.pri)`。
  于是紧急请求自动把 `urgent` 传到各层未完成前置；被未完成前置阻塞的中间作业 `ready=0`，
  而链底可领作业 `ready=1, pri=1`，领取时自然优先被选中。
- **调级**：`UPDATE requests` + 一条 `UPDATE demand SET pri=? WHERE request_id=?`
  + 对闭包内作业重算 `dispatch.pri`。改动集合只有短链上的节点。
- **撤回**：置 `withdrawn` + `DELETE FROM demand WHERE request_id=?`，
  然后对闭包做两条集合式 UPDATE/DELETE：仍有需求的按剩余 `MAX(pri)` 重算（共享作业可能
  从 urgent 降回 normal），无需求的出队。**共享作业是否还要做、按什么优先级派工，完全由剩余请求决定。**
- 已完成作业不进 `dispatch`；任何请求 targeting 已完成作业直接 `done`；
  作业完成后其直接后继的 `ready` 用一条带 `NOT EXISTS(未完成前置)` 的集合 UPDATE 唤醒。

### 4.3 多实例并发模型：写锁异步等待、读取已提交视图

服务可同机起 **两个（或更多）实例共用同一个 SQLite 文件**（WAL 多进程安全）：

- **写操作（登记/请求/调级/撤回/领取/确认）**：`BEGIN IMMEDIATE` 事务。连接运行期
  `busy_timeout=0`——争锁立即成败，随后由服务层做**有界异步退避重试**
  （`WRITE_LOCK_WAIT_MS`，默认 9s）。等待写锁期间事件循环保持空闲，
  因此**另一个实例持有写锁（哪怕 2 秒）时，本实例的健康检查与单条查询照常 <500ms 响应**；
  锁释放后重试自动继续——等待中的写请求解锁后自行完成。
- **单条状态查询（`GET /api/jobs/:id`、`/api/requests/:id`、`/api/claims/:id`）**：
  组装 DTO 的全部 SELECT 包在**同一个 deferred 只读事务**里，始终基于**同一个已提交视图**
  （WAL 快照），不会出现“需求已提交但队列行未提交”之类的混合快照；
  每次查询开启新快照，能立刻读到**另一实例此前已确认的写入**；WAL 下读不阻塞写，
  持写锁期间查询照常返回。列表与统计接口同样走只读快照。
- **后台到期清扫**：单次 `BEGIN IMMEDIATE` 尝试（busy_timeout=0），另一实例持锁时
  立即跳过本轮，绝不阻塞事件循环。
- **同一作业最多一个有效回执**：`BEGIN IMMEDIATE` 把“选作业→插回执→置占用”串行化，
  `uq_claims_active_job` 部分唯一索引作为最后防线；跨实例 16 路并发争领实测恰好
  8 个回执、8 个不同作业（验证 D4）。
- **领取顺序**：`pri=1`（紧急）优先，同级按 `seq`（登记顺序）升序——双实例交替领取
  实测顺序为 u0,u1 → n0,n1,n2（验证 D3）。

### 4.4 回执期限、在途领取与到期接手

- 回执的 `expires_at = 领取时刻 + ttlMs`，**一旦写入永不被调级/撤回/重启修改**。
- 请求调级或撤回只改 `requests/demand/dispatch`，不触碰 `claims`：在途 worker 仍可在
  原期限内 `complete`，服务端按回执自身期限判定。验证 A3 专门覆盖“撤回全部请求后在途领取仍完成”。
- 到期有两道处理：后台 `SWEEP_INTERVAL_MS` 定时清扫；`claims/next` 与 `complete` 惰性到期。
  到期把回执置 `expired` 并释放 `dispatch.claimed`；原回执再确认得到 `409 claim_expired`
  且状态不会因错误回滚而复活（到期标记在同一事务内提交，409 在事务返回后抛出）。
  若作业仍被请求需要，下一次 `claims/next` 会把它发给其他进程（新回执）。
- **确认请求若在等待写锁期间跨过原期限**：到期判定在获得写锁后才取时间，
  因此在途确认会被判为到期并返回 `409 claim_expired`（验证 D5）。
- **重复确认已完成回执**：事务内读到 `status='done'` 直接返回当前状态（幂等），
  即使该确认请求曾在写锁外排队等待（验证 D5）。

### 4.5 强制结束与故障恢复（含双实例）

- 所有状态变更（请求变更、领取、完成、队列维护）都在单个 SQLite 事务内提交；
  `synchronous=FULL` + WAL 保证 `SIGKILL` 进程后已确认数据不丢。
- **双实例场景**：强杀其中一个实例后，共享库不受损（WAL 崩溃恢复由 SQLite 自动完成），
  存活实例保留全部已确认状态；在途领取的 `expiresAtEpochMs` **逐毫秒不变**，
  可继续确认；短期限回执到期后由存活实例接手（验证 D6）。
- **滚动重启**：新实例先起（同库），老实例后下线；新实例启动即读到全部已确认状态，
  可立即接单/派工（验证 D7）。
- 服务启动执行 `reconcile()`：① 把已过原期限的 active 回执置 expired（**不重算期限**）；
  ② 兜底把目标已完成的 active 请求置 done；③ 删除非法队列行并从
  `jobs/job_deps/demand/claims` 全量重建 `dispatch`。对账是写事务，
  与在运行实例并发安全（写锁异步等待）。
- 验证 B 阶段不是“重启同一进程”：脚本直接以 tsx loader 参数 spawn 真实服务进程
  （避免 tsx CLI 外壳再派生一层），记录 B1 PID → `kill -9` 并 `kill(pid,0)` 确认 `ESRCH`
  → 同库同端口启动 B2（断言 PID 不同）→ 校验 urgent 调级、leaf 完成、mid 在途回执
  `expiresAtEpochMs` 与杀前**逐毫秒相等**，且重启后该回执仍可完成、下游紧急作业可继续领取。

### 4.6 两万万无关作业下的性能（为什么不会逐条检查）

热路径全部是**索引上的集合运算 + `LIMIT 1`**，没有任何“把 2 万作业读进 JS 逐条判断”的循环：

- 调级/撤回：只对请求的短依赖闭包（测试链 2–3 个作业）执行按 `request_id` 的
  单行集合更新与闭包内聚合重算；2 万噪声的 `demand/dispatch` 行根本不在 WHERE 集合内。
- 领取下一项：

```sql
SELECT job_id FROM dispatch
WHERE ready=1 AND claimed=0 AND pri=1
ORDER BY seq ASC LIMIT 1;          -- 紧急优先；无紧急再以 pri=0 走同一索引
```

`EXPLAIN QUERY PLAN` 实测：

```
SEARCH dispatch USING COVERING INDEX idx_dispatch_pick (ready=? AND claimed=? AND pri=?)
```

即索引等值定位 + 索引顺序取第一条，复杂度与队列总量无关。验证 C 在 20 000 噪声就绪作业下
实测三个操作 HTTP 端到端耗时约 **2 ms / 2 ms / 2 ms**（含网络与 JSON），并断言 < 1000 ms、
领取结果精确命中短链紧急作业而非任一噪声；撤回后 `readyNormalFree` 仍为 20000。

> 播种 2 万作业/请求的批量接口用单事务批处理（本机约 1.8s / 3.7s），这是一次性导入成本，
> 不属于题目要求的三个热操作；启动时全量重建 `dispatch`（2 万行级）也只发生在重启路径。

---

## 5. 目录结构

```
/workspace
├── package.json            # 脚本与依赖（npm run verify/sample/start/worker/typecheck）
├── tsconfig.json           # 严格 TypeScript（NodeNext）
├── README.md               # 本文档：接口说明 / 启动 / 样例 / 设计与验证
├── examples/
│   └── demo-curl.sh        # 对运行中的服务做 curl 走查（可执行）
├── src/
│   ├── config.ts           # 环境变量配置
│   ├── util.ts             # ID、时间、校验小工具
│   ├── errors.ts           # ApiError（HTTP 状态/错误码）
│   ├── db.ts               # SQLite 打开、pragma、全部 schema 与索引
│   ├── service.ts          # 领域服务：作业/请求/需求闭包/派工队列/领取/完成/对账
│   ├── http.ts             # 原生 node:http 路由、JSON body、错误映射、CORS
│   ├── client.ts           # fetch 客户端（worker/脚本共用，含 waitFor 轮询）
│   ├── server.ts           # 服务入口：监听、定时清扫、SIGINT/SIGTERM 优雅关闭
│   └── worker.ts           # 独立工作进程入口（循环领活→执行→确认）
└── scripts/
    ├── verify.ts           # 一键端到端验证（四阶段、105 断言、进程编排、结果落盘）
    └── sample.ts           # 自带引导样例（自动起服务+3 worker）
```

运行期数据（已在 `.gitignore`）：`data/verify/<时间戳>/`（验证日志、result.json、复制回的验证库）、
`data/sample/`（样例库）、`data/dispatch.db`（`npm start` 默认库）。
验证期 SQLite 库实际位于 `os.tmpdir()` 下的临时目录（多实例 WAL 需要本机文件系统的共享内存），
验证结束后复制回运行目录。

---

## 6. 给二次开发/评测的提示

- 想调验证阈值或规模：`scripts/verify.ts` 中 `NOISE = 20_000`、各超时与 `SLOW_MS = 1000`；
  阶段端口每次用空闲端口；库文件在本机临时目录（`os.tmpdir()`，保障多实例 WAL 共享内存可用），
  结束后复制回 `data/verify/<时间戳>/`，可重复运行互不影响。
- 想手动观察故障恢复：`npm start` 建链并领取一个长 TTL 回执后，用 `kill -9 <服务PID>`
  强杀，再 `npm start`（同 `DB_PATH`），调用 `GET /api/claims/:id` 可看到原 `expiresAtEpochMs` 不变。
- 想手动观察双实例：`DB_PATH=/tmp/duo.db PORT=8787 npm start` 与
  `DB_PATH=/tmp/duo.db PORT=8788 npm start` 各起一个（库须在本机文件系统），
  对任一端口 `POST /api/debug/hold-lock -d '{"ms":2000}'` 持有写锁，
  期间两个端口的 `GET /api/health`、`GET /api/jobs/:id` 都应立即返回，
  而写请求会等待并在解锁后完成。
- 服务只依赖 SQLite 单文件，备份/迁移只需复制 `*.db`（建议先停服务或使用 SQLite 备份 API）。
- 本服务不做鉴权（定位为本地/可信网络内的派工内核）；`claimId` 是随机回执凭证，
  如需多租户/鉴权可在 `src/http.ts` 路由层加中间件，领域层无需改动。
