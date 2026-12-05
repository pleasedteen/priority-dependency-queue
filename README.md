# 地图发布派工服务（Map Publish Dispatch）

用 **TypeScript + Node.js + SQLite（better-sqlite3）** 从零实现的地图发布派工服务。
提交方登记作业与前置依赖、发起普通/紧急发布请求、调级或撤回未完成请求、查询状态；
多个**独立工作进程**通过 HTTP 从同一服务竞争领活；紧急优先级沿依赖链逐层传播；
请求调级/撤回后，共享作业的去留与优先级由剩余请求决定；回执到期失效、可被接手；
服务被 `SIGKILL` 强杀重启后状态完整恢复，领取沿用原到期时间。

针对“**领取/完成已提交但响应丢失**”，worker 带有持久化恢复协议：领取意图先落本地
单记录状态文件并携带幂等 `claimKey`；服务与 worker 双双 `SIGKILL` 重启后，同一 worker
（同一 `WORKER_ID` + 同一状态目录）能查清上一笔结果，找回仍有效的原作业、原回执与
逐毫秒不变的绝对期限；已提交完成的作业直接记完成并跳过重跑；结果未明前暂停领取；
过期作业由其他 worker 接手；迟到的领取重试幂等回放、不额外占用作业，迟到的确认幂等、
不推进新领取；空轮询不产生随次数增长的持久记录。

- 一键端到端验证：`npm install && npm run verify`（本机实测核心 59 项 + 响应丢失恢复 72 项
  断言全部通过，合计约 26 秒；核心套件约 13 秒，恢复套件约 13 秒）
- 仅运行本任务的响应丢失恢复验证（一条命令模拟两种响应丢失并验证双强杀重启）：
  **`npm run verify:recovery`**（72 项断言，约 13 秒）
- 自带可交互样例：`npm run sample`（自动起服务 + 3 个 worker，约 10 秒）
- 手动 curl 样例：先 `npm start`，再 `bash examples/demo-curl.sh`

---

## 1. 快速开始

```bash
# 1) 安装依赖（better-sqlite3 对主流平台提供预编译二进制；无预编译时用本机 gcc 编译）
npm install

# 2) 一条命令跑全部验证：核心功能/性能套件 + 响应丢失恢复套件
npm run verify

# 2b) 或只跑“两种响应丢失 + 服务/worker 双强杀重启恢复”专项（本任务的一条命令）
npm run verify:recovery
```

`npm run verify` 依次执行 `scripts/verify.ts`（阶段 A/B/C）与 `scripts/recovery-verify.ts`
（阶段 R1/R2/R3），各自在 `data/verify/<时间戳>/`、`data/recovery-verify/<时间戳>/` 下
为每个阶段建独立 SQLite 库，自动拉起真实服务/worker 子进程（不同端口）。

核心套件 `npm run verify:core` 的三个阶段：

| 阶段 | 覆盖内容 |
| --- | --- |
| A | 20 路并发领取突发竞争 8 个作业；4 个独立 worker 进程跑完 12 个作业；共享依赖的紧急优先级传播、降级/升级、撤回；在途领取撤回后仍可在原期限完成；已完成作业直接复用；回执到期 409 失效与他人接手；状态机/参数负例 |
| B | 三层依赖链上领取并完成底层、中层在途领取、调级已确认 → 对**真实服务进程**发 `SIGKILL`（校验 PID 死亡）→ 同库同端口重启 → 请求变更/完成状态/在途领取恢复，`expiresAtEpochMs` 逐毫秒不变 → 原回执完成 → 目标以紧急优先级被领并完成 |
| C | 批量播种 **20 000 个无关普通可领作业**；测量“调级短链请求 / 撤回短链请求 / 领取下一项”三个操作耗时（实测各约 **2 ms**，阈值 1000 ms）；用 `EXPLAIN QUERY PLAN` 证明领取走 `idx_dispatch_pick` 覆盖索引、无全表扫描；撤回后 2 万噪声队列数量不变 |

响应丢失恢复套件 `npm run verify:recovery` 先做 R0 存储有界性压测，再依次运行
R1/R2/R3 三个阶段（共 **72 项断言**）：

| 阶段 | 覆盖内容 |
| --- | --- |
| R0 | 状态存储 1000 次“写意图→空轮询→清除”循环后目录零残留；同一记录原子覆盖 1000 次后仍只有 1 个 ≤266B 的 JSON 文档（空轮询持久记录 O(1)，不随次数线性增长） |
| R1 | **领取响应丢失**（`POST /api/claims/next` 事务提交后丢响应，curl 级表现为连接重置 exit 52）：W1 与 S1 均 `SIGKILL`（校验 PID 死亡）→ 同库同端口重启 S2 → 同一 `WORKER_ID`+同一状态目录重启 W2；W2 凭持久化的 `claimKey` 幂等回放，找回 `r1-leaf` 的原回执与**逐毫秒不变**的 `expiresAtEpochMs`，用原回执跑完 urgent 三层链；同一 key 的 4 次（含并发）迟到重试只产生 1 条回执、只占 1 个作业 |
| R2 | **完成响应丢失**（`POST /api/claims/:id/complete` 提交后丢响应）：同上双强杀 + 双重启；W2 读 `complete-sent` 本地记录并 GET 原回执 → `done` → 打印 `RECOVERY_RESULT=done SKIP_RERUN=1`，不执行、不二次确认、不新建回执；迟到的 complete 重试幂等且 `claims.total` 不变；该作业全程仅 1 条回执 |
| R3 | 短 TTL 领取响应丢失后**原回执过期**：W1/S1 强杀 → S2 重启 → 同一 worker W2 恢复出 `expired`（原期限不变）后回到竞争；过期作业由**另一个 worker** `rec-r3-takeover` 持新回执接手完成；另有两个独立 worker 竞争 6 个作业（各 3 个、无重复）；空闲 worker 约 40 次空轮询期间状态目录 `maxFiles≤2、maxBytes≤4096`，服务端 `claims.total` 不变 |

结束后控制台打印中文 `✅/❌` 明细与汇总；产物在各自运行目录：`result.json`（机器可读结果）、
`verify.log` / `recovery.log`（完整转录）、`logs/*.log`（每个服务/worker 的原始日志）、
三个 `*.db` 与各 worker 的 `worker-state-*.json` 状态文件。
全部通过时退出码 `0`，有失败 `1`；核心套件 75 秒硬超时 `2`，恢复套件 150 秒硬超时 `2`。

其他命令：

```bash
npm run verify:core      # 仅原 A/B/C 核心套件（59 项断言）
npm run verify:recovery  # 仅响应丢失恢复专项（R0 有界性 + R1/R2/R3，72 项断言）
npm run sample           # 引导样例：自动起服务+3 worker，演示完整业务流与调级/撤回/到期
npm start                # 启动派工服务（默认 http://127.0.0.1:8787，库 data/dispatch.db）
npm run worker           # 启动一个工作进程；可在多个终端重复执行，形成多进程竞争
npm run typecheck        # TypeScript 严格类型检查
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
| `FAULT_INJECTION` | 未设置（关闭） | 设为 `1` 时挂载 `/api/debug/faults` 故障注入端点并允许在业务提交后丢弃指定响应；仅验证脚本使用，默认服务不暴露该路由（404） |

示例：

```bash
PORT=9000 DB_PATH=/data/map-dispatch.db CLAIM_TTL_MS=15000 npm start
```

### 工作进程环境变量（`npm run worker`）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `SERVER_URL` | `http://127.0.0.1:8787` | 服务地址 |
| `WORKER_ID` | `worker-<pid>-<随机>` | 进程标识，会记入领取记录与统计 |
| `POLL_INTERVAL_MS` | `150` | 无活时轮询间隔（带随机抖动） |
| `WORK_MS` | `120` | 模拟单个作业执行耗时基数（实际加 0–60% 抖动） |
| `CLAIM_TTL_MS` | `30000` | 申请的回执期限，随 `claims/next` 上送 |
| `WORKER_STATE_DIR` | `data/worker-state/`（相对进程 cwd） | 本地恢复状态目录；每个 `WORKER_ID` 对应唯一 `worker-state-<id>.json` 单记录文件（原子覆盖/删除）。**强杀重启同一 worker 必须复用同一 `WORKER_ID` 与同一目录** |
| `RECOVERY_BACKOFF_MS` | `500` | 领取/确认结果未明时，恢复查询前的退避基数（指数封顶 4s）；验证脚本会把首个被强杀的 worker 设为 `4000` 以留出确定性的强杀窗口 |

worker 循环（带恢复协议）：启动先读本地状态，若有未决记录则先恢复（幂等回放领取键 /
GET 原回执），**查清上一笔之前不领取新作业**；正常循环为
`POST /api/claims/next`（携带发请求前已持久化的 `claimKey`）→ 持久化分配 → 模拟执行 →
持久化 `complete-sent` → `POST /api/claims/:id/complete`；响应丢失时不猜结果，退避后走同一
恢复路径；收到 `claim_expired` 会记录“回执已失效、作业被他人接手”并继续；`SIGINT/SIGTERM`
优雅退出（在途记录保留，重启可恢复或等到期接手）。
**可以在任意多台机器/多个终端启动任意多个 worker 进程**，它们只通过 HTTP 与服务交互；
同一逻辑 worker 强杀重启时复用 `WORKER_ID` 与 `WORKER_STATE_DIR` 即可找回自己的未决作业。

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
{
  "workerId": "worker-1",
  "ttlMs": 30000,              // ttlMs 可选，默认服务端 CLAIM_TTL_MS
  "claimKey": "ck_9f3a..."      // 可选；worker 为一次领取意图生成的幂等键（≤64 字符）
}
```

返回：

```jsonc
{
  "claim": {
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
  },
  "replayed": false                    // true=按同一 claimKey 幂等回放了既有回执
}
```

当前没有可领作业时返回 `200 { "claim": null, "replayed": false }`（worker 据此轮询；
空轮询不写任何库表记录）。

**响应丢失后的幂等恢复**：worker 在发请求前把 `claimKey` 持久化到本地状态文件。
若领取响应丢失（服务端可能已提交），同一 worker 重启后用**同一个 `claimKey`** 再次调用
本接口：服务端在领取事务内先按 `claims.claim_key`（部分唯一索引 `uq_claims_claim_key`）
查找，命中则原样返回当时的回执（含原 `claimId`/`jobId`/`expiresAtEpochMs`），
`replayed=true`，**不选新作业、不插新回执、不二次占用**；键不存在才走正常领取。
也可用纯查询 `GET /api/claims/by-key?claimKey=...` 查清（返回 `{ "claim": ... | null }`，
该字面量路由先于 `/api/claims/:id` 匹配）。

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
GET  /api/health                                  // { ok, time, db }
GET  /api/stats                                    // jobs/requests/claims/dispatch 计数
GET  /api/debug/query-plan?priority=urgent|normal  // 领取 SQL 的 EXPLAIN QUERY PLAN

// 响应丢失故障注入（仅服务以 FAULT_INJECTION=1 启动时挂载，否则 404）：
GET  /api/debug/faults                            // 查看各故障剩余次数
POST /api/debug/faults                            // { "arm": ["claim-next-drop"|"complete-drop"] }
                                                   // 或 { "fault": "claim", "times": 1 }（支持别名）
POST /api/debug/faults/reset                      // 清空武装
```

故障语义是“**业务事务已提交、HTTP 响应回传途中丢失**”：路由处理与 SQLite 提交正常完成后，
HTTP 层消费一次武装并直接 `socket.destroy()`（curl 表现为 `exit=52` 空回复，fetch 表现为
连接重置）。故障状态只在服务内存，重启即清空；`scripts/recovery-verify.ts` 在每个场景
开始时重新武装，并用日志标记与真实 `SIGKILL` 编排确定性复现。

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
| `claims` | 领取回执 | **部分唯一索引 `UNIQUE(job_id) WHERE status='active'`**：同一作业最多一个有效领取；`UNIQUE(claim_key) WHERE claim_key IS NOT NULL` 支撑领取响应丢失后的幂等回放；`(status, expires_at)` 支撑到期清扫 |
| `dispatch` | 派工队列物化表 | `(ready, claimed, pri, seq)` 复合索引支撑领取；`pri`=剩余需求最高优先级，`ready`=前置全完成，`claimed`=有有效领取 |

SQLite 打开参数：`journal_mode=WAL`、`synchronous=FULL`（进程被 `SIGKILL` 也不丢已提交事务）、
`foreign_keys=ON`、`busy_timeout=5000`。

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

### 4.3 并发领取与“同一作业最多一个有效领取”

- 服务是单进程 Node + better-sqlite3 的**同步**事务：一个领取事务从到期清扫、选作业、
  插回执到置 `claimed=1` 全程同步执行，事件循环不会在事务中间插入另一个 HTTP 请求的写操作；
  `BEGIN IMMEDIATE` 语义由 better-sqlite3 事务 + 写语句保证。
- 数据库层还有 `uq_claims_active_job` 部分唯一索引作为最后防线；20 路并发突发实测恰好产生
  8 个回执、8 个不同作业，4 个 worker 各完成 3 个、无重复。
- 多个 worker 进程不需要共享内存或锁，全部竞争经由服务与 SQLite 完成；服务也可以水平前置
  多实例时则需把 SQLite 换成共享数据库（当前交付为单服务 + 多 worker 进程模型，符合题意）。

### 4.4 回执期限、在途领取与到期接手

- 回执的 `expires_at = 领取时刻 + ttlMs`，**一旦写入永不被调级/撤回/重启修改**。
- 请求调级或撤回只改 `requests/demand/dispatch`，不触碰 `claims`：在途 worker 仍可在
  原期限内 `complete`，服务端按回执自身期限判定。验证 A3 专门覆盖“撤回全部请求后在途领取仍完成”。
- 到期有两道处理：后台 `SWEEP_INTERVAL_MS` 定时清扫；`claims/next` 与 `complete` 惰性到期。
  到期把回执置 `expired` 并释放 `dispatch.claimed`；原回执再确认得到 `409 claim_expired`
  且状态不会因错误回滚而复活（到期标记在独立事务提交）。若作业仍被请求需要，
  下一次 `claims/next` 会把它发给其他进程（新回执）；A4 用 1.2s TTL + 等待 1.7s 完整验证。

### 4.5 强制结束与故障恢复

- 所有状态变更（请求变更、领取、完成、队列维护）都在单个 SQLite 事务内提交；
  `synchronous=FULL` + WAL 保证 `SIGKILL` 进程后已确认数据不丢。
- 服务启动执行 `reconcile()`：① 把已过原期限的 active 回执置 expired（**不重算期限**）；
  ② 兜底把目标已完成的 active 请求置 done；③ 删除非法队列行并从
  `jobs/job_deps/demand/claims` 全量重建 `dispatch`（聚合优先级、就绪、领取标记）。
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

### 4.7 响应丢失恢复协议（领取/完成已提交但响应丢失）

故障模型：服务端把领取或完成的事务**提交成功**（`synchronous=FULL` 已落盘），但 HTTP
响应在回传途中丢失（连接重置/进程被强杀/网络中断）。此时 worker 无法仅凭“请求报错”判断
服务端到底做没做，因此协议把“意图持久化 + 幂等键 + 重启后权威查清”作为闭环：

1. **领取意图先落盘**：worker 在每次 `POST /api/claims/next` 之前生成随机 `claimKey`
   （`ck_<random>`），把 `{kind:'claim-intent', claimKey, ttlMs}` 原子写入
   `<WORKER_STATE_DIR>/worker-state-<WORKER_ID>.json`（临时文件 + `fsync` + `rename`）。
   空轮询拿到 `claim:null` 后立即删除该文件——空轮询**没有任何持久记录**。
2. **分配与确认阶段也单记录持久化**：拿到回执后写入
   `{kind:'assignment', claimId, jobId, expiresAtEpochMs, phase:'claimed'}`，
   执行完作业、发 complete 前置为 `phase:'complete-sent'`。整个 worker 生命周期只有
   **一个**状态文件、**一条** `pending` 记录，大小恒定数百字节，不随轮询/作业次数增长。
3. **服务端幂等领取**：`claims.claim_key` 上有部分唯一索引；`claims/next` 在到期清扫后、
   选作业前先按 key 查既有回执，命中即回放（`replayed:true`）。于是迟到的领取重试与
   崩溃后重试都命中同一行：同一作业不会被第二次占用，原 `expires_at` 原样返回。
4. **重启即恢复，未明先暂停**：worker 启动（以及进程内任何响应丢失退避后）先读状态文件，
   对未决记录执行 `resolvePending`：
   - `claim-intent` → 用同一 `claimKey` 调 `claims/next` 幂等回放；
   - `assignment` → `GET /api/claims/:claimId` 权威查询（网络错误/5xx 指数退避重试，
     期间绝不发起新领取）。
   查清后三分支：
   - `done` → 完成确已提交：清状态、计数 `已完成跳过`，**不再执行作业、不再发 complete**
     （R2 的 `SKIP_RERUN=1`）；
   - `active` 且 `expiresAtEpochMs > now` → 找回的是**同一个作业、同一张回执、同一个绝对
     期限**：持久化分配记录并沿用原 `claimId` 执行与确认（R1 中
     `expiresAtEpochMs` 杀前/重启后逐毫秒相等）；
   - `expired`/已过原期限/404 → 清记录回到独立竞争；到期释放的作业由后续任意 worker
     持新回执接手（R3 由 `rec-r3-takeover` 完成）。
5. **迟到确认不推进新领取**：complete 服务端对 `done` 回执幂等返回当前状态、对过期回执
   独立提交到期标记后返回 `409 claim_expired`；worker 侧只有在未决记录被权威判定为终态
   （或有效并完成）后才回到领取循环。验证 R2 还显式重放一次迟到 complete，断言回执仍为
   同一条 done、`claims.total` 不变。
6. **不改变既有语义**：恢复协议只在 worker 侧增加状态机、在 claims 上增加可空幂等键与
   回放分支；“同一作业最多一个有效领取”的部分唯一索引、紧急优先 + seq FIFO、依赖就绪
   集合唤醒、目标完成才把请求置 done、多 worker 经 SQLite 同步事务独立竞争等保证全部
   原样保留（A/B/C 59 项与 R0/R1/R2/R3 72 项断言同时通过）。

故障注入（`src/faults.ts` + `/api/debug/faults`，仅 `FAULT_INJECTION=1` 挂载）在路由
业务返回之后、写 HTTP 响应之前按一次性武装销毁 socket，精确复现“提交成功、响应丢失”；
`scripts/recovery-verify.ts` 用日志标记做确定性同步，对真实服务/worker 子进程
`SIGKILL` 并校验 `kill(pid,0)=ESRCH`，再同库同端口、同 `WORKER_ID`/状态目录重启。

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
│   ├── config.ts           # 环境变量配置（含 FAULT_INJECTION）
│   ├── util.ts             # ID、时间、校验小工具
│   ├── errors.ts           # ApiError（HTTP 状态/错误码）
│   ├── db.ts               # SQLite 打开、pragma、全部 schema/索引与 claim_key 迁移
│   ├── faults.ts           # 响应丢失故障注入器（一次性武装/消费，仅验证用）
│   ├── worker-state.ts     # worker 唯一状态文件：原子写、单条 pending 记录、空轮询不留痕
│   ├── service.ts          # 领域服务：作业/请求/需求闭包/派工队列/幂等领取/完成/对账
│   ├── http.ts             # 原生 node:http 路由、JSON body、错误映射、CORS、故障丢响应
│   ├── client.ts           # fetch 客户端（worker/脚本共用，含 waitFor 轮询与故障控制）
│   ├── server.ts           # 服务入口：监听、定时清扫、SIGINT/SIGTERM 优雅关闭
│   └── worker.ts           # 独立工作进程：持久化恢复状态机（领取/完成响应丢失后查清恢复）
└── scripts/
    ├── verify.ts           # 核心一键端到端验证（A/B/C、59 断言、进程编排、结果落盘）
    ├── recovery-verify.ts # 响应丢失恢复专项（R0/R1/R2/R3、72 断言、双强杀重启编排）
    └── sample.ts           # 自带引导样例（自动起服务+3 worker）
```

运行期数据（已在 `.gitignore`）：`data/verify/<时间戳>/`（核心验证库、日志、result.json）、
`data/recovery-verify/<时间戳>/`（恢复验证库、日志、result.json、各 worker 状态目录）、
`data/sample/`（样例库与样例 worker 状态）、`data/worker-state/`（`npm run worker` 默认状态目录）、
`data/dispatch.db`（`npm start` 默认库）。

---

## 6. 给二次开发/评测的提示

- 想调验证阈值或规模：`scripts/verify.ts` 中 `NOISE = 20_000`、各超时与 `SLOW_MS = 1000`；
  `scripts/recovery-verify.ts` 中 R3 短 TTL `700ms`、空轮询采样窗口 `2600ms`；
  阶段端口每次用空闲端口，库位于 `data/verify/<时间戳>/` 与 `data/recovery-verify/<时间戳>/`，
  可重复运行互不影响（恢复套件连跑多次均为 72/72）。
- 想手动观察故障恢复：`npm start` 建链并领取一个长 TTL 回执后，用 `kill -9 <服务PID>`
  强杀，再 `npm start`（同 `DB_PATH`），调用 `GET /api/claims/:id` 可看到原 `expiresAtEpochMs` 不变。
- 想手动复现“响应丢失 + 同 worker 重启恢复”：以 `FAULT_INJECTION=1` 启动服务，
  `POST /api/debug/faults` 武装 `claim-next-drop`，用带 `claimKey` 的
  `POST /api/claims/next` 领取（curl 会得到 exit 52）；然后用同一 `WORKER_ID` 与
  `WORKER_STATE_DIR` 重启 `npm run worker`，观察日志 `RECOVERY_RESULT=active ... REPLAY_VIA=claim-key`。
  两种丢失的全自动编排见 `npm run verify:recovery`。
- 服务只依赖 SQLite 单文件，备份/迁移只需复制 `*.db`（建议先停服务或使用 SQLite 备份 API）。
- 本服务不做鉴权（定位为本地/可信网络内的派工内核）；`claimId` 是随机回执凭证，
  如需多租户/鉴权可在 `src/http.ts` 路由层加中间件，领域层无需改动；
  `/api/debug/faults` 仅在显式 `FAULT_INJECTION=1` 时挂载，生产默认不暴露。
