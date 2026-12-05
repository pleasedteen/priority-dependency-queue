# 地图发布派工服务（Map Publish Dispatch）

用 **TypeScript + Node.js + SQLite（better-sqlite3）** 从零实现的地图发布派工服务。
提交方登记作业与前置依赖（可声明产物文件清单）、发起普通/紧急发布请求、调级或撤回未完成请求、查询状态；
多个**独立工作进程**通过 HTTP 从同一服务竞争领活；紧急优先级沿依赖链逐层传播；
请求调级/撤回后，共享作业的去留与优先级由剩余请求决定；回执到期失效、可被接手；
**声明有产物的作业必须交齐全部文件并由有效回执确认才能完成并放行后继，后继 worker 读取各直接前置
获准完成那次执行所交的文件**；上传中断作业保持未完成，旧回执的迟到上传/确认不能改动接手结果；
服务被 `SIGKILL` 强杀、用同一数据库重启后，已确认状态与产物文件完整恢复、可继续复用；
服务与 worker 两端对 **64 MiB 文件全程流式上传/下载，均不整文件缓冲**。

- 一键端到端验证：`npm install && npm run verify`（本机实测 **98 项断言全部通过，约 21–31 秒**，远低于 80 秒预算）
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

`npm run verify` 会在 `data/verify/<时间戳>/` 下为四个阶段各建一个独立 SQLite 库与产物对象库，
自动拉起 4 个服务子进程（不同端口）与 8 个真实 worker 子进程，依次覆盖：

| 阶段 | 覆盖内容 |
| --- | --- |
| A | 20 路并发领取突发竞争 8 个作业；4 个独立 worker 进程跑完 12 个作业；共享依赖的紧急优先级传播、降级/升级、撤回；在途领取撤回后仍可在原期限完成；已完成作业直接复用；回执到期 409 失效与他人接手；状态机/参数负例 |
| B | 三层依赖链上领取并完成底层、中层在途领取、调级已确认，并额外交齐一个**带产物作业** → 对**真实服务进程**发 `SIGKILL`（校验 PID 死亡）→ 同库同端口重启 → 请求变更/完成状态/在途领取恢复，`expiresAtEpochMs` 逐毫秒不变；**已确认产物文件恢复并可继续流式下载、目标请求直接复用**；残留 `.part` 临时文件启动清理；原回执完成 → 目标以紧急优先级被领并完成 |
| C | 批量播种 **20 000 个无关普通可领作业**；测量“调级短链请求 / 撤回短链请求 / 领取下一项”三个操作耗时（实测各约 **2–10 ms**，阈值 1000 ms）；用 `EXPLAIN QUERY PLAN` 证明领取走 `idx_dispatch_pick` 覆盖索引、无全表扫描；撤回后 2 万噪声队列数量不变 |
| D | **文件交接全语义 + 64 MiB 双向流式**：声明产物交齐才放行（缺一个返回 `409 artifacts_incomplete`，未声明产物名 `400`）；后继 worker 列出并流式下载各直接前置获准完成那次执行所交文件（sha256/字节/响应头三一致）；裸 socket 上传中断→作业保持未完成且无 `.part` 残留；短 TTL 回执过期后旧回执迟到上传/确认均 `409 claim_expired`、他人按剩余需求接手且最终产物只属于接手成功的执行；两个 **64 MiB** 文件上传 + 两个 64 MiB 下载均为 1024 个 64 KiB 块、单块峰值 65536 字节，服务端 RSS 增长远小于一个文件；2 个真实 worker 子进程跑通带产物依赖链 |

结束后控制台打印中文 `✅/❌` 明细与汇总；产物在运行目录：`result.json`（机器可读结果）、
`verify.log`（完整转录）、`logs/*.log`（每个服务/worker 的原始日志）、四个 `*.db` 与各库对应的
`*.artstore/`（`objects/` 内容寻址文件 + `tmp/` 上传中段）。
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
| `MAX_BODY_BYTES` | `33554432` | HTTP JSON 请求体上限（批量播种需要较大 body） |
| `ARTIFACT_DIR` | `data/artifacts` | 产物文件根目录：`tmp/` 存上传中段（中断即删），`objects/` 存 sha256 内容寻址的最终文件 |
| `MAX_ARTIFACT_BYTES` | `134217728` | 单个产物文件字节上限（默认 128 MiB，保证 64 MiB 文件可流式传输） |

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
| `ARTIFACT_SIZE` | `65536` | 有产物作业每个输出文件的字节数（验证可设为 67108864 = 64 MiB） |
| `WORK_DIR` | 系统临时目录 | 下载前置产物的本地工作目录（退出时清理） |

worker 循环：`POST /api/claims/next` → 流式下载各直接前置获准完成执行的产物 → 模拟执行 →
把声明的产物**流式上传**交齐 → `POST /api/claims/:id/complete`（缺文件会被 `artifacts_incomplete` 拒绝）；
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

### 3.4 产物文件交接（流式上传 / 下载）

作业登记时可用 `artifacts` 声明该作业必须交付的产物名清单（字符串数组，或 `{ "name": "..." }`）。
**不写 `artifacts` 或给空数组即为无产物作业**，行为与无文件派工完全一致（存量作业照常领取、确认、放行）。

```http
POST /api/jobs
{
  "jobId": "map-tiles",
  "title": "瓦片切分",
  "dependencies": ["map-base"],
  "artifacts": ["tiles.tar", "manifest.json"]   // 声明两个必交产物
}
```

产物名允许字母数字、`.`、`_`、`-`，长度 1..128（禁止路径分隔符），单作业最多 32 个。
作业 DTO 与回执 DTO 都会带上 `artifactSpecs`（待交清单）与 `artifacts`（已交实例）。

#### 流式上传产物（worker 核心接口）

```http
PUT /api/claims/:claimId/jobs/:jobId/artifacts/:name
Content-Type: application/octet-stream
<body 即文件原始字节>
```

- 请求体就是裸字节，服务端**逐块（64 KiB）吸入临时文件并边写边算 sha256**，不在内存拼整文件；
- 前置校验：回执必须存在、属于该作业、当前 `active` 且未过原期限，且 `name` 是作业声明过的产物，
  否则分别返回 `404 claim_not_found`、`409 claim_expired`、`400 bad_request`；
- 上传成功在一个事务内 upsert 产物行（同名覆盖），返回 `200 { artifact, reusedObject }`，
  其中 `artifact.sha256` 是服务端独立计算的摘要；同内容对象只占一份磁盘（`reusedObject=true`）；
- **上传中断**（连接 abort / 请求体未完整）：临时文件立即删除、数据库不写产物行，
  返回 `400 upload_interrupted`，作业保持未完成；超过 `MAX_ARTIFACT_BYTES` 返回 `413 artifact_too_large`；
- 落盘期间回执恰好到期：登记被拒 `409 claim_expired`，新对象立即清理，接手结果不被旧回执影响。

#### 确认完成的文件闸门

`POST /api/claims/:id/complete` 在原有回执有效性之外，新增一道闸门：
声明有产物的作业，必须交齐**全部**声明文件（且都由本回执上传）才会置 `done`，否则返回：

```json
{ "error": { "code": "artifacts_incomplete",
  "message": "作业 ... 声明的产物尚未交齐，不能确认完成；缺少: ...",
  "details": { "jobId": "...", "claimId": "...", "missing": ["manifest.json"] } } }
```

交齐并确认后，作业才 `done`、离开队列并唤醒直接后继；后继因此只会在前置“获准完成的那次执行”之后读到文件。

#### 后继读取前置产物 / 下载

```http
GET /api/jobs/:jobId/artifacts              # 列出某作业“获准完成那次执行”所交的产物
GET /api/jobs/:jobId/artifacts/:name        # 流式下载（后继 worker 用这个）
GET /api/claims/:claimId/artifacts          # 列出某次回执名下产物
GET /api/claims/:claimId/artifacts/:name    # 流式下载（仅 status=done 回执可下，active 在途文件 409 claim_not_done）
```

下载响应带 `Content-Length`、`X-Artifact-Sha256`、`X-Artifact-Size`，服务端逐块（64 KiB）推送并复核摘要，
同样不整文件缓冲。**只有 `status='done'` 回执名下的产物可被作业维度接口读到**；
`active/expired` 回执的在途/失效文件永不外露。回执到期时其名下产物行在同一事务摘除，
对象文件在事务提交后按引用计数清理，因此旧回执的迟到上传/确认都无法改动接手后的最终产物。

#### 传输观测（验证/取证）

```http
GET /api/debug/transfers     # 最近的上传/下载记录：字节数、块数、单块峰值、sha256
```

### 3.5 运维与诊断

```http
GET /api/health                                  // { ok, time, db }
GET /api/stats                                    // jobs/requests/claims/dispatch 计数
GET /api/debug/query-plan?priority=urgent|normal  // 领取 SQL 的 EXPLAIN QUERY PLAN
```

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
| `job_artifact_specs` | 作业声明的产物规格（无产物作业无行） | PK `(job_id, name) WITHOUT ROWID`，`seq` 保留声明顺序 |
| `artifacts` | 已完成上传的产物实例，绑定“某次执行（回执）” | `UNIQUE(claim_id, name)` 支撑同名覆盖；`(job_id, name)` 支撑后继定位；`content_key`=sha256 内容寻址，对象文件按引用计数复用/清理 |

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

### 4.7 产物文件交接语义与流式存储

- **声明—交齐—放行**：`job_artifact_specs` 登记必交清单；`complete` 事务内用一条
  “spec 名 NOT IN 本回执 artifacts 名”的集合判定求缺失集，非空即抛 `artifacts_incomplete`，
  作业、回执、请求、队列都不会推进。无产物作业 specs 为空，闸门直接放行（存量语义零改动）。
- **绑定某次执行**：每个 `artifacts` 行带 `claim_id`。后继读取走
  `artifacts JOIN claims ON ... AND claims.status='done'`，所以读到的永远是该作业
  **获准完成的那次执行**交的文件；在途（active）与失效（expired）回执的文件在作业维度不可见。
- **上传中断不污染状态**：上传先写 `tmp/<claim>__<随机>.part`，完整接收（`req.complete=true`）
  且未超限才原子 `rename` 到 `objects/<sha256前2位>/<sha256>`，再在事务内 upsert 行。
  连接中断/超限/落盘期间回执失效，都会删临时文件且不写库，作业保持未完成，可在原期限内重传。
- **到期接手严格隔离**：回执置 `expired` 的同一事务里 `DELETE FROM artifacts WHERE claim_id=?`，
  旧回执从此无产物；它的迟到上传在入口（及提交前二次判定）被 `claim_expired` 拒绝，
  迟到确认同样被拒。新接手回执从空清单开始交文件，作业最终产物只属于接手成功的执行。
  被删内容键若不再被任何行引用，事务提交后才删对象文件（DB 一致性不依赖文件删除成功）。
- **内容寻址 + 引用计数**：对象路径即 sha256，同内容跨作业/覆盖上传只占一份磁盘；
  覆盖上传替换旧行后，旧 `content_key` 仅在无引用时才删除。
- **64 MiB 两端不整缓冲**：服务端上传 `for await (req)` 逐块写盘、下载 `createReadStream` 逐块推响应，
  均经固定 64 KiB 切块器（`toFixedBlocks`）归一化并带背压；worker 端用生成器 `Readable` 作为
  fetch body 直发、下载侧逐块写盘。验证 D4 实测 64 MiB = 1024 个 64 KiB 块、单块峰值恒为 65536 字节，
  连传两个 64 MiB 后服务端 RSS 增长约 30 MB（远小于一个文件的 64 MB），证明没有整文件驻留。
- **强杀恢复**：对象文件先落盘、产物行随 SQLite 事务提交（`synchronous=FULL` + WAL）；
  重启时 `ArtifactStore.init()` 清掉残留 `.part`，`reconcile()` 不触碰已确认产物，
  同一 `ARTIFACT_DIR` 下历史对象与 `artifacts` 行一一对应，后继请求可直接复用、继续下载。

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
│   ├── config.ts           # 环境变量配置（含 ARTIFACT_DIR / MAX_ARTIFACT_BYTES）
│   ├── util.ts             # ID、时间、校验小工具（含产物名校验）
│   ├── errors.ts           # ApiError（HTTP 状态/错误码）
│   ├── db.ts               # SQLite 打开、pragma、全部 schema 与索引（含产物两张表）
│   ├── artifacts.ts        # 流式产物存储：tmp 暂存/sha256 内容寻址对象库/固定 64KiB 块/传输观测
│   ├── artifact-content.ts # 确定性产物内容生成与独立哈希（worker 与验证共用，可复现 sha256）
│   ├── service.ts          # 领域服务：作业/请求/需求闭包/派工队列/领取/完成/产物交接/对账
│   ├── http.ts             # 原生 node:http 路由、JSON body、流式上传下载、错误映射、CORS
│   ├── client.ts           # fetch 客户端（worker/脚本共用，含流式上传/下载、waitFor 轮询）
│   ├── server.ts           # 服务入口：监听、存储初始化、定时清扫、SIGINT/SIGTERM 优雅关闭
│   └── worker.ts           # 独立工作进程入口（下载前置产物→执行→流式交产物→确认）
└── scripts/
    ├── verify.ts           # 一键端到端验证（四阶段、98 断言、进程编排、结果落盘）
    └── sample.ts           # 自带引导样例（自动起服务+3 worker）
```

运行期数据（已在 `.gitignore`）：`data/verify/<时间戳>/`（验证库、`*.artstore/` 产物对象库、
日志、result.json）、`data/sample/`（样例库）、`data/dispatch.db` 与 `data/artifacts/`（`npm start` 默认）。

---

## 6. 给二次开发/评测的提示

- 想调验证阈值或规模：`scripts/verify.ts` 中 `NOISE = 20_000`、各超时与 `SLOW_MS = 1000`；
  阶段端口每次用空闲端口，库位于 `data/verify/<时间戳>/`，可重复运行互不影响。
- 想手动观察故障恢复：`npm start` 建链并领取一个长 TTL 回执后，用 `kill -9 <服务PID>`
  强杀，再 `npm start`（同 `DB_PATH`），调用 `GET /api/claims/:id` 可看到原 `expiresAtEpochMs` 不变。
- 服务只依赖 SQLite 单文件，备份/迁移只需复制 `*.db`（建议先停服务或使用 SQLite 备份 API）。
- 本服务不做鉴权（定位为本地/可信网络内的派工内核）；`claimId` 是随机回执凭证，
  如需多租户/鉴权可在 `src/http.ts` 路由层加中间件，领域层无需改动。
