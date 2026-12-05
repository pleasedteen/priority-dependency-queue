#!/usr/bin/env bash
# 地图发布派工服务 · curl 接口样例
# 用法：先在另一个终端执行 `npm start`（默认 http://127.0.0.1:8787），
#       然后 `bash examples/demo-curl.sh`
# 依赖：curl、python3（用于从响应中提取回执 ID；也可手动复制）
set -euo pipefail

BASE_URL="${BASE_URL:-http://127.0.0.1:8787}"
PY="python3"

echo "== 0. 健康检查 / 统计 =="
curl -sS "$BASE_URL/api/health"; echo
curl -sS "$BASE_URL/api/stats"; echo

echo "== 1. 登记作业链（前置必须已登记；底层声明一个产物文件 tiles.tar） =="
curl -sS -X POST "$BASE_URL/api/jobs" -d '{"jobId":"demo-base","title":"基础底图"}' >/dev/null
curl -sS -X POST "$BASE_URL/api/jobs" -d '{"jobId":"demo-tiles","title":"瓦片切分","dependencies":["demo-base"],"artifacts":["tiles.tar"]}' >/dev/null
curl -sS -X POST "$BASE_URL/api/jobs" -d '{"jobId":"demo-publish","title":"发布上线","dependencies":["demo-tiles"]}' | python3 -m json.tool

echo "== 2. 发起紧急发布请求（优先级传播到整条链） =="
curl -sS -X POST "$BASE_URL/api/requests" \
  -d '{"requestId":"demo-req-urgent","targetJobId":"demo-publish","priority":"urgent"}' \
  | $PY -c 'import sys,json; r=json.load(sys.stdin)["request"]; print("request",r["id"],r["priority"],r["status"]); [print("  chain:",n["id"],n["status"],n["priority"],n["ready"]) for n in r["chain"]]'

echo "== 3. worker 领取下一项（应拿到最底层 demo-base / urgent；无产物作业） =="
CLAIM=$(curl -sS -X POST "$BASE_URL/api/claims/next" \
  -d '{"workerId":"curl-worker-1","ttlMs":30000}' \
  | $PY -c 'import sys,json; print(json.load(sys.stdin)["claim"]["claimId"])')
echo "claimId=$CLAIM"

echo "== 4. 确认完成无产物底层（随后 demo-tiles 被唤醒） =="
curl -sS -X POST "$BASE_URL/api/claims/$CLAIM/complete" -d '{"workerId":"curl-worker-1"}' \
  | $PY -c 'import sys,json; c=json.load(sys.stdin)["claim"]; print("claim",c["claimId"],c["status"],"job",c["jobId"])'

echo "== 4b. 领取带产物作业 demo-tiles，先演示“未交齐文件不能完成” =="
TILES_CLAIM=$(curl -sS -X POST "$BASE_URL/api/claims/next" \
  -d '{"workerId":"curl-worker-1","ttlMs":30000}' \
  | $PY -c 'import sys,json; c=json.load(sys.stdin)["claim"]; print(c["claimId"])')
echo "tiles claimId=$TILES_CLAIM（待交产物 tiles.tar）"
echo "  -- 缺文件直接确认（预期 409 artifacts_incomplete）："
curl -sS -X POST "$BASE_URL/api/claims/$TILES_CLAIM/complete" -d '{"workerId":"curl-worker-1"}' \
  | $PY -c 'import sys,json; e=json.load(sys.stdin)["error"]; print("   ",e["code"],"缺少:",e["details"]["missing"])'

echo "  -- 流式上传产物（请求体即文件裸字节，支持任意大小、不整缓冲）："
head -c 1048576 /dev/urandom > /tmp/demo-tiles.tar
curl -sS -X PUT --data-binary @/tmp/demo-tiles.tar \
  "$BASE_URL/api/claims/$TILES_CLAIM/jobs/demo-tiles/artifacts/tiles.tar" \
  | $PY -c 'import sys,json; a=json.load(sys.stdin)["artifact"]; print("    已上传",a["name"],a["sizeBytes"],"字节 sha256=",a["sha256"][:16],"…")'

echo "  -- 交齐后确认完成："
curl -sS -X POST "$BASE_URL/api/claims/$TILES_CLAIM/complete" -d '{"workerId":"curl-worker-1"}' \
  | $PY -c 'import sys,json; c=json.load(sys.stdin)["claim"]; print("   claim",c["claimId"],c["status"],"job",c["jobId"])'

echo "  -- 后继可流式下载前置“获准完成那次执行”所交的文件并校验："
curl -sS "$BASE_URL/api/jobs/demo-tiles/artifacts/tiles.tar" -o /tmp/demo-tiles.dl \
  -D - | $PY -c 'import sys; [print("   ",h.strip()) for h in sys.stdin if h.lower().startswith(("x-artifact","content-length"))]' || true
cmp /tmp/demo-tiles.tar /tmp/demo-tiles.dl && echo "    下载文件与上传字节一致 ✔"
rm -f /tmp/demo-tiles.tar /tmp/demo-tiles.dl

echo "== 5. 调级 / 撤回示例（对未完成请求） =="
curl -sS -X POST "$BASE_URL/api/requests/demo-req-urgent/priority" -d '{"priority":"normal"}' | $PY -c 'import sys,json; print("downgrade ->",json.load(sys.stdin)["request"]["priority"])'
# 此时 demo-tiles 已可领；若继续领取并完成 demo-tiles、demo-publish，请求会变为 done。
echo "（也可以在另一个终端运行 npm run worker，让真实 worker 进程把剩余作业跑完）"

echo "== 6. 查询 =="
curl -sS "$BASE_URL/api/requests/demo-req-urgent" | python3 -m json.tool
curl -sS "$BASE_URL/api/jobs/demo-publish" | python3 -m json.tool

echo "完成。更多接口场景见 README.md；完整自动验证请运行 npm run verify。"
