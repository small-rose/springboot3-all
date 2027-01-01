#!/usr/bin/env bash
# ============================================================
# 真实 Broker 接口测试脚本（18 个案例全量触发）
# 【前提】1. 已启动 RocketMQ Broker（自建或 docker-compose）
#        2. 已执行 init-topics.sh 建好 Topic
#        3. 已启动本应用：mvn spring-boot:run（端口 8084）
# 【用法】bash docs/rocketmq/test-api.sh
# 【验证】执行后观察应用控制台，各消费者会打印对应场景日志
# ============================================================
set -u

BASE="http://localhost:8084/api/rocketmq"

call_api() {
  local desc="$1"
  local url="$2"
  echo ""
  echo "=== $desc ==="
  echo ">>> $url"
  curl -s -X POST --max-time 10 "$url"
  echo ""
}

echo "========== 健康检查 =========="
curl -s "$BASE/health"
echo ""

echo ""
echo "========== A 层：基础消息模型 =========="
call_api "场景1 点对点（同步）"      "$BASE/p2p?name=p2p-real"
call_api "场景1 点对点（异步）"      "$BASE/p2p?async=true"
call_api "场景2 广播扇出"           "$BASE/fanout?name=fanout-real"
call_api "场景3 竞争消费（5条）"    "$BASE/m2m?count=5"
call_api "场景4 按 key 保序（5条）" "$BASE/ordered?key=order-key-123&count=5"
call_api "场景5 延迟消息（10秒）"   "$BASE/delay?seconds=10"

echo ""
echo "========== B 层：RocketMQ 特有机制 =========="
call_api "场景6 事务消息（提交）"      "$BASE/txn"
call_api "场景6 事务消息（回滚对照）"  "$BASE/txn?fail=true"
call_api "场景7 Tag 过滤"             "$BASE/filter/tag?tag=CREATED"
call_api "场景8 SQL92 过滤（大额VIP）" "$BASE/filter/sql?vip=true&amount=200.00"
call_api "场景9 全局顺序（5条）"       "$BASE/global?count=5"
call_api "场景10 批量收发（5条）"      "$BASE/batch?count=5"
call_api "场景11 单向发送"            "$BASE/oneway"
call_api "场景12 请求-响应"           "$BASE/reply"
call_api "场景13 重试（成功）"        "$BASE/retry"
call_api "场景13 死信（重试耗尽）"    "$BASE/retry?dlq=true"
call_api "场景14 重投控制"           "$BASE/redeliver?fail=true"
call_api "场景15 Pull 拉取"          "$BASE/pull"
call_api "场景16 消息轨迹/Header"    "$BASE/trace"
call_api "场景18 大消息压缩"         "$BASE/compress"

echo ""
echo "========== 验证提示 =========="
echo "1. 广播扇出：应看到 [扇出消费者 A/B/C] 各打印一次相同订单"
echo "2. 竞争消费：应看到 [竞争消费者 A/B] 交替打印，每条只出现一次"
echo "3. 按 key 保序：相同 key 的 5 条应按发送顺序打印"
echo "4. 延迟消息：发送后约 10 秒才出现 [延迟消费者] 日志"
echo "5. 事务回滚：fail=true 的消息对消费者不可见"
echo "6. SQL92 过滤：vip=false 或小金额消息不会被消费"
echo "7. 死信：重试 3 次后进入 %DLQ%gid-retry，由 [死信消费者] 打印"
echo "8. 请求-响应：接口应返回 code=200（等待应答端回写）"
