#!/usr/bin/env bash
# ============================================================
# Topic 初始化脚本（18 个案例所需 Topic + 消费组）
# 【重要】仅提供，不自动执行；用户自行搭建 Broker 后执行
# 用法：在 RocketMQ 安装目录执行 ROCKETMQ_HOME=/path/to/rocketmq bash init-topics.sh
# 需要 mqadmin（位于 $ROCKETMQ_HOME/bin/mqadmin）
# ============================================================
set -e

ROCKETMQ_HOME="${ROCKETMQ_HOME:-/opt/rocketmq}"
NAMESRV="${NAMESRV:-127.0.0.1:9876}"
MQADMIN="$ROCKETMQ_HOME/bin/mqadmin"

# 建 Topic：参数：Topic 名 队列数 权限（6=读写）
create_topic() {
  local topic="$1"
  local queues="$2"
  echo ">>> 创建 Topic: $topic (queues=$queues)"
  "$MQADMIN" updateTopic -n "$NAMESRV" -c DefaultCluster -t "$topic" -r "$queues" -w "$queues" -p 6 || true
}

# A 层基础模型
create_topic order-p2p 4           # 场景 1/16：点对点 + 轨迹
create_topic order-fanout 4        # 场景 2：广播扇出
create_topic order-m2m 4           # 场景 3：竞争消费（队列数=并行度上限）
create_topic order-ordered 8       # 场景 4：按 key 分区顺序
create_topic order-delay 4         # 场景 5：延迟消息

# B 层特有机制
create_topic order-txn 4           # 场景 6：事务消息
create_topic order-filter-tag 4    # 场景 7：Tag 过滤
create_topic order-filter-sql 4    # 场景 8：SQL92 过滤（Broker 需 enablePropertyFilter=true）
create_topic order-global 1        # 场景 9：全局顺序（必须 1 队列）
create_topic order-batch 4         # 场景 10：批量收发
create_topic order-oneway 4        # 场景 11：单向发送
create_topic order-reply 4         # 场景 12：请求-响应
create_topic order-retry 4         # 场景 13：重试与死信
create_topic order-pull 4          # 场景 14/15：重投控制 + Pull 拉取

echo ">>> Topic 创建完成。查看列表："
"$MQADMIN" topicList -n "$NAMESRV"

echo ">>> 提示：死信 Topic（%DLQ%gid-retry）与重试 Topic（%RETRY%gid-retry）"
echo "    由 Broker 在首次产生死信/重试时自动创建，无需手动建。"
