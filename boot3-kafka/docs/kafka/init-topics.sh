#!/usr/bin/env bash
# Kafka Topic 初始化脚本（可选：应用启动时 NewTopic Bean 也会自动补建）
# 使用：在 Kafka 安装目录或容器内执行，确保 kafka-topics.sh 可用
set -e

BOOTSTRAP="${BOOTSTRAP:-localhost:9092}"
TOPIC="kafka-topics.sh --bootstrap-server ${BOOTSTRAP} --create --if-not-exists --replication-factor 1"

# A 层
${TOPIC} --topic order-p2p --partitions 1
${TOPIC} --topic order-fanout --partitions 1
${TOPIC} --topic order-m2m --partitions 6
${TOPIC} --topic order-ordered --partitions 12
${TOPIC} --topic order-delay --partitions 1
${TOPIC} --topic order-delay-target --partitions 1

# B 层
${TOPIC} --topic order-partition --partitions 4
${TOPIC} --topic order-batch --partitions 2
${TOPIC} --topic order-txn-in --partitions 1
${TOPIC} --topic order-txn-out --partitions 1
${TOPIC} --topic order-idempotent --partitions 1
${TOPIC} --topic order-retry --partitions 1
${TOPIC} --topic order-retry-retry-3000 --partitions 1
${TOPIC} --topic order-retry-retry-6000 --partitions 1
${TOPIC} --topic order-retry-retry-12000 --partitions 1
${TOPIC} --topic order-retry-dlt --partitions 1
${TOPIC} --topic order-manual --partitions 1
${TOPIC} --topic order-seek --partitions 1
${TOPIC} --topic order-reply --partitions 1
${TOPIC} --topic order-reply-target --partitions 1

echo "Topic 初始化完成"
kafka-topics.sh --bootstrap-server ${BOOTSTRAP} --list
