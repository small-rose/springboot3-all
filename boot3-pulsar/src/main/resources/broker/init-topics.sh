#!/bin/bash
# Pulsar Topic 初始化脚本（需在 Pulsar 集群上执行）

NS=public/default

echo "创建非分区 Topic..."
bin/pulsar-admin topics create persistent://$NS/order-p2p
bin/pulsar-admin topics create persistent://$NS/order-fanout
bin/pulsar-admin topics create persistent://$NS/order-m2m
bin/pulsar-admin topics create persistent://$NS/order-delay
bin/pulsar-admin topics create persistent://$NS/order-txn-in
bin/pulsar-admin topics create persistent://$NS/order-txn-out
bin/pulsar-admin topics create persistent://$NS/dlq-common

echo "创建分区 Topic（12 分区，用于顺序消费）..."
bin/pulsar-admin topics create-partitioned-topic persistent://$NS/order-ordered --partitions 12

echo "启用延迟消息特性（命名空间级别）..."
bin/pulsar-admin namespaces enable-delayed-message $NS

echo "初始化事务协调器元数据（首次部署需要执行）..."
bin/pulsar initialize-transaction-coordinator-metadata -cs localhost:2181 -c standalone

echo "所有 Topic 创建完毕！"