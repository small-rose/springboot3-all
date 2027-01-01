package com.small.rose.boot3rocketmq.common;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ TopicConstants ] Topic / Group / 后缀常量集中定义
 * @Function: 所有案例统一引用此处常量，避免字符串散落
 * @Version: v1.0
 */
public final class TopicConstants {

    private TopicConstants() {
    }

    // ===== A 层：基础消息模型 =====
    public static final String ORDER_P2P = "order-p2p";
    public static final String ORDER_FANOUT = "order-fanout";
    public static final String ORDER_M2M = "order-m2m";
    public static final String ORDER_ORDERED = "order-ordered";       // 12 分区
    public static final String ORDER_DELAY = "order-delay";           // 延迟中转 Topic
    public static final String ORDER_DELAY_TARGET = "order-delay-target"; // 到期后转发目标

    // ===== B 层：Kafka 特有机制 =====
    public static final String ORDER_PARTITION = "order-partition";
    public static final String ORDER_BATCH = "order-batch";
    public static final String ORDER_TXN_IN = "order-txn-in";
    public static final String ORDER_TXN_OUT = "order-txn-out";
    public static final String ORDER_IDEMPOTENT = "order-idempotent";
    public static final String ORDER_RETRY = "order-retry";
    public static final String ORDER_RETRY_SUFFIX = "-retry";
    public static final String ORDER_DLT_SUFFIX = "-dlt";
    public static final String ORDER_MANUAL = "order-manual";
    public static final String ORDER_SEEK = "order-seek";
    public static final String ORDER_REPLY = "order-reply";
    public static final String ORDER_REPLY_TARGET = "order-reply-target";

    // ===== 消费者组 =====
    public static final String GROUP_P2P = "group-p2p";
    public static final String GROUP_FANOUT_A = "group-fanout-a";
    public static final String GROUP_FANOUT_B = "group-fanout-b";
    public static final String GROUP_FANOUT_C = "group-fanout-c";
    public static final String GROUP_COMPETING = "group-competing";
    public static final String GROUP_ORDERED = "group-ordered";
    public static final String GROUP_DELAY = "group-delay";
    public static final String GROUP_ORDERED_CONSUMER = "group-key-partitioned";
    public static final String GROUP_BATCH = "group-batch";
    public static final String GROUP_TXN = "group-txn";
    public static final String GROUP_IDEMPOTENT = "group-idempotent";
    public static final String GROUP_RETRY = "group-retry";
    public static final String GROUP_MANUAL = "group-manual";
    public static final String GROUP_SEEK = "group-seek";
    public static final String GROUP_ASSIGN = "group-assign";
    public static final String GROUP_REPLY = "group-reply";

    // ===== Header 键 =====
    public static final String HEADER_TRACE_ID = "traceId";
    public static final String HEADER_SOURCE = "source";
}
