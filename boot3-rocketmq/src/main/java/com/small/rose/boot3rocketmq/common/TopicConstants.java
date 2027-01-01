package com.small.rose.boot3rocketmq.common;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ TopicConstants ] Topic / ConsumerGroup / Tag / 系统 Topic 常量集中定义
 * @Function: 功能：统一管理 18 个案例使用的 Topic 名、消费组名、Tag 表达式
 * @Scenario: 场景：
 *            A 层：order-p2p / order-fanout / order-m2m / order-ordered / order-delay
 *            B 层：order-txn / order-filter-tag / order-filter-sql / order-global /
 *                  order-batch / order-oneway / order-reply / order-retry / order-pull
 * @Solution: 方案：常量与业务代码分离；Topic 名的 %RETRY% / %DLQ% 前缀由 Broker 自动生成，此处仅存业务 Topic
 * @Important: 重要：RocketMQ 的 Topic 需预先通过 mqadmin 创建（docs/rocketmq/init-topics.sh），
 *            客户端不会自动建 Topic（与 Kafka 的 NewTopic Bean 不同）
 * @Date: 2026/12/6 周日 14:05
 * @Version: v1.0
 */
public final class TopicConstants {

    private TopicConstants() {
    }

    // ===== A 层：基础消息模型 =====

    /** 场景 1 点对点：单 group 单实例集群消费 */
    public static final String ORDER_P2P = "order-p2p";

    /** 场景 2 广播扇出：同 group + BROADCASTING 模型，每个实例收全量 */
    public static final String ORDER_FANOUT = "order-fanout";

    /** 场景 3 竞争消费：同 group 多实例集群消费，消息分摊 */
    public static final String ORDER_M2M = "order-m2m";

    /** 场景 4 按 key 保序：多队列 + syncSendOrderly + MessageListenerOrderly */
    public static final String ORDER_ORDERED = "order-ordered";

    /** 场景 5 原生延迟：syncSendDelayTimeSeconds / delayLevel */
    public static final String ORDER_DELAY = "order-delay";

    // ===== B 层：RocketMQ 特有机制 =====

    /** 场景 6 事务半消息 + 回查 */
    public static final String ORDER_TXN = "order-txn";

    /** 场景 7 Tag 过滤 */
    public static final String ORDER_FILTER_TAG = "order-filter-tag";

    /** 场景 8 SQL92 属性过滤 */
    public static final String ORDER_FILTER_SQL = "order-filter-sql";

    /** 场景 9 全局顺序：单队列 Topic */
    public static final String ORDER_GLOBAL = "order-global";

    /** 场景 10 批量收发 */
    public static final String ORDER_BATCH = "order-batch";

    /** 场景 11 单向发送 */
    public static final String ORDER_ONEWAY = "order-oneway";

    /** 场景 12 请求-响应：请求 Topic */
    public static final String ORDER_REPLY = "order-reply";

    /** 场景 13 重试与死信 */
    public static final String ORDER_RETRY = "order-retry";

    /** 场景 15 Pull 拉取消费 */
    public static final String ORDER_PULL = "order-pull";

    // ===== 消费组 =====

    public static final String GID_P2P = "gid-p2p";
    public static final String GID_FANOUT = "gid-fanout";
    public static final String GID_M2M = "gid-m2m";
    public static final String GID_ORDERED = "gid-ordered";
    public static final String GID_DELAY = "gid-delay";
    public static final String GID_TXN = "gid-order-txn";
    public static final String GID_FILTER_TAG = "gid-filter-tag";
    public static final String GID_FILTER_SQL = "gid-filter-sql";
    public static final String GID_GLOBAL = "gid-global";
    public static final String GID_BATCH = "gid-batch";
    public static final String GID_ONEWAY = "gid-oneway";
    public static final String GID_REPLY = "gid-reply";
    public static final String GID_RETRY = "gid-retry";
    public static final String GID_PULL = "gid-pull";

    // ===== Tag 表达式 =====

    /** Tag 过滤：只订阅 CREATED / PAID 两类订单事件 */
    public static final String TAG_CREATED = "CREATED";
    public static final String TAG_PAID = "PAID";
    public static final String TAG_FILTER_EXPRESSION = TAG_CREATED + " || " + TAG_PAID;
}
