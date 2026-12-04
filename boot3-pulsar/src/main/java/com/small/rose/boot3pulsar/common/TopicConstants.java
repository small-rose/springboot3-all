package com.small.rose.boot3pulsar.common;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ TopicConstants ] 说明： 无
 * @Function: 功能描述： 所有 topic / subscription 常量集中管理
 * @Date: 2026/12/4 周五 14:40
 * @Version: v1.0
 */
public final class TopicConstants {


    private TopicConstants() {}

    // 场景1: 1对1
    public static final String ORDER_P2P = "persistent://public/default/order-p2p";

    // 场景2: 1对N扇出
    public static final String ORDER_FANOUT = "persistent://public/default/order-fanout";

    // 场景3/4: N对N竞争
    public static final String ORDER_M2M = "persistent://public/default/order-m2m";

    // 顺序场景（分区Topic）
    public static final String ORDER_ORDERED = "persistent://public/default/order-ordered";

    // 延迟消息
    public static final String ORDER_DELAY = "persistent://public/default/order-delay";

    // 事务输入
    public static final String ORDER_TXN_IN = "persistent://public/default/order-txn-in";

    // 事务输出
    public static final String ORDER_TXN_OUT = "persistent://public/default/order-txn-out";


    // 死信队列
    public static final String ORDER_DEAD_QUEEN = "persistent://public/default/dlq-common";

}
