package com.small.rose.boot3rocketmq.common;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ MessageKeys ] 消息 Header / 用户属性 Key 常量
 * @Function: 功能：定义 traceId、业务 key、SQL92 过滤属性的标准键名
 * @Scenario: 场景 8（SQL92 过滤）用用户属性筛选；场景 16（消息轨迹）用 traceId 串起链路
 * @Solution: 方案：常量统一定义，避免生产端与消费端 Key 拼写不一致导致过滤失效
 * @Important: 重要：SQL92 属性过滤需在 Broker 开启 enablePropertyFilter=true
 * @Date: 2026/12/6 周日 14:05
 * @Version: v1.0
 */
public final class MessageKeys {

    private MessageKeys() {
    }

    /** 链路追踪 ID：贯穿生产者与消费者日志 */
    public static final String TRACE_ID = "traceId";

    /** 业务主键：RocketMQ 的 KEYS，用于按 MessageKey 查询消息 */
    public static final String BUSINESS_KEY = "KEYS";

    /** SQL92 用户属性：订单金额（数值型，支持 > < 比较） */
    public static final String PROP_AMOUNT = "amount";

    /** SQL92 用户属性：订单渠道（字符串型，支持 = 与 IN 判断） */
    public static final String PROP_CHANNEL = "channel";

    /** SQL92 用户属性：用户等级（用于 VIP 订单筛选） */
    public static final String PROP_VIP = "vip";
}
