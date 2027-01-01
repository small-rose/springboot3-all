package com.small.rose.boot3rocketmq.dto;

import java.time.LocalDateTime;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ PaymentEvent ] 支付事件：差异化消息体示例（与 OrderEvent 同 Topic 不同 JsonType）
 * @Function: 功能：演示一个 RocketMQ 集群承载多类型 JSON 消息，消费端按 @RocketMQMessageListener 的
 *            ObjectMapper + type 字段反序列化为不同 DTO
 * @Scenario: 场景 8（SQL92 过滤）：用 channel 用户属性筛选支付渠道；差异化消息体展示
 * @Solution: 方案：生产者用 RocketMQTemplate.syncSend(topic, payload) 发送 record；
 *            消费者用 RocketMQMessageListener 的 clazz 指定目标类型（各监听器独立 Topic 避免混反序列化）
 * @Important: 重要：同 Topic 多类型消息需 RocketMQ 5.x 客户端的类型头支持；本模块按「不同 Topic 不同消息体」
 *            方式演示，避免反序列歧义
 * @Date: 2026/12/6 周日 14:12
 * @Version: v1.0
 *
 * @param orderId   关联订单号
 * @param channel   支付渠道：ALIPAY / WECHAT / UNIONPAY
 * @param amount    支付金额
 * @param paidAt    支付完成时间
 */
public record PaymentEvent(
        String orderId,
        String channel,
        String amount,
        LocalDateTime paidAt) {

    public static PaymentEvent of(String orderId, String channel, String amount) {
        return new PaymentEvent(orderId, channel, amount, LocalDateTime.now());
    }
}
