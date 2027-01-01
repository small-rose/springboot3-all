package com.small.rose.boot3rocketmq.dto;

import java.time.LocalDateTime;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ PaymentEvent ] 差异化消息体示例：支付事件
 * @Function: 演示同一 Kafka 集群承载不同消息体（订单 vs 支付），验证多类型 JSON 反序列化
 * @Version: v1.0
 *
 * @param paymentId 支付流水号
 * @param orderId   关联订单号
 * @param channel   支付渠道
 * @param amount    金额
 * @param paidAt    支付时间
 */
public record PaymentEvent(
        String paymentId,
        String orderId,
        String channel,
        String amount,
        LocalDateTime paidAt) {

    public static PaymentEvent of(String orderId, String channel, String amount) {
        return new PaymentEvent(
                "PAY-" + System.currentTimeMillis(),
                orderId,
                channel,
                amount,
                LocalDateTime.now());
    }
}
