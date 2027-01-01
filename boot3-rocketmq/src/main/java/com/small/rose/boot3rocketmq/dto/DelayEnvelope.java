package com.small.rose.boot3rocketmq.dto;

import java.time.LocalDateTime;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ DelayEnvelope ] 延迟/定时消息信封：记录投递时刻与业务载荷
 * @Function: 功能：包装延迟发送的 OrderEvent，附带 plannedDeliverTime 便于验证延迟是否生效
 * @Scenario: 场景 5（原生延迟）：Broker 按 delayLevel 或 5.x 任意秒级延迟投递；
 *            消费者收到后对比 plannedDeliverTime 与实际接收时间
 * @Solution: 方案：信封内嵌业务 OrderEvent，序列化为 JSON；消费端取出 payload 处理
 * @Important: 重要：延迟时长由 Broker 控制（不是本对象控制），plannedDeliverTime 仅作验证标记
 * @Date: 2026/12/6 周日 14:14
 * @Version: v1.0
 *
 * @param payload           业务载荷
 * @param delaySeconds      期望延迟秒数
 * @param plannedDeliverTime 期望投递时刻（用于日志对比）
 */
public record DelayEnvelope(
        OrderEvent payload,
        long delaySeconds,
        LocalDateTime plannedDeliverTime) {

    public static DelayEnvelope of(OrderEvent payload, long delaySeconds) {
        return new DelayEnvelope(payload, delaySeconds, LocalDateTime.now().plusSeconds(delaySeconds));
    }
}
