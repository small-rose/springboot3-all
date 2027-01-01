package com.small.rose.boot3rocketmq.consumer.delay;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.DelayEnvelope;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.LocalDateTime;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ DelayConsumer ] 延迟消息消费者（场景 5）
 * @Function: 功能：接收延迟投递的 DelayEnvelope，对比计划时间与实际时间验证延迟生效
 * @Scenario: 场景 5（延迟消息）：订单超时关单、定时提醒
 * @Solution: 方案：
 *            消息体为 DelayEnvelope（内嵌 OrderEvent + plannedDeliverTime），
 *            消费时打印 plannedDeliverTime 与当前时间差，验证 Broker 延迟投递是否准确
 * @Important: 重要：
 *            1. 延迟时长由 Broker 控制；本消费者只做「收到时间」的观测
 *            2. 若用 sendByLevel（档位）发送，消息体是 OrderEvent 而非 DelayEnvelope，
 *               此时本消费者会反序列化失败——验证任意秒级延迟请用 sendBySeconds 接口
 * @Date: 2026/12/6 周日 15:10
 * @Version: v1.0
 */
@Slf4j
@Component
@RocketMQMessageListener(
        topic = TopicConstants.ORDER_DELAY,
        consumerGroup = TopicConstants.GID_DELAY)
public class DelayConsumer implements RocketMQListener<DelayEnvelope> {

    @Override
    public void onMessage(DelayEnvelope envelope) {
        OrderEvent event = envelope.payload();
        // 计算实际接收时间与计划投递时间的偏差，验证 Broker 延迟精度
        long deviationMs = Duration.between(envelope.plannedDeliverTime(), LocalDateTime.now()).toMillis();
        log.info("[延迟消费者] 收到订单: orderId={}, 期望延迟={}s, 投递偏差={}ms",
                event.orderId(), envelope.delaySeconds(), deviationMs);
    }
}
