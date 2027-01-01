package com.small.rose.boot3rocketmq.producer;

import com.small.rose.boot3rocketmq.dto.DelayEnvelope;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ DelayProducer ] 延迟消息生产者（场景 5）
 * @Function: 功能：
 *            1. sendByLevel：用 RocketMQ 原生 delayLevel（1s/5s/10s/30s/1m/... 共 18 级）
 *            2. sendBySeconds：用 5.x 客户端的 syncSendDelayTimeSeconds 实现任意秒级延迟
 * @Scenario: 场景 5（原生延迟）：订单超时未支付自动关单、定时提醒
 * @Solution: 方案：
 *            RocketMQ 原生支持延迟消息（与 Kafka 需定时转发、Pulsar 需开启命名空间不同）：
 *            - 4.x 使用 delayLevel（1~18 固定档位）
 *            - 5.x 支持任意秒级 delayTime（Broker 5.x 需开启定时器）
 *            本模块两种 API 均演示，由 curl 参数选择
 * @Important: 重要：
 *            1. delayLevel 档位由 Broker 的 messageDelayLevel 配置决定，默认 18 级
 *            2. 任意秒级延迟需 Broker 5.x；用 4.x Broker 时请用 sendByLevel
 *            3. 延迟消息投递前对消费者不可见，消费日志时间 - 发送时间 ≈ 延迟时长
 * @Date: 2026/12/6 周日 14:40
 * @Version: v1.0
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class DelayProducer {

    private final RocketMQTemplate rocketMQTemplate;

    /**
     * 按延迟档位发送（兼容 4.x / 5.x Broker）。
     *
     * @param topic      延迟 Topic
     * @param event      订单事件
     * @param delayLevel 延迟档位：1=1s, 2=5s, 3=10s, 4=30s, 5=1m, 6=2m, ...
     */
    public SendResult sendByLevel(String topic, OrderEvent event, int delayLevel) {
        SendResult result = rocketMQTemplate.syncSend(topic,
                org.springframework.messaging.support.MessageBuilder.withPayload(event).build(),
                5000, delayLevel);
        log.info("[延迟生产者] 按档位发送 level={}, orderId={}, msgId={}", delayLevel, event.orderId(), result.getMsgId());
        return result;
    }

    /**
     * 按任意秒数发送（需 Broker 5.x 的定时器支持）。
     * 用 DelayEnvelope 包装，记录计划投递时间供消费端验证。
     */
    public SendResult sendBySeconds(String topic, OrderEvent event, long delaySeconds) {
        DelayEnvelope envelope = DelayEnvelope.of(event, delaySeconds);
        SendResult result = rocketMQTemplate.syncSendDelayTimeSeconds(topic, envelope, delaySeconds);
        log.info("[延迟生产者] 按秒级发送 delay={}s, orderId={}, plannedDeliver={}, msgId={}",
                delaySeconds, event.orderId(), envelope.plannedDeliverTime(), result.getMsgId());
        return result;
    }
}
