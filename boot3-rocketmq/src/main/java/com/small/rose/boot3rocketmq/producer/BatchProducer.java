package com.small.rose.boot3rocketmq.producer;

import com.small.rose.boot3rocketmq.dto.OrderEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ BatchProducer ] 批量消息生产者（场景 10）
 * @Function: 功能：用 syncSend(topic, Collection<Message>) 一次发送多条消息
 * @Scenario: 场景 10（批量收发）：订单批量导入、日志批量上报，降低网络往返开销
 * @Solution: 方案：
 *            RocketMQ 的批量发送要求同一批消息【同 Topic + 同逻辑 Broker + 同 Transaction】，
 *            客户端会自动按 Broker 分组拆分。本例构造 List<Message> 一次提交。
 * @Important: 重要：
 *            1. 批量消息总大小不能超过 Broker 的 maxMessageSize（默认 4MB）
 *            2. 批量消息无法设置不同 Tag / 不同延迟级别（需拆分多批）
 *            3. 消费端用 MessageListenerConcurrently 一次收到多条（RocketMQ 批量拉取）
 * @Date: 2026/12/6 周日 15:30
 * @Version: v1.0
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class BatchProducer {

    private final RocketMQTemplate rocketMQTemplate;

    /** 批量发送订单事件，返回 Broker 确认结果 */
    public SendResult sendBatch(String topic, List<OrderEvent> events) {
        List<org.springframework.messaging.Message<OrderEvent>> messages = events.stream()
                .map(event -> MessageBuilder.withPayload(event).build())
                .toList();
        SendResult result = rocketMQTemplate.syncSend(topic, messages, 5000);
        log.info("[批量生产者] 发送 {} 条成功: msgId={}, queue={}",
                events.size(), result.getMsgId(), result.getMessageQueue().getQueueId());
        return result;
    }
}
