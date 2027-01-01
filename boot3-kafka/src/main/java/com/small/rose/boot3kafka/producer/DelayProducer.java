package com.small.rose.boot3rocketmq.producer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.DelayEnvelope;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ DelayProducer ] 案例 5：延迟消息投递（延迟 Topic + 定时转发方案）
 * @Function: Kafka 无原生延迟队列；消息先写入 order-delay，信封携带 deliverAt / 目标 Topic，
 *            由 DelayScheduler 扫描到期后转发到 order-delay-target
 * @Version: v1.0
 */
@Component
public class DelayProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public DelayProducer(KafkaTemplate<String, Object> kafkaTemplate, ObjectMapper objectMapper) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    public String sendDelayed(int delaySeconds, OrderEvent event) throws Exception {
        long deliverAt = System.currentTimeMillis() + delaySeconds * 1000L;
        DelayEnvelope envelope = new DelayEnvelope(
                UUID.randomUUID().toString(),
                TopicConstants.ORDER_DELAY_TARGET,
                event.orderId(),
                objectMapper.writeValueAsString(event),
                deliverAt);
        kafkaTemplate.send(TopicConstants.ORDER_DELAY, envelope.id(), envelope)
                .get(5, TimeUnit.SECONDS);
        String result = String.format("delayId=%s 预计 %d 秒后投递目标 Topic=%s",
                envelope.id(), delaySeconds, envelope.targetTopic());
        System.out.println("[延迟生产者] " + result);
        return result;
    }
}
