package com.small.rose.boot3rocketmq.producer;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import com.small.rose.boot3rocketmq.dto.PaymentEvent;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ SimpleProducer ] 基础发送：同步 / 异步回调 / Header 透传 / 差异化消息体
 * @Function: 案例 1/2/3 基础发送；案例 9 幂等发送；案例 14 Header 透传；订单 + 支付双消息体
 * @Version: v1.0
 */
@Component
public class SimpleProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public SimpleProducer(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /** 异步发送 + 回调打印分区/offset */
    public void sendAsync(String topic, String key, Object payload) {
        kafkaTemplate.send(topic, key, payload).whenComplete((result, ex) -> {
            if (ex == null) {
                RecordMetadata meta = result.getRecordMetadata();
                System.out.printf("[生产者] 异步发送成功 topic=%s partition=%d offset=%d%n",
                        meta.topic(), meta.partition(), meta.offset());
            } else {
                System.err.println("[生产者] 异步发送失败: " + ex.getMessage());
            }
        });
    }

    /** 同步发送，返回分区/offset，供 REST 接口回显 */
    public String sendAndWait(String topic, String key, Object payload) throws Exception {
        SendResult<String, Object> result = kafkaTemplate.send(topic, key, payload).get(5, TimeUnit.SECONDS);
        RecordMetadata meta = result.getRecordMetadata();
        return String.format("partition=%d offset=%d", meta.partition(), meta.offset());
    }

    /** 案例 9：幂等发送 —— 相同 key 重复发送不产生重复语义 */
    public void sendIdempotent(String key, OrderEvent event) throws Exception {
        sendAndWait(TopicConstants.ORDER_IDEMPOTENT, key, event);
        sendAndWait(TopicConstants.ORDER_IDEMPOTENT, key, event);
        System.out.println("[幂等生产者] 同一 key 连续发送 2 次，依赖 enable.idempotence 避免重试重复");
    }

    /** 案例 14：Header 透传（traceId + source） */
    public String sendWithHeaders(String topic, String key, Object payload, String traceId) throws Exception {
        org.apache.kafka.common.header.internals.RecordHeaders headers =
                new org.apache.kafka.common.header.internals.RecordHeaders();
        headers.add(TopicConstants.HEADER_TRACE_ID, traceId.getBytes());
        headers.add(TopicConstants.HEADER_SOURCE, "boot3-kafka".getBytes());
        SendResult<String, Object> result = kafkaTemplate.send(
                new org.apache.kafka.clients.producer.ProducerRecord<>(topic, null, key, payload, headers))
                .get(5, TimeUnit.SECONDS);
        return String.format("traceId=%s partition=%d offset=%d", traceId,
                result.getRecordMetadata().partition(), result.getRecordMetadata().offset());
    }

    /** 差异化消息体：支付事件（与 OrderEvent 结构不同） */
    public String sendPayment(String orderId, String channel, String amount) throws Exception {
        PaymentEvent event = PaymentEvent.of(orderId, channel, amount);
        return sendAndWait(TopicConstants.ORDER_P2P, event.paymentId(), event);
    }
}
