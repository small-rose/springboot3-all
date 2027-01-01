package com.small.rose.boot3rocketmq.producer;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import com.small.rose.boot3rocketmq.dto.ReplyEvent;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.requestreply.ReplyingKafkaTemplate;
import org.springframework.kafka.requestreply.RequestReplyFuture;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ ReplyProducer ] 案例 13：请求-响应（ReplyingKafkaTemplate）
 * @Function: 发送请求后等待应答 Topic 的 ReplyEvent，通过 correlationId 关联
 * @Version: v1.0
 */
@Component
public class ReplyProducer {

    private final ReplyingKafkaTemplate<String, Object, Object> replyingKafkaTemplate;

    public ReplyProducer(
            @Qualifier("replyingKafkaTemplate") ReplyingKafkaTemplate<String, Object, Object> replyingKafkaTemplate) {
        this.replyingKafkaTemplate = replyingKafkaTemplate;
    }

    public String request(OrderEvent event) throws Exception {
        ProducerRecord<String, Object> record = new ProducerRecord<>(
                TopicConstants.ORDER_REPLY, event.orderId(), event);
        RequestReplyFuture<String, Object, Object> future = replyingKafkaTemplate.sendAndReceive(record);
        org.apache.kafka.clients.consumer.ConsumerRecord<String, Object> reply =
                future.get(10, TimeUnit.SECONDS);
        Object value = reply.value();
        String result = value instanceof ReplyEvent re
                ? String.format("correlationId=%s code=%s message=%s", re.correlationId(), re.code(), re.message())
                : String.valueOf(value);
        System.out.println("[请求-响应] " + result);
        return result;
    }
}
