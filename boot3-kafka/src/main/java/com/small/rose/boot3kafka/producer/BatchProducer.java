package com.small.rose.boot3rocketmq.producer;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ BatchProducer ] 案例 7：批量发送（配合 batch listener 消费）
 * @Function: 连续发 N 条，依赖 linger.ms / batch.size 由客户端聚合为批次
 * @Version: v1.0
 */
@Component
public class BatchProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public BatchProducer(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public String sendBatch(int count) {
        for (int i = 0; i < count; i++) {
            OrderEvent event = OrderEvent.of("batch-item-" + i, String.valueOf(10 + i));
            kafkaTemplate.send(TopicConstants.ORDER_BATCH, "batch-key-" + (i % 3), event);
        }
        kafkaTemplate.flush();
        String result = "已发送 " + count + " 条批量消息";
        System.out.println("[批量生产者] " + result);
        return result;
    }
}
