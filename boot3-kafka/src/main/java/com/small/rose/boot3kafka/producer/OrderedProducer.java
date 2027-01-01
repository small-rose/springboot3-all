package com.small.rose.boot3rocketmq.producer;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.concurrent.TimeUnit;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ OrderedProducer ] 案例 4：按业务 key 保序发送
 * @Function: 同一 orderId 作为 key，默认分区器保证落到同一分区，分区内严格有序
 * @Version: v1.0
 */
@Component
public class OrderedProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public OrderedProducer(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public String send(String orderKey, OrderEvent event) throws Exception {
        RecordMetadata meta = kafkaTemplate.send(
                TopicConstants.ORDER_ORDERED, orderKey, event)
                .get(5, TimeUnit.SECONDS).getRecordMetadata();
        String result = String.format("key=%s partition=%d offset=%d", orderKey, meta.partition(), meta.offset());
        System.out.println("[保序生产者] " + result);
        return result;
    }
}
