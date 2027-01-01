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
 * @Description: [ PartitionProducer ] 案例 6：指定分区发送
 * @Function: 绕过分区器直接投递到指定 partition，观察消费者分配的分区
 * @Version: v1.0
 */
@Component
public class PartitionProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public PartitionProducer(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public String sendToPartition(int partition, OrderEvent event) throws Exception {
        RecordMetadata meta = kafkaTemplate.send(
                TopicConstants.ORDER_PARTITION, partition, event.orderId(), event)
                .get(5, TimeUnit.SECONDS).getRecordMetadata();
        String result = String.format("指定分区=%d 实际分区=%d offset=%d", partition, meta.partition(), meta.offset());
        System.out.println("[分区生产者] " + result);
        return result;
    }

    /** 由 key 的哈希决定分区（默认分区器语义） */
    public String sendByKey(String key, OrderEvent event) throws Exception {
        RecordMetadata meta = kafkaTemplate.send(
                TopicConstants.ORDER_PARTITION, key, event)
                .get(5, TimeUnit.SECONDS).getRecordMetadata();
        return String.format("key=%s partition=%d offset=%d", key, meta.partition(), meta.offset());
    }
}
