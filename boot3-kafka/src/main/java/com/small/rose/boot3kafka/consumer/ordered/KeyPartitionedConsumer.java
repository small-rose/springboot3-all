package com.small.rose.boot3rocketmq.consumer.ordered;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ KeyPartitionedConsumer ] 案例 4：按 key 保序消费
 * @Function: 同 key 固定落到同一分区，分区内 offset 严格递增，顺序可验证
 * @Version: v1.0
 */
@Component
public class KeyPartitionedConsumer {

    @KafkaListener(topics = TopicConstants.ORDER_ORDERED, groupId = TopicConstants.GROUP_ORDERED_CONSUMER)
    public void consume(ConsumerRecord<String, Object> record) {
        System.out.printf("[按key保序消费者] key=%s partition=%d offset=%d body=%s%n",
                record.key(), record.partition(), record.offset(), record.value());
    }
}
