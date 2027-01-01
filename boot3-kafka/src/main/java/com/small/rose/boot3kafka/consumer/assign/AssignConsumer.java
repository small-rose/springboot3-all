package com.small.rose.boot3rocketmq.consumer.assign;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.TopicPartition;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ AssignConsumer ] 案例 12 补充：手动分区分配（assign 而非 subscribe）
 * @Function: 直接绑定 order-m2m 的 0 号分区，不参与消费者组，不受重平衡影响
 * @Version: v1.0
 */
@Component
public class AssignConsumer {

    @KafkaListener(topicPartitions = @TopicPartition(
            topic = TopicConstants.ORDER_M2M,
            partitions = {"0"}))
    public void consume(ConsumerRecord<String, Object> record) {
        System.out.printf("[手动分配消费者] 固定消费 partition=%d offset=%d body=%s%n",
                record.partition(), record.offset(), record.value());
    }
}
