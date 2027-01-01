package com.small.rose.boot3rocketmq.consumer.ordered;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ PartitionConsumer ] 案例 6：观察指定分区发送结果
 * @Function: 打印实际到达的分区号，验证 ProducerRecord 指定 partition 生效
 * @Version: v1.0
 */
@Component
public class PartitionConsumer {

    @KafkaListener(topics = TopicConstants.ORDER_PARTITION, groupId = TopicConstants.GROUP_ORDERED)
    public void consume(ConsumerRecord<String, Object> record) {
        System.out.printf("[分区观察消费者] key=%s partition=%d offset=%d%n",
                record.key(), record.partition(), record.offset());
    }
}
