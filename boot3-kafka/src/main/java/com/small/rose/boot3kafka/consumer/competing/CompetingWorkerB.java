package com.small.rose.boot3rocketmq.consumer.competing;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ CompetingWorkerB ] 案例 3/15：竞争消费者 B（同组 + 重平衡监听）
 * @Version: v1.0
 */
@Component
public class CompetingWorkerB {

    @KafkaListener(
            topics = TopicConstants.ORDER_M2M,
            groupId = TopicConstants.GROUP_COMPETING,
            containerFactory = "rebalanceKafkaListenerContainerFactory")
    public void consume(ConsumerRecord<String, Object> record) {
        System.out.printf("[竞争消费者B] partition=%d offset=%d body=%s%n",
                record.partition(), record.offset(), record.value());
    }
}
