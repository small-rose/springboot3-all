package com.small.rose.boot3rocketmq.consumer.competing;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ CompetingWorkerA ] 案例 3/15：竞争消费者 A（同组 + 重平衡监听）
 * @Function: 与 WorkerB 共用 group-competing，6 个分区在实例间分摊；重平衡日志可见
 * @Version: v1.0
 */
@Component
public class CompetingWorkerA {

    @KafkaListener(
            topics = TopicConstants.ORDER_M2M,
            groupId = TopicConstants.GROUP_COMPETING,
            containerFactory = "rebalanceKafkaListenerContainerFactory")
    public void consume(ConsumerRecord<String, Object> record) {
        System.out.printf("[竞争消费者A] partition=%d offset=%d body=%s%n",
                record.partition(), record.offset(), record.value());
    }
}
