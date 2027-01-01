package com.small.rose.boot3rocketmq.consumer.seek;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.ConsumerSeekAware;
import org.springframework.stereotype.Component;

import java.util.Map;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ SeekConsumer ] 案例 12：指定 offset 回溯消费
 * @Function: 实现 ConsumerSeekAware，分区分配后 seek 到最早 offset，实现「从头再消费一遍」
 * @Version: v1.0
 */
@Component
public class SeekConsumer implements ConsumerSeekAware {

    @KafkaListener(topics = TopicConstants.ORDER_SEEK, groupId = TopicConstants.GROUP_SEEK)
    public void consume(OrderEvent event) {
        System.out.println("[回溯消费者] 收到: " + event.orderId() + " / " + event.productName());
    }

    @Override
    public void onPartitionsAssigned(Map<TopicPartition, Long> assignments, ConsumerSeekCallback callback) {
        assignments.keySet().forEach(partition -> {
            callback.seekToBeginning(partition.topic(), partition.partition());
            System.out.println("[回溯消费者] 已 seek 到最早 offset: " + partition);
        });
    }
}
