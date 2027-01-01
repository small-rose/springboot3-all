package com.small.rose.boot3rocketmq.consumer.batch;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ BatchConsumer ] 案例 7：批量监听消费
 * @Function: batchKafkaListenerContainerFactory 开启批量模式，一次回调收到 List
 * @Version: v1.0
 */
@Component
public class BatchConsumer {

    @KafkaListener(
            topics = TopicConstants.ORDER_BATCH,
            groupId = TopicConstants.GROUP_BATCH,
            containerFactory = "batchKafkaListenerContainerFactory")
    public void consume(List<OrderEvent> events) {
        System.out.printf("[批量消费者] 本批 %d 条: %s%n", events.size(),
                events.stream().map(OrderEvent::orderId).reduce((a, b) -> a + "," + b).orElse("-"));
    }
}
