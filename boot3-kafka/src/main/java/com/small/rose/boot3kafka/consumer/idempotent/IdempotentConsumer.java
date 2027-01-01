package com.small.rose.boot3rocketmq.consumer.idempotent;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ IdempotentConsumer ] 案例 9：幂等生产者效果观察
 * @Function: 统计同一 key 的接收次数；幂等只保证「不因重试产生重复」，重复调用仍会收到两条，
 *            业务幂等需下游按 orderId 去重（见 README 说明）
 * @Version: v1.0
 */
@Component
public class IdempotentConsumer {

    private final Map<String, Integer> counter = new ConcurrentHashMap<>();

    @KafkaListener(topics = TopicConstants.ORDER_IDEMPOTENT, groupId = TopicConstants.GROUP_IDEMPOTENT)
    public void consume(OrderEvent event) {
        int times = counter.merge(event.orderId(), 1, Integer::sum);
        System.out.printf("[幂等消费者] orderId=%s 累计收到 %d 次%n", event.orderId(), times);
    }
}
