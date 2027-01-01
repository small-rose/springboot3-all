package com.small.rose.boot3rocketmq.consumer.manual;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ ManualAckConsumer ] 案例 11：手动立即提交 offset
 * @Function: MANUAL_IMMEDIATE 模式下由业务代码决定何时 ack；不 ack 则重启后重新消费
 * @Version: v1.0
 */
@Component
public class ManualAckConsumer {

    @KafkaListener(
            topics = TopicConstants.ORDER_MANUAL,
            groupId = TopicConstants.GROUP_MANUAL,
            containerFactory = "manualAckKafkaListenerContainerFactory")
    public void consume(OrderEvent event, Acknowledgment acknowledgment) {
        System.out.println("[手动ack消费者] 开始处理: " + event.orderId());
        try {
            // 模拟业务处理成功后再提交
            acknowledgment.acknowledge();
            System.out.println("[手动ack消费者] 已提交 offset: " + event.orderId());
        } catch (Exception ex) {
            System.err.println("[手动ack消费者] 处理失败，不提交 offset: " + ex.getMessage());
        }
    }
}
