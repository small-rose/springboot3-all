package com.small.rose.boot3rocketmq.consumer.p2p;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ OneToOneConsumer ] 案例 1：点对点消费（单分区 + 单消费者实例）
 * @Function: 用 Object 接收，兼容 OrderEvent / PaymentEvent 两种差异化消息体
 * @Version: v1.0
 */
@Component
public class OneToOneConsumer {

    @KafkaListener(topics = TopicConstants.ORDER_P2P, groupId = TopicConstants.GROUP_P2P)
    public void consume(ConsumerRecord<String, Object> record) {
        System.out.printf("[点对点消费者] key=%s partition=%d offset=%d body=%s (%s)%n",
                record.key(), record.partition(), record.offset(), record.value(),
                record.value() == null ? "null" : record.value().getClass().getSimpleName());
    }
}
