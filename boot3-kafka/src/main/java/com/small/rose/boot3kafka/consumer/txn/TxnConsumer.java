package com.small.rose.boot3rocketmq.consumer.txn;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ TxnConsumer ] 案例 8：事务消息消费者（read_committed）
 * @Function: 全局 isolation.level=read_committed，回滚事务中的消息对消费者不可见
 * @Version: v1.0
 */
@Component
public class TxnConsumer {

    @KafkaListener(
            topics = {TopicConstants.ORDER_TXN_IN, TopicConstants.ORDER_TXN_OUT},
            groupId = TopicConstants.GROUP_TXN)
    public void consume(ConsumerRecord<String, Object> record) {
        System.out.printf("[事务消费者] topic=%s key=%s partition=%d offset=%d body=%s%n",
                record.topic(), record.key(), record.partition(), record.offset(), record.value());
    }
}
