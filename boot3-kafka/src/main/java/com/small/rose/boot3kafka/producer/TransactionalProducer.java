package com.small.rose.boot3rocketmq.producer;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ TransactionalProducer ] 案例 8：Kafka 本地事务（consume-transform-produce）
 * @Function: 同一事务内向 in/out 两个 Topic 发送；失败时整体回滚，配合 read_committed 消费者验证
 * @Version: v1.0
 */
@Component
public class TransactionalProducer {

    private final KafkaTemplate<String, Object> transactionalKafkaTemplate;

    public TransactionalProducer(
            @Qualifier("transactionalKafkaTemplate") KafkaTemplate<String, Object> transactionalKafkaTemplate) {
        this.transactionalKafkaTemplate = transactionalKafkaTemplate;
    }

    /** 两Topic都写入并提交 */
    public String commitBoth(OrderEvent event) {
        transactionalKafkaTemplate.executeInTransaction(template -> {
            template.send(TopicConstants.ORDER_TXN_IN, event.orderId(), event);
            template.send(TopicConstants.ORDER_TXN_OUT, event.orderId(), event);
            return true;
        });
        String result = "事务提交：order-txn-in / order-txn-out 各写入一条";
        System.out.println("[事务生产者] " + result);
        return result;
    }

    /** 写入后抛异常，事务回滚；read_committed 消费者不应看到任何一条 */
    public String rollbackBoth(OrderEvent event) {
        try {
            transactionalKafkaTemplate.executeInTransaction(template -> {
                template.send(TopicConstants.ORDER_TXN_IN, event.orderId(), event);
                template.send(TopicConstants.ORDER_TXN_OUT, event.orderId(), event);
                throw new IllegalStateException("模拟业务失败，触发 Kafka 事务回滚");
            });
        } catch (IllegalStateException ex) {
            System.out.println("[事务生产者] 已按预期回滚: " + ex.getMessage());
        }
        return "事务回滚：order-txn-in / order-txn-out 均无可见消息";
    }
}
