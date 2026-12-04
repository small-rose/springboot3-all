package com.small.rose.boot3pulsar.consumer.txn;

import com.small.rose.boot3pulsar.common.TopicConstants;
import com.small.rose.boot3pulsar.dto.OrderEvent;
import com.small.rose.boot3pulsar.producer.txn.TransactionalProducerServiceA;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.schema.SchemaType;
import org.springframework.pulsar.annotation.PulsarListener;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ TxnConsumeProduceConsumerA ] 说明： 无
 * @Function: 功能描述： 无
 * @Date: 2026/12/4 周五 15:36
 * @Version: v1.0

 * 方案A 监听器 —— 容器级事务
 *
 * 特点：
 * - 不设 ackMode（默认 RECORD），不手动 ack，容器在方法返回后自动 ack 并 commit
 * - 方法签名只接收 OrderEvent，不接收 Acknowledgement
 * - 方法正常返回 = 事务提交；抛异常 = 回滚 + 重投
 * - 事务性监听器不能是 batch 监听器
 */
@Component
public class TxnConsumeProduceConsumerA {

    private final TransactionalProducerServiceA producerService;

    public TxnConsumeProduceConsumerA(TransactionalProducerServiceA producerService) {
        this.producerService = producerService;
    }

    @PulsarListener(
            id = "txn-listener-a",
            topics = TopicConstants.ORDER_TXN_IN,
            subscriptionName = "txn-sub-a",
            subscriptionType = SubscriptionType.Shared,
            schemaType = SchemaType.JSON,
            concurrency = "4"
    )
    public void onMessage(OrderEvent event) throws PulsarClientException{
        System.out.println("[方案A] 收到上游消息: " + event);
        // 事务内发送下游（自动登记）
        producerService.produce(toDownstreamEvent(event));
        // 不要手动 ack，容器会做
    }

    private OrderEvent toDownstreamEvent(OrderEvent src) {
        return new OrderEvent(src.getOrderId(), src.getUserId(), src.getAmount(), src.getTimestamp());
    }
}
