package com.small.rose.boot3pulsar.consumer.txn;

import com.small.rose.boot3pulsar.common.TopicConstants;
import com.small.rose.boot3pulsar.dto.OrderEvent;
import com.small.rose.boot3pulsar.producer.txn.TransactionalProducerServiceB;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.schema.SchemaType;
import org.springframework.pulsar.annotation.PulsarListener;
import org.springframework.pulsar.listener.AckMode;
import org.springframework.pulsar.listener.Acknowledgement;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ TxnConsumeProduceConsumerB ] 说明： 无
 * @Function: 功能描述： 无
 * @Date: 2026/12/4 周五 15:37
 * @Version: v1.0

 *
 * 方案B 监听器 —— MANUAL ack + 手动本地事务
 *
 * 流程：
 * 1. 收到消息，ackMode=MANUAL，框架不碰 ack
 * 2. 业务处理
 * 3. 调 producerService.produceInTransaction() —— 本地事务内发下游
 * 4. 发送成功 → 手动 acknowledgement.acknowledge() 确认上游
 * 5. 任一步失败 → acknowledgement.nack() + 抛异常（可选）
 *
 * 边界：send 与 ack 不在同一事务，先发后 ack，中间崩溃会重投，下游需幂等。
 */
@Component
public class TxnConsumeProduceConsumerB {

    private final TransactionalProducerServiceB producerService;

    public TxnConsumeProduceConsumerB(TransactionalProducerServiceB producerService) {
        this.producerService = producerService;
    }

    @PulsarListener(
            id = "txn-listener-b",
            topics = TopicConstants.ORDER_TXN_IN,
            subscriptionName = "txn-sub-b",
            subscriptionType = SubscriptionType.Shared,
            schemaType = SchemaType.JSON,
            ackMode = AckMode.MANUAL,
            concurrency = "4",
            negativeAckRedeliveryBackoff = "nackBackoff"
    )
    public void onMessage(OrderEvent event, Acknowledgement acknowledgement) {
        try {
            System.out.println("[方案B] 收到上游消息: " + event);

            // 本地事务内发送下游
            producerService.produceInTransaction(toDownstreamEvent(event));

            // 需要 按 `orderId` 做幂

            // 发送成功 → 手动 ack 上游
            acknowledgement.acknowledge();

        } catch (Exception e) {
            System.err.println("[方案B] 处理失败，nack 重投: " + e.getMessage());
            acknowledgement.nack();
        }
    }

    private OrderEvent toDownstreamEvent(OrderEvent src) {
        return new OrderEvent(src.getOrderId(), src.getUserId(), src.getAmount(), src.getTimestamp());
    }
}
