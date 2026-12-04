package com.small.rose.boot3pulsar.consumer.ordered;

import com.small.rose.boot3pulsar.common.TopicConstants;
import com.small.rose.boot3pulsar.dto.OrderEvent;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.schema.SchemaType;
import org.springframework.pulsar.annotation.PulsarListener;
import org.springframework.pulsar.listener.AckMode;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ KeySharedConsumer ] 说明： 无
 * @Function: 功能描述： 场景5 N生产顺序N消费（Key_Shared）
 * @Date: 2026/12/4 周五 14:42
 * @Version: v1.0

 * 场景5：N 生产顺序 N 消费（Key_Shared 订阅）
 * 相同 key 的消息只会被同一个消费者处理，保证顺序
 */
@Component
public class KeySharedConsumer {

    @PulsarListener(
            id = "key-shared-listener",
            topics = TopicConstants.ORDER_ORDERED,
            subscriptionName = "order-ordered-sub",
            subscriptionType = SubscriptionType.Key_Shared,
            schemaType = SchemaType.JSON,
            concurrency = "12",
            ackMode = AckMode.RECORD
    )
    public void onMessage(OrderEvent event, Consumer<OrderEvent> consumer, MessageId messageId) {
        try {
            System.out.println("[Key_Shared 消费者] 收到消息: " + event + " key=" + event.getOrderId());
            // 业务处理完成后手动 ack
            consumer.acknowledge(messageId);
        } catch (Exception e) {
            // 处理失败则发送 nack，触发重试
            consumer.negativeAcknowledge(messageId);
        }
    }
}
