package com.small.rose.boot3pulsar.consumer.delay;

import com.small.rose.boot3pulsar.common.TopicConstants;
import com.small.rose.boot3pulsar.dto.OrderEvent;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.common.schema.SchemaType;
import org.springframework.pulsar.annotation.PulsarListener;
import org.springframework.pulsar.listener.AckMode;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ DelayConsumer ] 说明： 无
 * @Function: 功能描述： 场景6 延迟消息消费者
 * @Date: 2026/12/4 周五 16:12
 * @Version: v1.0

 * 场景6：延迟消息消费者
 * 生产端通过 deliverAfter / deliverAt 设定可见时间，消息到期后才投递到此处
 */
@Component
public class DelayConsumer {

    @PulsarListener(
            id = "delay-listener",
            topics = TopicConstants.ORDER_DELAY,
            subscriptionName = "order-delay-sub",
            subscriptionType = SubscriptionType.Exclusive,
            schemaType = SchemaType.JSON,
            concurrency = "1",
            ackMode = AckMode.BATCH
    )
    public void onMessage(OrderEvent event) {
        System.out.println("[延迟消息消费者] 收到消息: " + event);
    }
}
