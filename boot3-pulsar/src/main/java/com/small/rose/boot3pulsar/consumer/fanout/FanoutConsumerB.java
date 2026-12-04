package com.small.rose.boot3pulsar.consumer.fanout;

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
 * @Description: [ FanoutConsumerA ] 说明： 无
 * @Function: 功能描述： 无
 * @Date: 2026/12/4 周五 15:10
 * @Version: v1.0

 * 场景2：1 生产 N 消费（扇出）—— 消费者 B
 * 每个消费者使用不同的订阅名，都能收到全量消息
 */
@Component
public class FanoutConsumerB {

    @PulsarListener(
            id = "fanout-b",
            topics = TopicConstants.ORDER_FANOUT,
            subscriptionName = "fanout-b-sub",
            subscriptionType = SubscriptionType.Exclusive,
            schemaType = SchemaType.JSON,
            ackMode = AckMode.BATCH
    )
    public void onMessage(OrderEvent event) {
        System.out.println("[扇出消费者 B] 收到消息: " + event);
    }
}
