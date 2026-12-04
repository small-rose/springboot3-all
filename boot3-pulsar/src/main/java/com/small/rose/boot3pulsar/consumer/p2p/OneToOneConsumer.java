package com.small.rose.boot3pulsar.consumer.p2p;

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
 * @Description: [ OneToOneConsumer ] 说明： 无
 * @Function: 功能描述： 场景1 1生产1消费
 * @Date: 2026/12/4 周五 14:41
 * @Version: v1.0

 * 场景1：1 生产 1 消费（Exclusive 订阅，全局有序）
 */
@Component
public class OneToOneConsumer {

    @PulsarListener(
            id = "order-p2p-listener",
            topics = TopicConstants.ORDER_P2P,
            subscriptionName = "order-p2p-sub",
            subscriptionType = SubscriptionType.Exclusive,
            schemaType = SchemaType.JSON,
            concurrency = "1",
            ackMode = AckMode.BATCH
    )


    public void onMessage(OrderEvent event) {
        // 业务处理逻辑
        System.out.println("[P2P 消费者] 收到消息: " + event);
    }

}
