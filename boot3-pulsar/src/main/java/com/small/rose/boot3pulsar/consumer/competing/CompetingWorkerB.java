package com.small.rose.boot3pulsar.consumer.competing;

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
 * @Description: [ CompetingWorkerB ] 说明： 无
 * @Function: 功能描述： 无
 * @Date: 2026/12/4 周五 14:42
 * @Version: v1.0
 *
 * 场景4：N 生产 N 消费（Shared 订阅竞争）—— 工作节点 B
 */
@Component
public class CompetingWorkerB {

    @PulsarListener(
            id = "competing-worker-b",
            topics = TopicConstants.ORDER_M2M,
            subscriptionName = "order-m2m-sub",
            subscriptionType = SubscriptionType.Shared,
            schemaType = SchemaType.JSON,
            concurrency = "4",
            ackMode = AckMode.RECORD,
            properties = {"ackTimeoutMillis=60000"},
            negativeAckRedeliveryBackoff = "nackBackoff",
            deadLetterPolicy = "orderDlqPolicy"
    )
    public void onMessage(OrderEvent event) {
        System.out.println("[竞争消费者 B] 收到消息: " + event + " 线程: " + Thread.currentThread().getName());
    }
}
