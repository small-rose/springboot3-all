package com.small.rose.boot3rocketmq.consumer.p2p;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.ConsumeMode;
import org.apache.rocketmq.spring.annotation.MessageModel;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ OneToOneConsumer ] 1 对 1 点对点消费者（场景 1）
 * @Function: 功能：单消费者组、单实例集群消费 order-p2p Topic
 * @Scenario: 场景 1（点对点）：一条订单只由一个固定消费者处理，例如账务流水串行入账
 * @Solution: 方案：
 *            consumerGroup=gid-p2p + messageModel=CLUSTERING（默认）+ consumeMode=CONCURRENTLY
 *            单实例时该组只有一个消费者，消息全部由它处理
 * @Important: 重要：RocketMQ 的「点对点」不是 Exclusive 订阅，而是「集群消费 + 单实例」；
 *            若启动两个同 group 实例就变成竞争消费（场景 3）
 * @Date: 2026/12/6 周日 14:45
 * @Version: v1.0
 */
@Slf4j
@Component
@RocketMQMessageListener(
        topic = TopicConstants.ORDER_P2P,
        consumerGroup = TopicConstants.GID_P2P,
        consumeMode = ConsumeMode.CONCURRENTLY,
        messageModel = MessageModel.CLUSTERING)
public class OneToOneConsumer implements RocketMQListener<OrderEvent> {

    @Override
    public void onMessage(OrderEvent event) {
        log.info("[P2P 消费者] 收到订单: orderId={}, product={}, amount={}, 线程={}",
                event.orderId(), event.product(), event.amount(), Thread.currentThread().getName());
    }
}
