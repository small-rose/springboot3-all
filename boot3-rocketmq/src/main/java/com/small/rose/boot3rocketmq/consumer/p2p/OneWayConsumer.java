package com.small.rose.boot3rocketmq.consumer.p2p;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ OneWayConsumer ] 单向消息消费端（场景 11 配套）
 * @Function: 功能：接收 sendOneWay 发出的消息，展示「无确认发送」仍有消费者处理
 * @Scenario: 场景 11（单向发送）：日志/埋点场景，生产者不关心发送结果，但消费者正常处理
 * @Solution: 方案：监听 order-oneway Topic，独立消费组 gid-oneway
 * @Important: 重要：单向消息没有 SendResult，生产端日志只打印「已发出」，无法确认 Broker 是否收到
 * @Date: 2026/12/6 周日 16:45
 * @Version: v1.0
 */
@Slf4j
@Component
@RocketMQMessageListener(
        topic = TopicConstants.ORDER_ONEWAY,
        consumerGroup = TopicConstants.GID_ONEWAY)
public class OneWayConsumer implements RocketMQListener<OrderEvent> {

    @Override
    public void onMessage(OrderEvent event) {
        log.info("[单向消息消费者] 收到埋点订单: orderId={}, product={}", event.orderId(), event.product());
    }
}
