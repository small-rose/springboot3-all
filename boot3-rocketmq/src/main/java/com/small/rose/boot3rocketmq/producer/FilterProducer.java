package com.small.rose.boot3rocketmq.producer;

import com.small.rose.boot3rocketmq.common.MessageKeys;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ FilterProducer ] 消息过滤生产者（场景 7 Tag / 场景 8 SQL92）
 * @Function: 功能：发送带 Tag 与用户属性的消息，供消费端按 Tag 或 SQL92 表达式过滤
 * @Scenario: 场景 7（Tag 过滤）：只消费 CREATED/PAID 状态订单
 *            场景 8（SQL92 过滤）：只消费 amount > 100 且 vip=true 的订单
 * @Solution: 方案：
 *            - Tag：destination 用 "topic:Tag" 语法，Broker 按 Tag hash 过滤
 *            - SQL92：用 MessageBuilder.setHeader 设置用户属性，Broker 按 SQL 表达式过滤
 * @Important: 重要：
 *            1. SQL92 过滤需 Broker 开启 enablePropertyFilter=true（见 docker-compose）
 *            2. 用户属性数值类型必须是 BigDecimal/Long 等可比较类型，不能用 String
 *            3. Tag 过滤与 SQL92 过滤可叠加，但一个消费者只能用一种 selectorType
 * @Date: 2026/12/6 周日 15:35
 * @Version: v1.0
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class FilterProducer {

    private final RocketMQTemplate rocketMQTemplate;

    /** 场景 7：发送带 Tag 的消息 */
    public SendResult sendWithTag(String topic, String tag, OrderEvent event) {
        SendResult result = rocketMQTemplate.syncSend(topic + ":" + tag, event);
        log.info("[过滤生产者] Tag 消息已发送: topic={}:{}, orderId={}", topic, tag, event.orderId());
        return result;
    }

    /**
     * 场景 8：发送带 SQL92 用户属性的消息。
     * 消费端 selectorExpression 可用 "amount > 100 AND vip = true" 过滤。
     */
    public SendResult sendWithSqlProperties(String topic, OrderEvent event, String amount, boolean vip) {
        org.springframework.messaging.Message<OrderEvent> message = MessageBuilder.withPayload(event)
                .setHeader(MessageKeys.PROP_AMOUNT, new BigDecimal(amount))
                .setHeader(MessageKeys.PROP_VIP, vip)
                .setHeader(MessageKeys.PROP_CHANNEL, vip ? "VIP" : "NORMAL")
                .build();
        SendResult result = rocketMQTemplate.syncSend(topic, message);
        log.info("[过滤生产者] SQL92 消息已发送: orderId={}, amount={}, vip={}", event.orderId(), amount, vip);
        return result;
    }
}
