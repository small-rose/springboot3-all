package com.small.rose.boot3rocketmq.consumer.filter;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.annotation.SelectorType;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ TagFilterConsumer ] Tag 过滤消费者（场景 7）
 * @Function: 功能：只订阅 tag=CREATED 或 PAID 的消息，过滤掉其他状态订单
 * @Scenario: 场景 7（Tag 过滤）：下游系统只关心特定状态的订单事件
 * @Solution: 方案：
 *            selectorType=TAG + selectorExpression="CREATED || PAID"，
 *            Broker 在服务端按 Tag 过滤后推送，消费者不会收到不匹配的消息
 * @Important: 重要：
 *            1. Tag 过滤在 Broker 完成，比消费端 if 判断更高效（节省网络传输）
 *            2. 生产者必须用 "topic:Tag" 语法发送（见 FilterProducer.sendWithTag）
 *            3. selectorExpression 支持 "||" 多 Tag；"*" 表示订阅全部
 * @Date: 2026/12/6 周日 15:50
 * @Version: v1.0
 */
@Slf4j
@Component
@RocketMQMessageListener(
        topic = TopicConstants.ORDER_FILTER_TAG,
        consumerGroup = TopicConstants.GID_FILTER_TAG,
        selectorType = SelectorType.TAG,
        selectorExpression = TopicConstants.TAG_FILTER_EXPRESSION)
public class TagFilterConsumer implements RocketMQListener<OrderEvent> {

    @Override
    public void onMessage(OrderEvent event) {
        log.info("[Tag 过滤消费者] 收到匹配订单: orderId={}, status={}", event.orderId(), event.status());
    }
}
