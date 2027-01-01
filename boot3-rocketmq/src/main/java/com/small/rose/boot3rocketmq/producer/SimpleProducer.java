package com.small.rose.boot3rocketmq.producer;

import com.small.rose.boot3rocketmq.common.MessageKeys;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import com.small.rose.boot3rocketmq.dto.PaymentEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ SimpleProducer ] 通用生产者：同步 / 异步 / 单向 / Tag / 业务 key 发送
 * @Function: 功能：
 *            1. syncSend：同步发送，等待 Broker 返回 SendResult（场景 1/2/3）
 *            2. asyncSend：异步发送，回调打印结果（场景 1 对照）
 *            3. sendOneWay：单向发送，不等确认（场景 11）
 *            4. sendWithTag：topic:Tag 语法发送（场景 7）
 *            5. sendPayment：差异化消息体支付事件（场景 8）
 * @Scenario: 场景：A 层场景 1/2/3 + B 层场景 7/8/11
 * @Solution: 方案：统一用 Spring 的 MessageBuilder 构造消息，设置 KEYS（业务 key）与用户属性（SQL92 过滤用）；
 *            destination 语法为 "topicName:Tag"，Tag 在发送端指定、消费端用 selectorExpression 过滤
 * @Important: 重要：
 *            1. KEYS 用于消息查询与幂等，建议放 orderId
 *            2. Tag 过滤在 Broker 端完成，减少客户端无效消费
 *            3. 单向发送无重试、无确认，只适合日志/埋点等可丢场景
 * @Date: 2026/12/6 周日 14:30
 * @Version: v1.0
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class SimpleProducer {

    private final RocketMQTemplate rocketMQTemplate;

    /**
     * 同步发送到指定 Topic（无 Tag）。
     *
     * @param topic 业务 Topic 名（不带 Tag）
     * @param event 订单事件
     * @return Broker 返回的发送结果（msgId / queue / offset）
     */
    public SendResult syncSend(String topic, OrderEvent event) {
        Message<OrderEvent> message = MessageBuilder.withPayload(event)
                .setHeader(MessageKeys.BUSINESS_KEY, event.orderId())
                .setHeader(MessageKeys.TRACE_ID, event.orderId() + "-" + System.currentTimeMillis())
                .build();
        SendResult result = rocketMQTemplate.syncSend(topic, message);
        log.info("[通用生产者] 同步发送成功 topic={}, orderId={}, msgId={}, queue={}",
                topic, event.orderId(), result.getMsgId(), result.getMessageQueue().getQueueId());
        return result;
    }

    /**
     * 异步发送：主线程立即返回，Broker 确认后回调 onSuccess/onException。
     * 适合对响应时间敏感、但不允许丢消息的场景。
     */
    public void asyncSend(String topic, OrderEvent event) {
        Message<OrderEvent> message = MessageBuilder.withPayload(event)
                .setHeader(MessageKeys.BUSINESS_KEY, event.orderId())
                .build();
        rocketMQTemplate.asyncSend(topic, message, new SendCallback() {
            @Override
            public void onSuccess(SendResult sendResult) {
                log.info("[通用生产者] 异步发送成功 orderId={}, msgId={}", event.orderId(), sendResult.getMsgId());
            }

            @Override
            public void onException(Throwable throwable) {
                log.error("[通用生产者] 异步发送失败 orderId={}", event.orderId(), throwable);
            }
        });
    }

    /**
     * 单向发送：只发不等确认，无重试。适合日志采集、监控埋点等允许丢失的场景。
     */
    public void sendOneWay(String topic, OrderEvent event) {
        rocketMQTemplate.sendOneWay(topic + ":" + com.small.rose.boot3rocketmq.common.TopicConstants.TAG_CREATED, event);
        log.info("[通用生产者] 单向发送已发出（无确认） topic={}, orderId={}", topic, event.orderId());
    }

    /**
     * 带 Tag 发送：destination 语法 "topic:Tag"，消费端用 selectorExpression 订阅对应 Tag。
     */
    public SendResult sendWithTag(String topic, String tag, OrderEvent event) {
        Message<OrderEvent> message = MessageBuilder.withPayload(event)
                .setHeader(MessageKeys.BUSINESS_KEY, event.orderId())
                .build();
        SendResult result = rocketMQTemplate.syncSend(topic + ":" + tag, message);
        log.info("[Tag 生产者] 发送成功 topic={}:{}, msgId={}", topic, tag, result.getMsgId());
        return result;
    }

    /**
     * 发送支付事件（差异化消息体），并设置 SQL92 过滤所需的用户属性。
     * 用户属性通过 MessageBuilder.setHeader 设置，消费端用 selectorType=SQL92 订阅。
     */
    public SendResult sendPayment(String topic, PaymentEvent event, String channel, String amount) {
        Message<PaymentEvent> message = MessageBuilder.withPayload(event)
                .setHeader(MessageKeys.BUSINESS_KEY, event.orderId())
                .setHeader(MessageKeys.PROP_CHANNEL, channel)
                .setHeader(MessageKeys.PROP_AMOUNT, java.math.BigDecimal.valueOf(Double.parseDouble(amount)))
                .setHeader(MessageKeys.PROP_VIP, "VIP".equalsIgnoreCase(channel))
                .build();
        SendResult result = rocketMQTemplate.syncSend(topic, message);
        log.info("[支付生产者] 发送成功 topic={}, orderId={}, channel={}, msgId={}",
                topic, event.orderId(), channel, result.getMsgId());
        return result;
    }
}
