package com.small.rose.boot3rocketmq.producer;

import com.small.rose.boot3rocketmq.dto.OrderEvent;
import com.small.rose.boot3rocketmq.dto.ReplyEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ ReplyProducer ] 请求-响应生产者（场景 12）
 * @Function: 功能：用 sendAndReceive 发送请求并同步等待应答端回写的结果
 * @Scenario: 场景 12（请求-响应）：订单创建后同步调用库存服务确认扣减结果
 * @Solution: 方案：
 *            RocketMQ 4.9+/5.x 原生支持 request-reply：
 *            1. 生产者用 sendAndReceive(topic, payload, TypeReference<ReplyEvent>, timeout)
 *            2. 客户端自动创建临时 reply-topic，并在请求消息里带 correlationId
 *            3. 应答端 @RocketMQMessageListener 处理请求后，按 reply-topic 回写 ReplyEvent
 *            4. 生产者用 correlationId 匹配应答，阻塞等待直到超时
 * @Important: 重要：
 *            1. 请求-响应是「同步 RPC 语义」，会阻塞线程，不适合高吞吐场景
 *            2. timeout 必须小于消费者处理时长，否则生产者超时返回 null
 *            3. 应答端必须正确回写 reply-topic，否则生产者一直等到超时
 * @Date: 2026/12/6 周日 15:40
 * @Version: v1.0
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class ReplyProducer {

    private final RocketMQTemplate rocketMQTemplate;

    /** 同步请求-应答：阻塞等待应答端返回 ReplyEvent */
    public ReplyEvent requestReply(String topic, OrderEvent event) {
        // 2.3.3 的 sendAndReceive 第三参是 java.lang.reflect.Type，直接传 Class 即可精确反序列化
        ReplyEvent reply = rocketMQTemplate.sendAndReceive(topic, event, ReplyEvent.class, 5000L);
        log.info("[请求-响应生产者] 请求已发: orderId={}, 应答={}", event.orderId(), reply);
        return reply;
    }
}
