package com.small.rose.boot3rocketmq.consumer.trace;

import com.small.rose.boot3rocketmq.common.MessageKeys;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.messaging.MessageHeaders;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ TraceConsumer ] 消息轨迹 / Header 透传消费者（场景 16）
 * @Function: 功能：打印消息 Header 中的 traceId 与业务 key，演示链路透传；监听 Topic 复用 order-p2p
 * @Scenario: 场景 16（消息轨迹 + Header 透传）：跨服务链路追踪，按 traceId 串联日志
 * @Solution: 方案：
 *            使用 RocketMQListener<Message<OrderEvent>> 接收完整 Spring Message，
 *            从 headers 读取 traceId / KEYS；同时开启注解的 enableMsgTrace=true，
 *            Broker 会把轨迹写入系统 Topic（默认 RMQ_SYS_TRACE_TOPIC）
 * @Important: 重要：
 *            1. 消息轨迹需 Broker 开启 traceTopicEnable=true（见 docker-compose）
 *            2. enableMsgTrace 开启后每次收发多一次轨迹上报，略有性能开销
 *            3. 生产者必须用 MessageBuilder.setHeader 设置 traceId 才能透传（见 SimpleProducer）
 * @Date: 2026/12/6 周日 16:35
 * @Version: v1.0
 */
@Slf4j
@Component
@RocketMQMessageListener(
        topic = "order-p2p",
        consumerGroup = "gid-trace-demo",
        enableMsgTrace = true)
public class TraceConsumer implements RocketMQListener<org.springframework.messaging.Message<OrderEvent>> {

    @Override
    public void onMessage(org.springframework.messaging.Message<OrderEvent> message) {
        OrderEvent event = message.getPayload();
        MessageHeaders headers = message.getHeaders();
        Object traceId = headers.get(MessageKeys.TRACE_ID);
        Object businessKey = headers.get(MessageKeys.BUSINESS_KEY);
        log.info("[轨迹消费者] 收到订单: orderId={}, traceId={}, businessKey={}",
                event.orderId(), traceId, businessKey);
    }
}
