package com.small.rose.boot3rocketmq.consumer.retry;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ DeadLetterConsumer ] 死信队列消费者（场景 13 配套）
 * @Function: 功能：监听 %DLQ%gid-retry 死信队列，处理重试耗尽的订单（告警/人工补偿）
 * @Scenario: 场景 13（死信）：重试 3 次仍失败的消息进入死信队列，由人工或补偿任务处理
 * @Solution: 方案：
 *            topic="%DLQ%" + GID_RETRY，consumerGroup 用独立的 gid-dlq-handler，
 *            避免与原消费组冲突
 * @Important: 重要：
 *            1. 死信队列 Topic 由 Broker 在首次产生死信时自动创建（需开启 enableDLQ）
 *            2. 监听死信Topic 的消费组必须是新组，不能复用 gid-retry
 *            3. 生产环境死信处理应持久化到 DB 并告警，本例仅打印日志
 * @Date: 2026/12/6 周日 16:10
 * @Version: v1.0
 */
@Slf4j
@Component
@RocketMQMessageListener(
        topic = "%DLQ%" + TopicConstants.GID_RETRY,
        consumerGroup = "gid-dlq-handler")
public class DeadLetterConsumer implements RocketMQListener<OrderEvent> {

    @Override
    public void onMessage(OrderEvent event) {
        log.error("[死信消费者] 收到死信订单，需人工介入: orderId={}, product={}", event.orderId(), event.product());
    }
}
