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
 * @Description: [ RetryConsumer ] 重试与死信消费者（场景 13）
 * @Function: 功能：演示消费失败后的重试机制；消息以 "-dlq" 结尾时模拟永久失败
 * @Scenario: 场景 13（重试与死信）：消费失败自动重试，超过次数后进入死信队列
 * @Solution: 方案：
 *            maxReconsumeTimes=3：最多重试 3 次；
 *            失败抛异常 → RocketMQ 自动把消息发到 %RETRY%gid-retry，按延迟级别重投；
 *            重试耗尽 → 消息进入 %DLQ%gid-retry 死信队列，由 DeadLetterConsumer 监听
 * @Important: 重要：
 *            1. 死信队列 Topic 名格式：%DLQ% + consumerGroup，由 Broker 自动创建（需消费组先存在）
 *            2. 广播模型不支持重试，只有 CLUSTERING 模型才重试
 *            3. 重试间隔由 Broker 的 messageDelayLevel 控制（1s/5s/10s/30s...逐次递增）
 *            4. 业务必须幂等：重试可能导致重复处理
 * @Date: 2026/12/6 周日 16:05
 * @Version: v1.0
 */
@Slf4j
@Component
@RocketMQMessageListener(
        topic = TopicConstants.ORDER_RETRY,
        consumerGroup = TopicConstants.GID_RETRY,
        maxReconsumeTimes = 3)
public class RetryConsumer implements RocketMQListener<OrderEvent> {

    @Override
    public void onMessage(OrderEvent event) {
        if (event.orderId().endsWith("-dlq")) {
            // 模拟永久性业务失败：抛异常触发重试，耗尽后进入死信队列
            log.warn("[重试消费者] 模拟消费失败，将重试: orderId={}", event.orderId());
            throw new IllegalStateException("模拟业务失败：" + event.orderId());
        }
        log.info("[重试消费者] 处理成功: orderId={}", event.orderId());
    }
}
