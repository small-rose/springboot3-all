package com.small.rose.boot3rocketmq.consumer.retry;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import org.springframework.retry.annotation.Backoff;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ RetryConsumer ] 案例 10：非阻塞重试 + 死信队列（DLT）
 * @Function: @RetryableTopic 自动创建 order-retry-retry-N 与 order-retry-dlt；
 *            CODE=FAIL 的消息连续失败后进入 DLT，其余消息一次成功
 * @Version: v1.0
 */
@Component
public class RetryConsumer {

    @RetryableTopic(
            attempts = "4",
            backoff = @Backoff(delay = 1000, multiplier = 2),
            dltTopicSuffix = TopicConstants.ORDER_DLT_SUFFIX,
            retryTopicSuffix = TopicConstants.ORDER_RETRY_SUFFIX)
    @KafkaListener(topics = TopicConstants.ORDER_RETRY, groupId = TopicConstants.GROUP_RETRY)
    public void consume(OrderEvent event) {
        if ("FAIL".equalsIgnoreCase(event.status())) {
            throw new IllegalStateException("模拟业务异常，触发重试: " + event.orderId());
        }
        System.out.println("[重试消费者] 处理成功: " + event.orderId());
    }

    /** 死信消费者：最终失败的消息落到这里，可人工介入或补偿 */
    @KafkaListener(topics = TopicConstants.ORDER_RETRY + TopicConstants.ORDER_DLT_SUFFIX,
            groupId = TopicConstants.GROUP_RETRY + "-dlt")
    public void consumeDlt(OrderEvent event) {
        System.out.println("[死信消费者] 最终失败订单: " + event.orderId() + " / " + event.status());
    }
}
