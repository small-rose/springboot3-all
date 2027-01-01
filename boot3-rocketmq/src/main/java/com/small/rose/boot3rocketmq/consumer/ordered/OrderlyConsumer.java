package com.small.rose.boot3rocketmq.consumer.ordered;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.ConsumeMode;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ OrderlyConsumer ] 分区顺序消费者（场景 4）
 * @Function: 功能：用 MessageListenerOrderly 按队列加锁串行消费，保证同一队列内消息严格有序
 * @Scenario: 场景 4（按 key 保序）：同一订单的状态变更必须顺序处理（创建→支付→发货）
 * @Solution: 方案：
 *            consumeMode=ORDERLY + 生产者 syncSendOrderly(topic, event, orderId)：
 *            - Broker 对每个 MessageQueue 加锁，单线程串行消费
 *            - 同 orderId 由 hash 固定落同一队列，因此同订单消息顺序消费
 * @Important: 重要：
 *            1. ORDERLY 模式下消费失败会阻塞当前队列（不会跳过），需谨慎处理异常
 *            2. 吞吐低于 CONCURRENTLY；只对强顺序业务使用
 *            3. 验证方法：curl 连发 5 条相同 key，日志顺序应与发送顺序一致
 * @Date: 2026/12/6 周日 15:05
 * @Version: v1.0
 */
@Slf4j
@Component
@RocketMQMessageListener(
        topic = TopicConstants.ORDER_ORDERED,
        consumerGroup = TopicConstants.GID_ORDERED,
        consumeMode = ConsumeMode.ORDERLY)
public class OrderlyConsumer implements RocketMQListener<OrderEvent> {

    @Override
    public void onMessage(OrderEvent event) {
        log.info("[顺序消费者] 按序处理: orderId={}, status={}, 线程={}",
                event.orderId(), event.status(), Thread.currentThread().getName());
    }
}
