package com.small.rose.boot3rocketmq.consumer.global;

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
 * @Description: [ GlobalOrderConsumer ] 全局顺序消费者（场景 9）
 * @Function: 功能：消费单队列 Topic，保证整个 Topic 范围内消息全局严格有序
 * @Scenario: 场景 9（全局顺序）：账务流水等要求全局顺序、吞吐要求极低的场景
 * @Solution: 方案：
 *            Topic=order-global 只建 1 个队列（见 init-topics.sh），
 *            + consumeMode=ORDERLY 单线程串行消费 → 全局有序
 * @Important: 重要：
 *            1. 全局顺序 = 单队列 + 单线程，吞吐受限于单 Broker 队列性能，不适合高并发
 *            2. 优先用场景 4 的分区顺序（同 key 保序 + 跨 key 并行）
 *            3. 单队列 Topic 若配置多队列，ORDERLY 只能保证队列内有序，退化为分区顺序
 * @Date: 2026/12/6 周日 15:45
 * @Version: v1.0
 */
@Slf4j
@Component
@RocketMQMessageListener(
        topic = TopicConstants.ORDER_GLOBAL,
        consumerGroup = TopicConstants.GID_GLOBAL,
        consumeMode = ConsumeMode.ORDERLY)
public class GlobalOrderConsumer implements RocketMQListener<OrderEvent> {

    @Override
    public void onMessage(OrderEvent event) {
        log.info("[全局顺序消费者] 严格按序处理: orderId={}, status={}, 线程={}",
                event.orderId(), event.status(), Thread.currentThread().getName());
    }
}
