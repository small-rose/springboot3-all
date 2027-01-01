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
 * @Description: [ RedeliverControlConsumer ] 重投控制消费者（场景 14）
 * @Function: 功能：演示 delayLevelWhenNextConsume 控制消费失败后的重投延迟档位
 * @Scenario: 场景 14（重投控制）：下游系统临时不可用，希望拉长重试间隔（退避策略）
 * @Solution: 方案：
 *            @RocketMQMessageListener 的 delayLevelWhenNextConsume 设置下次重投的延迟档位：
 *            - 默认 -1：使用 Broker 的 messageDelayLevel 递增策略
 *            - 指定 3：下次重投延迟 10s（档位 3 = 10s）
 *            - 0：不延迟、立即重投（谨慎使用，易造成忙等）
 * @Important: 重要：
 *            1. 本消费者监听独立 Topic order-pull（与场景 15 共用 Topic 但消费组不同），
 *               避免影响场景 13 的死信链路
 *            2. 重投控制只影响「失败后再次投递的间隔」，不改变最大重试次数
 *            3. 生产环境更推荐在业务层做指数退避 + 幂等，而非依赖固定档位
 * @Date: 2026/12/6 周日 16:40
 * @Version: v1.0
 */
@Slf4j
@Component
@RocketMQMessageListener(
        topic = TopicConstants.ORDER_PULL,
        consumerGroup = "gid-redeliver-control",
        maxReconsumeTimes = 5,
        delayLevelWhenNextConsume = 3)
public class RedeliverControlConsumer implements RocketMQListener<OrderEvent> {

    @Override
    public void onMessage(OrderEvent event) {
        if (event.orderId().endsWith("-retry")) {
            log.warn("[重投控制消费者] 模拟失败，下次重投延迟档位 3（10s）: orderId={}", event.orderId());
            throw new IllegalStateException("模拟下游不可用：" + event.orderId());
        }
        log.info("[重投控制消费者] 处理成功: orderId={}", event.orderId());
    }
}
