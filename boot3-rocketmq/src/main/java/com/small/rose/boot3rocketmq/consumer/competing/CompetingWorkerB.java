package com.small.rose.boot3rocketmq.consumer.competing;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ CompetingWorkerB ] 竞争消费者 B（场景 3）
 * @Function: 功能：与 A 同组竞争消费 order-m2m，验证消息分摊
 * @Scenario: 场景 3：订单履约 worker 集群的第二个节点
 * @Solution: 方案：同 consumerGroup=gid-m2m + 默认 CLUSTERING 模型
 * @Important: 重要：启动多个实例时，同一时刻一条消息只被 A 或 B 其中一个处理（不会双收）
 * @Date: 2026/12/6 周日 15:02
 * @Version: v1.0
 */
@Slf4j
@Component
@RocketMQMessageListener(
        topic = TopicConstants.ORDER_M2M,
        consumerGroup = TopicConstants.GID_M2M)
public class CompetingWorkerB implements RocketMQListener<OrderEvent> {

    @Override
    public void onMessage(OrderEvent event) {
        log.info("[竞争消费者 B] 处理订单: orderId={}, 线程={}", event.orderId(), Thread.currentThread().getName());
    }
}
