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
 * @Description: [ CompetingWorkerA ] 竞争消费者 A（场景 3，共 A/B 两个 worker）
 * @Function: 功能：与 B 同组竞争消费 order-m2m，消息在两者间分摊
 * @Scenario: 场景 3（N 对 N 竞争消费）：多个工作节点平摊处理订单，worker 集群横向扩容
 * @Solution: 方案：
 *            两个监听器共用 consumerGroup=gid-m2m + 默认 CLUSTERING 模型：
 *            - 同组消费者分摊队列，每条消息只被其中一个 worker 消费
 *            - 连续发送多条可观察 A/B 日志交替出现
 * @Important: 重要：
 *            1. 竞争消费必须【同 group + CLUSTERING】，与扇出（BROADCASTING）正好相反
 *            2. 重平衡时队列会在 worker 间重新分配，短暂可能出现重复消费，业务需幂等
 *            3. 消费者数量超过 Topic 队列数时，多余消费者空闲（队列是并行度上限）
 * @Date: 2026/12/6 周日 15:00
 * @Version: v1.0
 */
@Slf4j
@Component
@RocketMQMessageListener(
        topic = TopicConstants.ORDER_M2M,
        consumerGroup = TopicConstants.GID_M2M)
public class CompetingWorkerA implements RocketMQListener<OrderEvent> {

    @Override
    public void onMessage(OrderEvent event) {
        log.info("[竞争消费者 A] 处理订单: orderId={}, 线程={}", event.orderId(), Thread.currentThread().getName());
    }
}
