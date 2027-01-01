package com.small.rose.boot3rocketmq.producer;

import com.small.rose.boot3rocketmq.dto.OrderEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.MessageQueueSelector;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.message.MessageQueue;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ OrderlyProducer ] 分区顺序消息生产者（场景 4）
 * @Function: 功能：按 orderId 的 hash 把同一订单的消息固定路由到同一个 MessageQueue
 * @Scenario: 场景 4（按 key 保序）：同一订单的状态变更必须按顺序处理，不同订单可并行
 * @Solution: 方案：
 *            1. 用 syncSendOrderly(topic, payload, hashKey, timeout) 发送
 *            2. hashKey 传 orderId，RocketMQ 内部按 hashKey 选择队列（等价于自定义 MessageQueueSelector）
 *            3. 消费端用 MessageListenerOrderly 按队列加锁串行消费，保证分区内严格有序
 * @Important: 重要：
 *            1. 顺序性由「队列 + 单线程消费」保证，跨队列之间不保证顺序
 *            2. 发送失败时不要换队列重试，否则会破坏顺序；syncSendOrderly 内部已处理
 *            3. Topic 队列数需 ≥ 2 才有并行意义；全局顺序（场景 9）则固定 1 个队列
 * @Date: 2026/12/6 周日 14:35
 * @Version: v1.0
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OrderlyProducer {

    private final RocketMQTemplate rocketMQTemplate;

    /**
     * 按顺序发送订单事件：同一 orderId 的消息落入同一队列。
     *
     * @param topic  顺序 Topic
     * @param event  订单事件
     * @param hashKey 路由 key（通常取 orderId），相同 key 必落同一队列
     */
    public SendResult sendOrderly(String topic, OrderEvent event, String hashKey) {
        SendResult result = rocketMQTemplate.syncSendOrderly(topic, event, hashKey, 5000);
        log.info("[顺序生产者] 发送成功 orderId={}, hashKey={}, queueId={}, offset={}",
                event.orderId(), hashKey,
                result.getMessageQueue().getQueueId(), result.getQueueOffset());
        return result;
    }

    /**
     * 自定义 MessageQueueSelector 示例：展示底层队列选择逻辑。
     * syncSendOrderly 内部即用类似逻辑（hash % queueSize）。
     * 这里给出实现供需要「按业务规则强制指定队列」时参考。
     */
    public MessageQueueSelector orderIdSelector() {
        return new MessageQueueSelector() {
            @Override
            public MessageQueue select(List<MessageQueue> queues, org.apache.rocketmq.common.message.Message message, Object arg) {
                String orderId = (String) arg;
                int index = Math.abs(orderId.hashCode()) % queues.size();
                return queues.get(index);
            }
        };
    }
}
