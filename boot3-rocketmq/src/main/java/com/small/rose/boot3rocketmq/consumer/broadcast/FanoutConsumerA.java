package com.small.rose.boot3rocketmq.consumer.broadcast;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.MessageModel;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ FanoutConsumerA ] 广播消费者 A（场景 2，共 A/B/C 三个）
 * @Function: 功能：以 BROADCASTING 模型消费 order-fanout，每个实例都收到全量消息
 * @Scenario: 场景 2（1 对 N 扇出）：订单创建后同时通知风控、积分、物流三个系统
 * @Solution: 方案：
 *            三个监听器用【同一个 consumerGroup + BROADCASTING 模型】：
 *            - 同 group 但广播模型下，每个实例独立维护消费进度，各自收到全量
 *            - 对比：Kafka 扇出靠不同 group；RocketMQ 广播靠同 group + BROADCASTING
 * @Important: 重要：
 *            1. 广播模型下消费进度保存在客户端本地（~/.rocketmq_offsets），Broker 不维护
 *            2. 广播消息不支持重试：消费失败不会重投（由业务自行补偿）
 *            3. 三个消费者若用不同 group + CLUSTERING 也能实现扇出，此处演示广播模型差异
 * @Date: 2026/12/6 周日 14:50
 * @Version: v1.0
 */
@Slf4j
@Component
@RocketMQMessageListener(
        topic = TopicConstants.ORDER_FANOUT,
        consumerGroup = TopicConstants.GID_FANOUT,
        messageModel = MessageModel.BROADCASTING)
public class FanoutConsumerA implements RocketMQListener<OrderEvent> {

    @Override
    public void onMessage(OrderEvent event) {
        log.info("[扇出消费者 A-风控] 收到订单: orderId={}, product={}", event.orderId(), event.product());
    }
}
