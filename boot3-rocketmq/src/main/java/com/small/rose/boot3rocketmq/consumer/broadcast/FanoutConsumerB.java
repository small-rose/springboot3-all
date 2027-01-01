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
 * @Description: [ FanoutConsumerB ] 广播消费者 B（场景 2，积分系统）
 * @Function: 功能：与 A/C 同组广播，独立收到全量 order-fanout 消息
 * @Scenario: 场景 2（扇出）：订单创建通知积分系统加分
 * @Solution: 方案：同 consumerGroup=gid-fanout + BROADCASTING 模型
 * @Important: 重要：广播模型下三个消费者日志应各出现一次、内容相同，这是扇出生效的标志
 * @Date: 2026/12/6 周日 14:52
 * @Version: v1.0
 */
@Slf4j
@Component
@RocketMQMessageListener(
        topic = TopicConstants.ORDER_FANOUT,
        consumerGroup = TopicConstants.GID_FANOUT,
        messageModel = MessageModel.BROADCASTING)
public class FanoutConsumerB implements RocketMQListener<OrderEvent> {

    @Override
    public void onMessage(OrderEvent event) {
        log.info("[扇出消费者 B-积分] 收到订单: orderId={}, product={}", event.orderId(), event.product());
    }
}
