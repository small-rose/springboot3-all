package com.small.rose.boot3rocketmq.consumer.reply;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import com.small.rose.boot3rocketmq.dto.ReplyEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.apache.rocketmq.spring.core.RocketMQReplyListener;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ ReplyConsumer ] 请求-响应应答端（场景 12）
 * @Function: 功能：实现 RocketMQReplyListener<OrderEvent, ReplyEvent>，处理请求并返回应答
 * @Scenario: 场景 12（请求-响应）：库存服务收到订单请求后同步返回扣减结果
 * @Solution: 方案：
 *            实现 RocketMQReplyListener<请求类型, 应答类型>，其 onMessage 返回 ReplyEvent，
 *            starter 自动把返回值写到请求消息指定的 reply-topic，并按 correlationId 关联生产者
 * @Important: 重要：
 *            1. 必须用 RocketMQReplyListener（不是 RocketMQListener），否则不会回写应答
 *            2. 应答类型（ReplyEvent）需能被生产者侧 Jackson 反序列化（同模块共享 DTO）
 *            3. 处理耗时必须小于生产者的 sendAndReceive timeout（本例 5s）
 * @Date: 2026/12/6 周日 16:15
 * @Version: v1.0
 */
@Slf4j
@Component
@RocketMQMessageListener(
        topic = TopicConstants.ORDER_REPLY,
        consumerGroup = TopicConstants.GID_REPLY)
public class ReplyConsumer implements RocketMQReplyListener<OrderEvent, ReplyEvent> {

    @Override
    public ReplyEvent onMessage(OrderEvent event) {
        log.info("[请求-响应应答端] 处理请求: orderId={}, product={}", event.orderId(), event.product());
        // 返回 ReplyEvent，starter 自动回写到 reply-topic，生产者阻塞等待并被唤醒
        return ReplyEvent.ok(event.orderId());
    }
}
