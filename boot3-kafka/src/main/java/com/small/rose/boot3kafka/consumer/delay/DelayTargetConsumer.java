package com.small.rose.boot3rocketmq.consumer.delay;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ DelayTargetConsumer ] 案例 5：延迟消息最终投递目标消费者
 * @Function: 对比发送时间与收到时间的时间差，验证延迟效果
 * @Version: v1.0
 */
@Component
public class DelayTargetConsumer {

    @KafkaListener(topics = TopicConstants.ORDER_DELAY_TARGET, groupId = "group-delay-target")
    public void consume(OrderEvent event) {
        System.out.printf("[延迟目标消费者] 收到订单 %s，事件时间=%s，当前时间=%s%n",
                event.orderId(), event.createdAt(), java.time.LocalDateTime.now());
    }
}
