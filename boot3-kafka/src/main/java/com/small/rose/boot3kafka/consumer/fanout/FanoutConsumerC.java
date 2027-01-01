package com.small.rose.boot3rocketmq.consumer.fanout;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ FanoutConsumerC ] 案例 2：扇出消费者 C（独立消费组）
 * @Version: v1.0
 */
@Component
public class FanoutConsumerC {

    @KafkaListener(topics = TopicConstants.ORDER_FANOUT, groupId = TopicConstants.GROUP_FANOUT_C)
    public void consume(OrderEvent event) {
        System.out.println("[扇出消费者C] 收到订单: " + event.orderId() + " / " + event.productName());
    }
}
