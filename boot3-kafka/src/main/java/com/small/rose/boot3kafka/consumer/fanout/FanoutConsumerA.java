package com.small.rose.boot3rocketmq.consumer.fanout;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ FanoutConsumerA ] 案例 2：扇出消费者 A（独立消费组）
 * @Function: 每个 group 独立维护 offset，同一条消息被三个消费者各收一次
 * @Version: v1.0
 */
@Component
public class FanoutConsumerA {

    @KafkaListener(topics = TopicConstants.ORDER_FANOUT, groupId = TopicConstants.GROUP_FANOUT_A)
    public void consume(OrderEvent event) {
        System.out.println("[扇出消费者A] 收到订单: " + event.orderId() + " / " + event.productName());
    }
}
