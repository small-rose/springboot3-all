package com.small.rose.boot3pulsar.producer;

import com.small.rose.boot3pulsar.common.TopicConstants;
import com.small.rose.boot3pulsar.dto.OrderEvent;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.MessageRoutingMode;
import org.apache.pulsar.client.api.PulsarClientException;
import org.springframework.context.annotation.Configuration;
import org.springframework.pulsar.core.PulsarTemplate;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ OrderProducer ] 说明： 无
 * @Function: 功能描述： 场景5 带 key 的顺序发送
 * @Date: 2026/12/3 周四 17:27
 * @Version: v1.0
 *
 * 顺序消息生产者：向分区 Topic 发送消息，保证相同 key 的消息落在同一分区
 **/
@Configuration
public class OrderedProducer {

    private final PulsarTemplate<OrderEvent> template;

    public OrderedProducer(PulsarTemplate<OrderEvent> template) {
    this.template = template;
    }

    /**
     * 发送带 key 的消息到顺序 Topic（分区 Topic）
     * @param event 订单事件
     * @return 消息 ID
     * @throws PulsarClientException 发送异常
     */
    public MessageId send(OrderEvent event) throws PulsarClientException{
        return template.newMessage(event)
                .withTopic(TopicConstants.ORDER_ORDERED)
                .withMessageCustomizer(mb -> mb.key(event.getOrderId()))
                // 使用自定义分区路由，确保 key hash 决定分区
                .withProducerCustomizer(pb -> pb.messageRoutingMode(MessageRoutingMode.CustomPartition))
                .send();
    }
}
