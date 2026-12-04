package com.small.rose.boot3pulsar.producer;

import com.small.rose.boot3pulsar.dto.OrderEvent;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClientException;
import org.springframework.pulsar.core.PulsarTemplate;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ SimpleProducer ] 说明： 无
 * @Function: 功能描述： 场景1/2/3/4 普通发送    1 生产 1 消费（Exclusive，全局有序）
 * @Date: 2026/12/4 周五 14:40
 * @Version: v1.0
 */
@Component
public class SimpleProducer {

    private final PulsarTemplate<OrderEvent> template;

    public SimpleProducer(PulsarTemplate<OrderEvent> t) { this.template = t; }


    /**
     * 发送消息到指定的 Topic
     * @param topic 完整 Topic 路径
     * @param event 订单事件
     * @return 消息 ID
     * @throws PulsarClientException 发送异常
     */
    public MessageId sendToTopic(String topic, OrderEvent event) throws PulsarClientException {
        return template.newMessage(event)
                .withTopic(topic)
                .withMessageCustomizer(mb -> mb.key(event.getOrderId()))
                .send();
    }
}
