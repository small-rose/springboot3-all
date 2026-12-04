package com.small.rose.boot3pulsar.producer;

import com.small.rose.boot3pulsar.common.TopicConstants;
import com.small.rose.boot3pulsar.dto.OrderEvent;
import java.time.Instant;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClientException;
import org.springframework.pulsar.core.PulsarTemplate;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ DelayedProducer ] 说明： 无
 * @Function: 功能描述： 延迟消息 deliverAfter/deliverAt   延迟消息生产者：支持相对延迟和绝对时间点投递
 * @Date: 2026/12/4 周五 14:40
 * @Version: v1.0
 */
@Component
public class DelayedProducer {

    private final PulsarTemplate<OrderEvent> template;

    public DelayedProducer(PulsarTemplate<OrderEvent> template) {
        this.template = template;
    }

    /**
     * 发送相对延迟消息（从当前时间起延迟多久后可见）
     * @param event 订单事件
     * @param delay 延迟时长
     * @param unit  时间单位
     * @return 消息 ID
     * @throws PulsarClientException 发送异常
     */
    public MessageId sendAfter(OrderEvent event, long delay, TimeUnit unit) throws PulsarClientException {
        return template.newMessage(event)
                .withTopic(TopicConstants.ORDER_DELAY)
                .withMessageCustomizer(mb -> mb
                        .key(event.getOrderId())
                        .deliverAfter(delay, unit))
                .send();
    }

    /**
     * 发送绝对时间点延迟消息（在指定时刻才可见）
     * @param event 订单事件
     * @param when  投递时刻
     * @return 消息 ID
     * @throws PulsarClientException 发送异常
     */
    public MessageId sendAt(OrderEvent event, Instant when) throws PulsarClientException {
        return template.newMessage(event)
                .withTopic(TopicConstants.ORDER_DELAY)
                .withMessageCustomizer(mb -> mb
                        .key(event.getOrderId())
                        .deliverAt(when.toEpochMilli()))
                .send();
    }
}
