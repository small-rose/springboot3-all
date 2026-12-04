package com.small.rose.boot3pulsar.producer.txn;

import com.small.rose.boot3pulsar.common.TopicConstants;
import com.small.rose.boot3pulsar.dto.OrderEvent;
import org.apache.pulsar.client.api.PulsarClientException;
import org.springframework.pulsar.core.PulsarTemplate;
import org.springframework.stereotype.Service;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ TransactionalProducerServiceA ] 说明： 无
 * @Function: 功能描述： 无
 * @Date: 2026/12/4 周五 15:35
 * @Version: v1.0

 * 方案A 生产者服务 —— 容器级事务
 *
 * 当 spring.pulsar.transaction.enabled=true 时，监听器容器已在调用方法前开启事务，
 * 此处的 send 会自动加入该事务，无需额外包装。
 * 方法抛异常 → 容器回滚（包括上游 ack）。
 */
@Service
public class TransactionalProducerServiceA {

    private final PulsarTemplate<OrderEvent> template;

    public TransactionalProducerServiceA(PulsarTemplate<OrderEvent> template) {
        this.template = template;
    }

    public void produce(OrderEvent event) throws PulsarClientException{
        template.newMessage(event)
                .withTopic(TopicConstants.ORDER_TXN_OUT)
                .withMessageCustomizer(mb -> mb.key(event.getOrderId()))
                .send();
    }
}
