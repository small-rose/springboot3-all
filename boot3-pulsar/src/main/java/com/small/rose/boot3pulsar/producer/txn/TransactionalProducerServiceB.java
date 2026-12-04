package com.small.rose.boot3pulsar.producer.txn;

import com.small.rose.boot3pulsar.common.TopicConstants;
import com.small.rose.boot3pulsar.dto.OrderEvent;
import org.apache.pulsar.client.api.MessageId;
import org.springframework.pulsar.core.PulsarTemplate;
import org.springframework.stereotype.Service;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ TransactionalProducerServiceB ] 说明： 无
 * @Function: 功能描述： 无
 * @Date: 2026/12/4 周五 15:36
 * @Version: v1.0

 * 方案B 生产者服务 —— 手动本地事务
 *
 * 使用 executeInTransaction 开启一个本地事务：
 * - 回调正常返回 → commit
 * - 回调抛异常   → rollback
 *
 * 注意：ack 不在此事务内，调用方需在 send 成功后才 ack 上游。
 */
@Service
public class TransactionalProducerServiceB {

    private final PulsarTemplate<OrderEvent> template;

    public TransactionalProducerServiceB(PulsarTemplate<OrderEvent> template) {
        this.template = template;
    }

    public MessageId produceInTransaction(OrderEvent event) {
        return template.executeInTransaction(tpl ->
                tpl.newMessage(event)
                        .withTopic(TopicConstants.ORDER_TXN_OUT)
                        .withMessageCustomizer(mb -> mb.key(event.getOrderId()))
                        .send()
        );
    }
}
