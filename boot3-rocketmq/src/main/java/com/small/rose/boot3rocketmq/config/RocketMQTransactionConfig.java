package com.small.rose.boot3rocketmq.config;

import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.DefaultMQProducer;
import org.apache.rocketmq.spring.autoconfigure.RocketMQProperties;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ RocketMQTransactionConfig ] 事务消息专用生产者模板配置（场景 6）
 * @Function: 功能：创建独立的 transactionProducerTemplate Bean，绑定事务专用生产者组
 * @Scenario: 场景 6（事务半消息 + 回查）：事务消息必须使用独立 producer group，
 *            且 @RocketMQTransactionListener 需通过 rocketMQTemplateBeanName 指向该模板
 * @Solution: 方案：
 *            1. 从 application.yaml 读取 nameServer，创建 DefaultMQProducer 并设置事务专用 group
 *            2. 用 new RocketMQTemplate(producer) 构造模板，Bean 名 = transactionProducerTemplate
 *            3. OrderTransactionListener 上标注 @RocketMQTransactionListener(rocketMQTemplateBeanName="transactionProducerTemplate")
 * @Important: 重要：
 *            1. 事务 group 不能与通用 producer group（gid-order-producer）相同，否则 RocketMQ 报组冲突
 *            2. 事务消息发送调用 template.sendMessageInTransaction(...)，不是 syncSend
 *            3. 半消息（half message）对消费者不可见，直到本地事务执行完成后 commit/rollback
 * @Date: 2026/12/6 周日 14:25
 * @Version: v1.0
 */
@Slf4j
@Configuration
public class RocketMQTransactionConfig {

    /** 事务专用生产者组（必须与通用组不同） */
    public static final String TX_PRODUCER_GROUP = "gid-order-txn-producer";

    /**
     * 事务消息专用模板。
     * Bean 名必须精确为 transactionProducerTemplate，供 @RocketMQTransactionListener 按名绑定。
     */
    @Bean(name = "transactionProducerTemplate")
    public RocketMQTemplate transactionProducerTemplate(RocketMQProperties properties) {
        DefaultMQProducer producer = new DefaultMQProducer(TX_PRODUCER_GROUP);
        producer.setNamesrvAddr(properties.getNameServer());
        producer.setSendMsgTimeout(5000);
        producer.setRetryTimesWhenSendFailed(2);
        // 2.3.3 的 RocketMQTemplate 只有无参构造器，需先构造再 setProducer
        RocketMQTemplate template = new RocketMQTemplate();
        template.setProducer(producer);
        log.info("[事务配置] 事务专用模板已创建：group={}, nameServer={}", TX_PRODUCER_GROUP, properties.getNameServer());
        return template;
    }
}
