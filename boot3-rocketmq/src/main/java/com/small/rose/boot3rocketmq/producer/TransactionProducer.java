package com.small.rose.boot3rocketmq.producer;

import com.small.rose.boot3rocketmq.config.RocketMQTransactionConfig;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.TransactionSendResult;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ TransactionProducer ] 事务消息生产者（场景 6）
 * @Function: 功能：用 sendMessageInTransaction 发送半消息（half message），由 TransactionListener 决定提交/回滚
 * @Scenario: 场景 6（事务半消息 + 回查）：跨库/跨服务操作与消息发送的原子性
 *             典型：订单创建 + 库存扣减 + 积分发放需与消息一致
 * @Solution: 方案（RocketMQ 两阶段提交）：
 *            1. 生产者发送 half message 到 Broker，消息对消费者不可见
 *            2. Broker 返回成功回调 executeLocalTransaction（本地事务执行）
 *            3. 本地事务成功 → COMMIT（消息可见）；失败 → ROLLBACK（消息丢弃）
 *            4. 本地事务超时/宕机 → 状态 UNKNOWN，Broker 定时回查 checkLocalTransaction
 * @Important: 重要：
 *            1. 必须使用事务专用 group（gid-order-txn-producer），不能与通用 group 混用
 *            2. arg 参数（本例传 orderId）会在 executeLocalTransaction 与 checkLocalTransaction 中拿到，
 *               但回查时消息体需携带足够信息（本地事务状态需持久化到 DB，C 层 README 给出方案）
 *            3. 本例的本地事务用内存 ConcurrentHashMap 模拟状态，生产环境必须换 DB 事务
 * @Date: 2026/12/6 周日 15:20
 * @Version: v1.0
 */
@Slf4j
@Component
public class TransactionProducer {

    /** 注入事务专用模板（按 Bean 名限定），避免误用通用模板导致 group 冲突 */
    private final RocketMQTemplate transactionTemplate;

    public TransactionProducer(@Qualifier("transactionProducerTemplate") RocketMQTemplate transactionTemplate) {
        this.transactionTemplate = transactionTemplate;
    }

    /**
     * 发送事务消息。
     *
     * @param topic 事务 Topic
     * @param event 订单事件
     * @param arg   本地事务参数（传给 TransactionListener，通常是 orderId 或本地事务记录 ID）
     * @return 事务发送结果（含事务 ID）
     */
    public TransactionSendResult sendInTransaction(String topic, OrderEvent event, Object arg) {
        TransactionSendResult result = transactionTemplate.sendMessageInTransaction(
                topic,
                MessageBuilder.withPayload(event).build(),
                arg);
        log.info("[事务生产者] 半消息已发送: orderId={}, txId={}, localTransactionState={}",
                event.orderId(), result.getTransactionId(), result.getLocalTransactionState());
        return result;
    }

    /** 事务专用生产者组常量（便于 Controller/README 引用） */
    public static String txProducerGroup() {
        return RocketMQTransactionConfig.TX_PRODUCER_GROUP;
    }
}
