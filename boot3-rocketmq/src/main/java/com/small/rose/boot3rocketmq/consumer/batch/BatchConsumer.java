package com.small.rose.boot3rocketmq.consumer.batch;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ BatchConsumer ] 批量消费者（场景 10）
 * @Function: 功能：实现 RocketMQListener<List<OrderEvent>>，一次收到一批消息而非单条
 * @Scenario: 场景 10（批量收发）：批量导入订单时一次处理多条，提高吞吐
 * @Solution: 方案：
 *            starter 检测到泛型参数为 List<T> 时，自动批量消费（每次 pull 拉取的一批消息
 *            反序列化为 List<T> 传给 onMessage），无需额外配置 batch 开关
 * @Important: 重要：
 *            1. 批量消费下任一条处理失败会导致整批重投，业务需保证幂等
 *            2. 批大小由 Broker 的 pullBatchSize 与客户端 consumeBatchSize 决定
 *            3. 顺序模式下不支持批量消费（consumeMode=ORDERLY 时为单条）
 * @Date: 2026/12/6 周日 16:00
 * @Version: v1.0
 */
@Slf4j
@Component
@RocketMQMessageListener(
        topic = TopicConstants.ORDER_BATCH,
        consumerGroup = TopicConstants.GID_BATCH)
public class BatchConsumer implements RocketMQListener<List<OrderEvent>> {

    @Override
    public void onMessage(List<OrderEvent> events) {
        log.info("[批量消费者] 一次收到 {} 条订单: {}", events.size(),
                events.stream().map(OrderEvent::orderId).toList());
    }
}
