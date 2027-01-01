package com.small.rose.boot3rocketmq.consumer.delay;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.DelayEnvelope;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.Comparator;
import java.util.PriorityQueue;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ DelayScheduler ] 案例 5：延迟消息定时转发器
 * @Function: 监听器把未到期信封放入内存优先队列；定时任务每秒扫描队首，到期则转发到目标 Topic
 *
 * 限制：内存队列在进程重启后丢失。生产环境建议替换为：
 *  1) Redis ZSET（score=deliverAt，定时 ZRANGEBYSCORE 取出）
 *  2) 数据库延迟表 + 定时扫描
 *  3) RocketMQ 原生延迟消息 / Pulsar deliverAfter
 * @Version: v1.0
 */
@Component
public class DelayScheduler {

    private final PriorityQueue<DelayEnvelope> queue =
            new PriorityQueue<>(Comparator.comparingLong(DelayEnvelope::deliverAt));
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public DelayScheduler(KafkaTemplate<String, Object> kafkaTemplate, ObjectMapper objectMapper) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    @KafkaListener(topics = TopicConstants.ORDER_DELAY, groupId = TopicConstants.GROUP_DELAY)
    public void accept(DelayEnvelope envelope) {
        synchronized (queue) {
            queue.offer(envelope);
        }
        System.out.printf("[延迟调度] 入队 id=%s deliverAt=%d 当前队列=%d%n",
                envelope.id(), envelope.deliverAt(), queue.size());
    }

    @Scheduled(fixedDelay = 1000)
    public void dispatch() {
        while (true) {
            DelayEnvelope envelope;
            synchronized (queue) {
                envelope = queue.peek();
                if (envelope == null || envelope.deliverAt() > System.currentTimeMillis()) {
                    break;
                }
                queue.poll();
            }
            try {
                OrderEvent event = objectMapper.readValue(envelope.payload(), OrderEvent.class);
                kafkaTemplate.send(envelope.targetTopic(), envelope.messageKey(), event);
                System.out.printf("[延迟转发] id=%s 已投递 topic=%s key=%s 订单=%s%n",
                        envelope.id(), envelope.targetTopic(), envelope.messageKey(), event.orderId());
            } catch (Exception e) {
                System.err.println("[延迟转发] 失败: " + e.getMessage());
            }
        }
    }
}
