package com.small.rose.boot3rocketmq.consumer.pull;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.consumer.DefaultLitePullConsumer;
import org.apache.rocketmq.common.consumer.ConsumeFromWhere;
import org.apache.rocketmq.common.message.MessageExt;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.List;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ PullConsumer ] 拉模式消费者（场景 15）
 * @Function: 功能：用 DefaultLitePullConsumer 主动 poll 拉取消息，对比 Push 监听器模式
 * @Scenario: 场景 15（Pull 拉取）：批量处理、流处理、需要精确控制拉取节奏的场景
 * @Solution: 方案：
 *            - @PostConstruct 启动后台线程，循环 poll(1000ms) 拉取 order-pull
 *            - setConsumeFromWhere(CONSUME_FROM_FIRST_OFFSET) 从头消费
 *            - Jackson ObjectMapper 反序列化 JSON 为 OrderEvent
 * @Important: 重要：
 *            1. Pull 模式需手动管理消费进度（自动提交由 commitSync 控制，本例简化不提交）
 *            2. poll 超时返回空列表，需合理设置避免忙等
 *            3. 与 @RocketMQMessageListener（Push 模式）形成对照：Push 由 Broker 推送、Pull 由客户端拉取
 * @Date: 2026/12/6 周日 16:25
 * @Version: v1.0
 */
@Slf4j
@Component
public class PullConsumer {

    @Value("${rocketmq.name-server:127.0.0.1:9876}")
    private String nameServer;

    private final ObjectMapper objectMapper;
    private DefaultLitePullConsumer consumer;
    private Thread pullThread;
    private volatile boolean running = true;

    public PullConsumer(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    /** 启动 Pull 消费者后台线程 */
    @PostConstruct
    public void start() {
        consumer = new DefaultLitePullConsumer(TopicConstants.GID_PULL);
        consumer.setNamesrvAddr(nameServer);
        consumer.setConsumeFromWhere(ConsumeFromWhere.CONSUME_FROM_FIRST_OFFSET);
        try {
            consumer.start();
            consumer.subscribe(TopicConstants.ORDER_PULL, "*");
        } catch (Exception e) {
            log.error("[Pull 消费者] 启动失败（Broker 未启动属正常现象）", e);
            return;
        }
        pullThread = new Thread(() -> {
            while (running) {
                try {
                    List<MessageExt> messages = consumer.poll(1000);
                    for (MessageExt msg : messages) {
                        OrderEvent event = objectMapper.readValue(
                                new String(msg.getBody(), StandardCharsets.UTF_8), OrderEvent.class);
                        log.info("[Pull 消费者] 拉取到订单: orderId={}, queueId={}, 线程={}",
                                event.orderId(), msg.getQueueId(), Thread.currentThread().getName());
                    }
                } catch (Exception e) {
                    // poll(long) 不抛 InterruptedException，统一捕获运行时/解析异常
                    if (!running) {
                        break;
                    }
                    log.warn("[Pull 消费者] 拉取/反序列化异常: {}", e.getMessage());
                }
            }
        }, "rocketmq-pull-consumer");
        pullThread.setDaemon(true);
        pullThread.start();
        log.info("[Pull 消费者] 已启动，后台线程轮询 {} Topic", TopicConstants.ORDER_PULL);
    }

    /** 应用关闭时优雅停止 Pull 线程 */
    @PreDestroy
    public void stop() {
        running = false;
        if (consumer != null) {
            consumer.shutdown();
        }
    }
}
