package com.small.rose.boot3pulsar.controller;

import com.small.rose.boot3pulsar.common.TopicConstants;
import com.small.rose.boot3pulsar.dto.OrderEvent;
import com.small.rose.boot3pulsar.producer.DelayedProducer;
import com.small.rose.boot3pulsar.producer.OrderedProducer;
import com.small.rose.boot3pulsar.producer.SimpleProducer;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.springframework.http.ResponseEntity;
import org.springframework.pulsar.core.PulsarTemplate;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ OrderController ] 说明： 无
 * @Function: 功能描述： 无
 * @Date: 2026/12/3 周四 17:28
 * @Version: v1.0

 * REST 控制器，提供 API 触发各场景的消息发送
 */
@RestController
@RequestMapping("/api/demo")
public class DemoController {


    private final SimpleProducer simpleProducer;
    private final OrderedProducer orderedProducer;
    private final DelayedProducer delayedProducer;
    private final PulsarTemplate<OrderEvent> pulsarTemplate;

    public DemoController(SimpleProducer simpleProducer,
            OrderedProducer orderedProducer,
            DelayedProducer delayedProducer,
            PulsarTemplate<OrderEvent> pulsarTemplate) {
        this.simpleProducer = simpleProducer;
        this.orderedProducer = orderedProducer;
        this.delayedProducer = delayedProducer;
        this.pulsarTemplate = pulsarTemplate;
    }

    /**
     * 发送消息到指定 Topic（通用接口）
     * @param topic  Topic 名称（不带 persistent://public/default/ 前缀）
     * @param userId 用户ID
     * @return 消息ID
     */
    @PostMapping("/send/{topic}")
    public ResponseEntity<String> sendToTopic(@PathVariable String topic,
            @RequestParam(defaultValue = "user1") String userId) throws Exception {
        OrderEvent event = new OrderEvent(UUID.randomUUID().toString(), userId, Math.random() * 1000, Instant.now());
        String fullTopic = "persistent://public/default/" + topic;
        var msgId = pulsarTemplate.newMessage(event)
                .withTopic(fullTopic)
                .withMessageCustomizer(mb -> mb.key(event.getOrderId()))
                .send();
        return ResponseEntity.ok("已发送到 " + fullTopic + "，消息ID: " + msgId);
    }

    /**
     * 发送顺序消息（带 key）
     * @param key 消息 key（用于确定分区）
     * @return 消息ID
     */
    @PostMapping("/send/ordered")
    public ResponseEntity<String> sendOrdered(@RequestParam(defaultValue = "order-key-123") String key) throws Exception {
        OrderEvent event = new OrderEvent(key, "userX", 888.88, Instant.now());
        var msgId = orderedProducer.send(event);
        return ResponseEntity.ok("已发送顺序消息，消息ID: " + msgId);
    }

    /**
     * 发送延迟消息
     * @param seconds 延迟秒数
     * @return 消息ID
     */
    @PostMapping("/send/delayed")
    public ResponseEntity<String> sendDelayed(@RequestParam(defaultValue = "10") int seconds) throws Exception {
        OrderEvent event = new OrderEvent(UUID.randomUUID().toString(), "delayUser", 50.0, Instant.now());
        var msgId = delayedProducer.sendAfter(event, seconds, TimeUnit.SECONDS);
        return ResponseEntity.ok("已发送延迟 " + seconds + " 秒的消息，消息ID: " + msgId);
    }

    /**
     * 发送扇出消息（发送到 fanout Topic）
     * @param userId 用户ID
     * @return 消息ID
     */
    @PostMapping("/send/fanout")
    public ResponseEntity<String> sendFanout(@RequestParam(defaultValue = "user1") String userId) throws Exception {
        OrderEvent event = new OrderEvent(UUID.randomUUID().toString(), userId, 299.99, Instant.now());
        var msgId = simpleProducer.sendToTopic(TopicConstants.ORDER_FANOUT, event);
        return ResponseEntity.ok("已发送扇出消息，消息ID: " + msgId);
    }
}
