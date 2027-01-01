package com.small.rose.boot3rocketmq.controller;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import com.small.rose.boot3rocketmq.producer.BatchProducer;
import com.small.rose.boot3rocketmq.producer.DelayProducer;
import com.small.rose.boot3rocketmq.producer.OrderedProducer;
import com.small.rose.boot3rocketmq.producer.PartitionProducer;
import com.small.rose.boot3rocketmq.producer.ReplyProducer;
import com.small.rose.boot3rocketmq.producer.SimpleProducer;
import com.small.rose.boot3rocketmq.producer.TransactionalProducer;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDateTime;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ DemoController ] 16 个案例的统一 REST 触发入口
 * @Function: 每个接口发送对应场景的消息，返回发送元数据；消费结果看控制台日志
 * @Version: v1.0
 */
@RestController
@RequestMapping("/api/kafka")
public class DemoController {

    private final SimpleProducer simpleProducer;
    private final OrderedProducer orderedProducer;
    private final PartitionProducer partitionProducer;
    private final BatchProducer batchProducer;
    private final DelayProducer delayProducer;
    private final TransactionalProducer transactionalProducer;
    private final ReplyProducer replyProducer;

    public DemoController(SimpleProducer simpleProducer, OrderedProducer orderedProducer,
                          PartitionProducer partitionProducer, BatchProducer batchProducer,
                          DelayProducer delayProducer, TransactionalProducer transactionalProducer,
                          ReplyProducer replyProducer) {
        this.simpleProducer = simpleProducer;
        this.orderedProducer = orderedProducer;
        this.partitionProducer = partitionProducer;
        this.batchProducer = batchProducer;
        this.delayProducer = delayProducer;
        this.transactionalProducer = transactionalProducer;
        this.replyProducer = replyProducer;
    }

    private OrderEvent event(String product, String amount, String status) {
        return new OrderEvent(
                java.util.UUID.randomUUID().toString().substring(0, 8),
                product, amount, status, LocalDateTime.now());
    }

    @GetMapping("/health")
    public String health() {
        return "OK: boot3-kafka 案例接口就绪";
    }

    /** 案例 1：点对点 */
    @PostMapping("/p2p")
    public String p2p(@RequestParam(defaultValue = "p2p-item") String name,
                      @RequestParam(defaultValue = "99.00") String amount) throws Exception {
        return "OK: " + simpleProducer.sendAndWait(TopicConstants.ORDER_P2P, name, event(name, amount, "CREATED"));
    }

    /** 差异化消息体：支付事件 */
    @PostMapping("/payment")
    public String payment(@RequestParam(defaultValue = "ORD-001") String orderId,
                          @RequestParam(defaultValue = "ALIPAY") String channel,
                          @RequestParam(defaultValue = "88.00") String amount) throws Exception {
        return "OK: " + simpleProducer.sendPayment(orderId, channel, amount);
    }

    /** 案例 2：扇出 */
    @PostMapping("/fanout")
    public String fanout(@RequestParam(defaultValue = "fanout-item") String name) throws Exception {
        return "OK: " + simpleProducer.sendAndWait(TopicConstants.ORDER_FANOUT, name, event(name, "10.00", "CREATED"));
    }

    /** 案例 3/15：竞争消费 */
    @PostMapping("/m2m")
    public String m2m(@RequestParam(defaultValue = "5") int count) throws Exception {
        for (int i = 0; i < count; i++) {
            simpleProducer.sendAndWait(TopicConstants.ORDER_M2M, "m2m-" + i,
                    event("m2m-item-" + i, String.valueOf(i), "CREATED"));
        }
        return "OK: 已发送 " + count + " 条竞争消费消息";
    }

    /** 案例 4：按 key 保序 */
    @PostMapping("/ordered")
    public String ordered(@RequestParam(defaultValue = "KEY-A") String key,
                          @RequestParam(defaultValue = "3") int count) throws Exception {
        for (int i = 0; i < count; i++) {
            orderedProducer.send(key, event("ordered-item-" + i, String.valueOf(i), "CREATED"));
        }
        return "OK: 已发送 " + count + " 条同 key 消息，观察 partition 一致";
    }

    /** 案例 5：延迟消息 */
    @PostMapping("/delay")
    public String delay(@RequestParam(defaultValue = "3") int seconds) throws Exception {
        return "OK: " + delayProducer.sendDelayed(seconds, event("delay-item", "66.00", "CREATED"));
    }

    /** 案例 6：指定分区 */
    @PostMapping("/partition")
    public String partition(@RequestParam(defaultValue = "2") int partition) throws Exception {
        return "OK: " + partitionProducer.sendToPartition(partition, event("partition-item", "12.00", "CREATED"));
    }

    /** 案例 7：批量发送与消费 */
    @PostMapping("/batch")
    public String batch(@RequestParam(defaultValue = "6") int count) {
        return "OK: " + batchProducer.sendBatch(count);
    }

    /** 案例 8：事务提交 */
    @PostMapping("/txn/commit")
    public String txnCommit() {
        return "OK: " + transactionalProducer.commitBoth(event("txn-item", "30.00", "CREATED"));
    }

    /** 案例 8：事务回滚 */
    @PostMapping("/txn/rollback")
    public String txnRollback() {
        return "OK: " + transactionalProducer.rollbackBoth(event("txn-rollback", "40.00", "CREATED"));
    }

    /** 案例 9：幂等生产者 */
    @PostMapping("/idempotent")
    public String idempotent(@RequestParam(defaultValue = "IDEM-KEY") String key) throws Exception {
        simpleProducer.sendIdempotent(key, event("idempotent-item", "50.00", "CREATED"));
        return "OK: 同一 key 连续发送 2 次";
    }

    /** 案例 10：重试 + 死信（传 status=FAIL 触发） */
    @PostMapping("/retry")
    public String retry(@RequestParam(defaultValue = "FAIL") String status) throws Exception {
        return "OK: " + simpleProducer.sendAndWait(TopicConstants.ORDER_RETRY, "retry-key",
                event("retry-item", "70.00", status));
    }

    /** 案例 11：手动 ack */
    @PostMapping("/manual")
    public String manual() throws Exception {
        return "OK: " + simpleProducer.sendAndWait(TopicConstants.ORDER_MANUAL, "manual-key",
                event("manual-item", "80.00", "CREATED"));
    }

    /** 案例 12：offset 回溯 + 手动分区分配（共用 order-seek / order-m2m） */
    @PostMapping("/seek")
    public String seek() throws Exception {
        return "OK: " + simpleProducer.sendAndWait(TopicConstants.ORDER_SEEK, "seek-key",
                event("seek-item", "90.00", "CREATED"));
    }

    /** 案例 13：请求-响应 */
    @PostMapping("/reply")
    public String reply() throws Exception {
        return "OK: " + replyProducer.request(event("reply-item", "100.00", "CREATED"));
    }

    /** 案例 14：Header 透传 */
    @PostMapping("/headers")
    public String headers(@RequestParam(defaultValue = "trace-001") String traceId) throws Exception {
        return "OK: " + simpleProducer.sendWithHeaders(TopicConstants.ORDER_FANOUT, "header-key",
                event("header-item", "110.00", "CREATED"), traceId);
    }
}
