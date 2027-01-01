package com.small.rose.boot3rocketmq.controller;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import com.small.rose.boot3rocketmq.dto.ReplyEvent;
import com.small.rose.boot3rocketmq.producer.BatchProducer;
import com.small.rose.boot3rocketmq.producer.DelayProducer;
import com.small.rose.boot3rocketmq.producer.FilterProducer;
import com.small.rose.boot3rocketmq.producer.OrderlyProducer;
import com.small.rose.boot3rocketmq.producer.ReplyProducer;
import com.small.rose.boot3rocketmq.producer.SimpleProducer;
import com.small.rose.boot3rocketmq.producer.TransactionProducer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.TransactionSendResult;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.UUID;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ DemoController ] 18 个 RocketMQ 案例的统一 REST 触发入口
 * @Function: 功能：每个接口发送对应场景的消息并返回发送元数据；消费结果在控制台日志观察
 * @Scenario: 场景：A 层 5 个 + B 层 13 个案例，全部通过 HTTP 接口触发，便于验证与自动化
 * @Solution: 方案：Controller 只负责组装消息体并调用 Producer，不在 Controller 写业务逻辑；
 *            所有 Producer 均为 Spring Bean，测试时用 @MockBean 替换即可离线运行
 * @Important: 重要：
 *            1. 发送消息前需启动 Broker 并建好 Topic（docs/rocketmq/init-topics.sh）
 *            2. 顺序场景请连续多次请求相同 key 以验证同 key 有序
 *            3. 事务场景用 orderId 后缀 -fail 触发回滚对照
 * @Date: 2026/12/6 周日 16:50
 * @Version: v1.0
 */
@Slf4j
@RestController
@RequestMapping("/api/rocketmq")
@RequiredArgsConstructor
public class DemoController {

    private final SimpleProducer simpleProducer;
    private final OrderlyProducer orderlyProducer;
    private final DelayProducer delayProducer;
    private final TransactionProducer transactionProducer;
    private final BatchProducer batchProducer;
    private final FilterProducer filterProducer;
    private final ReplyProducer replyProducer;

    /** 统一构造订单事件（自动生成订单号） */
    private OrderEvent event(String product, String status) {
        return OrderEvent.of(product, "99.00", status);
    }

    /** 健康检查：无需 Broker 即可返回 */
    @GetMapping("/health")
    public String health() {
        return "OK: boot3-rocketmq 18 个案例接口就绪";
    }

    // ===== A 层：基础消息模型 =====

    /** 场景 1：点对点（同步发送 + 异步发送对照） */
    @PostMapping("/p2p")
    public String p2p(@RequestParam(defaultValue = "p2p-item") String name,
                      @RequestParam(defaultValue = "false") boolean async) {
        OrderEvent event = event(name, "CREATED");
        if (async) {
            simpleProducer.asyncSend(TopicConstants.ORDER_P2P, event);
            return "OK: 异步发送已提交 " + event.orderId();
        }
        SendResult result = simpleProducer.syncSend(TopicConstants.ORDER_P2P, event);
        return "OK: 同步发送成功 " + event.orderId() + " msgId=" + result.getMsgId();
    }

    /** 场景 2：广播扇出（同 group + BROADCASTING，三个消费者各收全量） */
    @PostMapping("/fanout")
    public String fanout(@RequestParam(defaultValue = "fanout-item") String name) {
        OrderEvent event = event(name, "CREATED");
        SendResult result = simpleProducer.syncSend(TopicConstants.ORDER_FANOUT, event);
        return "OK: 扇出消息已发送 " + event.orderId() + " msgId=" + result.getMsgId();
    }

    /** 场景 3：竞争消费（连续发送多条观察 A/B 分摊） */
    @PostMapping("/m2m")
    public String m2m(@RequestParam(defaultValue = "5") int count) {
        for (int i = 0; i < count; i++) {
            simpleProducer.syncSend(TopicConstants.ORDER_M2M, event("m2m-item-" + i, "CREATED"));
        }
        return "OK: 已发送 " + count + " 条竞争消费消息";
    }

    /** 场景 4：按 key 保序（同 key 连发多条，观察同队列有序） */
    @PostMapping("/ordered")
    public String ordered(@RequestParam(defaultValue = "order-key-123") String key,
                          @RequestParam(defaultValue = "5") int count) {
        for (int i = 0; i < count; i++) {
            OrderEvent event = OrderEvent.of("orderly-item-" + i, "99.00", "CREATED");
            orderlyProducer.sendOrderly(TopicConstants.ORDER_ORDERED,
                    new OrderEvent(key + "-" + i, event.product(), event.amount(), event.status(), event.createdAt()),
                    key);
        }
        return "OK: 已按 key=" + key + " 顺序发送 " + count + " 条";
    }

    /** 场景 5：原生延迟消息（seconds 秒后投递） */
    @PostMapping("/delay")
    public String delay(@RequestParam(defaultValue = "10") long seconds) {
        SendResult result = delayProducer.sendBySeconds(TopicConstants.ORDER_DELAY, event("delay-item", "CREATED"), seconds);
        return "OK: 延迟 " + seconds + "s 消息已发送 msgId=" + result.getMsgId();
    }

    // ===== B 层：RocketMQ 特有机制 =====

    /** 场景 6：事务消息（fail=true 用 -fail 后缀触发回滚） */
    @PostMapping("/txn")
    public String txn(@RequestParam(defaultValue = "false") boolean fail) {
        OrderEvent event = event("txn-item", "CREATED");
        String orderId = fail ? event.orderId() + "-fail" : event.orderId();
        OrderEvent txEvent = new OrderEvent(orderId, event.product(), event.amount(), event.status(), event.createdAt());
        TransactionSendResult result = transactionProducer.sendInTransaction(TopicConstants.ORDER_TXN, txEvent, orderId);
        return "OK: 事务消息已发送 orderId=" + orderId + " state=" + result.getLocalTransactionState();
    }

    /** 场景 7：Tag 过滤（发送 CREATED tag） */
    @PostMapping("/filter/tag")
    public String filterTag(@RequestParam(defaultValue = "CREATED") String tag) {
        SendResult result = filterProducer.sendWithTag(TopicConstants.ORDER_FILTER_TAG, tag, event("tag-item", tag));
        return "OK: Tag=" + tag + " 消息已发送 msgId=" + result.getMsgId();
    }

    /** 场景 8：SQL92 过滤（发大额 VIP 与普通两批，观察只有 VIP 大额被消费） */
    @PostMapping("/filter/sql")
    public String filterSql(@RequestParam(defaultValue = "true") boolean vip,
                            @RequestParam(defaultValue = "200.00") String amount) {
        SendResult result = filterProducer.sendWithSqlProperties(
                TopicConstants.ORDER_FILTER_SQL, event("sql-item", "PAID"), amount, vip);
        return "OK: SQL92 消息已发送 vip=" + vip + " amount=" + amount + " msgId=" + result.getMsgId();
    }

    /** 场景 9：全局顺序（单队列 Topic） */
    @PostMapping("/global")
    public String global(@RequestParam(defaultValue = "5") int count) {
        for (int i = 0; i < count; i++) {
            orderlyProducer.sendOrderly(TopicConstants.ORDER_GLOBAL,
                    event("global-item-" + i, "CREATED"), "GLOBAL");
        }
        return "OK: 已向单队列 Topic 顺序发送 " + count + " 条";
    }

    /** 场景 10：批量收发 */
    @PostMapping("/batch")
    public String batch(@RequestParam(defaultValue = "5") int count) {
        List<OrderEvent> events = java.util.stream.IntStream.range(0, count)
                .mapToObj(i -> event("batch-item-" + i, "CREATED"))
                .toList();
        SendResult result = batchProducer.sendBatch(TopicConstants.ORDER_BATCH, events);
        return "OK: 批量发送 " + count + " 条 msgId=" + result.getMsgId();
    }

    /** 场景 11：单向发送（无确认） */
    @PostMapping("/oneway")
    public String oneway(@RequestParam(defaultValue = "oneway-item") String name) {
        simpleProducer.sendOneWay(TopicConstants.ORDER_ONEWAY, event(name, "CREATED"));
        return "OK: 单向消息已发出（无确认）";
    }

    /** 场景 12：请求-响应（阻塞等待应答端返回 ReplyEvent） */
    @PostMapping("/reply")
    public String reply() {
        ReplyEvent reply = replyProducer.requestReply(TopicConstants.ORDER_REPLY, event("reply-item", "CREATED"));
        return "OK: 收到应答 " + (reply == null ? "超时无应答" : "code=" + reply.code() + ", " + reply.message());
    }

    /** 场景 13：重试与死信（dlq=true 用 -dlq 后缀触发重试耗尽进入死信） */
    @PostMapping("/retry")
    public String retry(@RequestParam(defaultValue = "false") boolean dlq) {
        OrderEvent event = event("retry-item", "CREATED");
        String orderId = dlq ? event.orderId() + "-dlq" : event.orderId();
        SendResult result = simpleProducer.syncSend(TopicConstants.ORDER_RETRY,
                new OrderEvent(orderId, event.product(), event.amount(), event.status(), event.createdAt()));
        return "OK: 重试场景消息已发送 orderId=" + orderId + " msgId=" + result.getMsgId();
    }

    /** 场景 14：重投控制（-retry 后缀触发失败并按档位 3 延迟 10s 重投） */
    @PostMapping("/redeliver")
    public String redeliver(@RequestParam(defaultValue = "true") boolean fail) {
        OrderEvent event = event("redeliver-item", "CREATED");
        String orderId = fail ? event.orderId() + "-retry" : event.orderId();
        SendResult result = simpleProducer.syncSend(TopicConstants.ORDER_PULL,
                new OrderEvent(orderId, event.product(), event.amount(), event.status(), event.createdAt()));
        return "OK: 重投控制消息已发送 orderId=" + orderId + " msgId=" + result.getMsgId();
    }

    /** 场景 15：Pull 拉取（向 order-pull 发消息，由后台 Pull 线程主动拉取） */
    @PostMapping("/pull")
    public String pull(@RequestParam(defaultValue = "pull-item") String name) {
        SendResult result = simpleProducer.syncSend(TopicConstants.ORDER_PULL, event(name, "CREATED"));
        return "OK: Pull 场景消息已发送 msgId=" + result.getMsgId();
    }

    /** 场景 16：消息轨迹 + Header 透传（向 order-p2p 发送，TraceConsumer 打印 traceId） */
    @PostMapping("/trace")
    public String trace(@RequestParam(defaultValue = "trace-item") String name) {
        SendResult result = simpleProducer.syncSend(TopicConstants.ORDER_P2P, event(name, "CREATED"));
        return "OK: 轨迹消息已发送 msgId=" + result.getMsgId();
    }

    /** 场景 17/18：ACL 与压缩属于配置级能力（见 application.yaml），此接口发送大消息体触发压缩 */
    @PostMapping("/compress")
    public String compress() {
        String bigProduct = "大消息体-" + UUID.randomUUID().toString().repeat(400);  // 远超 4KB
        SendResult result = simpleProducer.syncSend(TopicConstants.ORDER_P2P,
                new OrderEvent("ORD-COMPRESS-" + UUID.randomUUID().toString().substring(0, 8),
                        bigProduct, "999.00", "CREATED", java.time.LocalDateTime.now()));
        return "OK: 大消息已发送（触发自动压缩）msgId=" + result.getMsgId();
    }
}
