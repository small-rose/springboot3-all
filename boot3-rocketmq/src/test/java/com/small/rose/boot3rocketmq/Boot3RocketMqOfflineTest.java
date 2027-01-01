package com.small.rose.boot3rocketmq;

import com.small.rose.boot3rocketmq.controller.DemoController;
import com.small.rose.boot3rocketmq.dto.ReplyEvent;
import com.small.rose.boot3rocketmq.producer.BatchProducer;
import com.small.rose.boot3rocketmq.producer.DelayProducer;
import com.small.rose.boot3rocketmq.producer.FilterProducer;
import com.small.rose.boot3rocketmq.producer.OrderlyProducer;
import com.small.rose.boot3rocketmq.producer.ReplyProducer;
import com.small.rose.boot3rocketmq.producer.SimpleProducer;
import com.small.rose.boot3rocketmq.producer.TransactionProducer;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.client.producer.LocalTransactionState;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.TransactionSendResult;
import org.apache.rocketmq.common.message.MessageQueue;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import java.time.LocalDateTime;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultHandlers.print;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ Boot3RocketMqOfflineTest ] 离线测试：MockMvc + Mockito 模拟 18 个案例接口
 * @Function: 功能：
 *            1. 用 @WebMvcTest 只加载 Controller 层，不启动 RocketMQ 监听器容器
 *            2. 用 @MockBean 替换所有 Producer，模拟返回 SendResult / TransactionSendResult
 *            3. 逐一访问 18 个 REST 接口并 andDo(print()) 打印完整请求/响应报文
 * @Scenario: 场景：无外部 Broker 环境下验证 Controller → Producer 的调用链路正确
 * @Solution: 方案：Mockito 打桩 + MockMvc 模拟 HTTP，完全离线可运行（mvn test）
 * @Important: 重要：
 *            1. @WebMvcTest 不加载 @Component 监听器与 @PostConstruct 配置类，不会连接 NameServer
 *            2. 测试仅验证 Web 层与 Producer 调用，不验证真实消息投递（真实投递由 test-api.sh 完成）
 *            3. Mockito 对 void 方法（asyncSend/sendOneWay）用 doNothing()（默认也是 doNothing）
 * @Date: 2026/12/6 周日 17:00
 * @Version: v1.0
 */
@Slf4j
@WebMvcTest(DemoController.class)
class Boot3RocketMqOfflineTest {

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private SimpleProducer simpleProducer;
    @MockBean
    private OrderlyProducer orderlyProducer;
    @MockBean
    private DelayProducer delayProducer;
    @MockBean
    private TransactionProducer transactionProducer;
    @MockBean
    private BatchProducer batchProducer;
    @MockBean
    private FilterProducer filterProducer;
    @MockBean
    private ReplyProducer replyProducer;

    /** 构造模拟的 SendResult（含 msgId / queue / offset） */
    private static SendResult mockSendResult() {
        SendResult result = new SendResult();
        result.setMsgId("MOCK-MSG-" + System.nanoTime());
        result.setMessageQueue(new MessageQueue("mock-topic", "broker-a", 0));
        result.setQueueOffset(100L);
        return result;
    }

    /** 统一打桩：所有 Producer 方法返回模拟结果 */
    @BeforeEach
    void setUp() {
        when(simpleProducer.syncSend(anyString(), any())).thenReturn(mockSendResult());
        doNothing().when(simpleProducer).asyncSend(anyString(), any());
        doNothing().when(simpleProducer).sendOneWay(anyString(), any());
        when(simpleProducer.sendWithTag(anyString(), anyString(), any())).thenReturn(mockSendResult());
        when(simpleProducer.sendPayment(anyString(), any(), anyString(), anyString())).thenReturn(mockSendResult());

        when(orderlyProducer.sendOrderly(anyString(), any(), anyString())).thenReturn(mockSendResult());
        when(delayProducer.sendBySeconds(anyString(), any(), anyLong())).thenReturn(mockSendResult());

        TransactionSendResult txResult = new TransactionSendResult();
        txResult.setLocalTransactionState(LocalTransactionState.COMMIT_MESSAGE);
        txResult.setTransactionId("MOCK-TX-" + System.nanoTime());
        when(transactionProducer.sendInTransaction(anyString(), any(), any())).thenReturn(txResult);

        when(batchProducer.sendBatch(anyString(), any())).thenReturn(mockSendResult());
        when(filterProducer.sendWithTag(anyString(), anyString(), any())).thenReturn(mockSendResult());
        when(filterProducer.sendWithSqlProperties(anyString(), any(), anyString(), anyBoolean())).thenReturn(mockSendResult());
        when(replyProducer.requestReply(anyString(), any()))
                .thenReturn(new ReplyEvent(200, "MOCK 处理成功", "MOCK-ORD", LocalDateTime.now()));
    }

    /** 统一访问接口并打印结果 */
    private void accessAndPrint(String url) throws Exception {
        MvcResult result = mockMvc.perform(post(url))
                .andExpect(status().isOk())
                .andDo(print())
                .andReturn();
        log.info("接口响应: {} -> {}", url, result.getResponse().getContentAsString());
    }

    @Test
    @DisplayName("健康检查 + A 层 5 个基础模型场景接口")
    void testLayerA() throws Exception {
        mockMvc.perform(get("/api/rocketmq/health"))
                .andExpect(status().isOk())
                .andDo(print());

        accessAndPrint("/api/rocketmq/p2p");
        accessAndPrint("/api/rocketmq/p2p?async=true");
        accessAndPrint("/api/rocketmq/fanout");
        accessAndPrint("/api/rocketmq/m2m?count=3");
        accessAndPrint("/api/rocketmq/ordered?key=order-key-123&count=3");
        accessAndPrint("/api/rocketmq/delay?seconds=2");
    }

    @Test
    @DisplayName("B 层 13 个 RocketMQ 特有机制场景接口")
    void testLayerB() throws Exception {
        accessAndPrint("/api/rocketmq/txn");
        accessAndPrint("/api/rocketmq/txn?fail=true");
        accessAndPrint("/api/rocketmq/filter/tag?tag=CREATED");
        accessAndPrint("/api/rocketmq/filter/sql?vip=true&amount=200.00");
        accessAndPrint("/api/rocketmq/global?count=3");
        accessAndPrint("/api/rocketmq/batch?count=5");
        accessAndPrint("/api/rocketmq/oneway");
        accessAndPrint("/api/rocketmq/reply");
        accessAndPrint("/api/rocketmq/retry");
        accessAndPrint("/api/rocketmq/retry?dlq=true");
        accessAndPrint("/api/rocketmq/redeliver?fail=true");
        accessAndPrint("/api/rocketmq/pull");
        accessAndPrint("/api/rocketmq/trace");
        accessAndPrint("/api/rocketmq/compress");
    }
}
