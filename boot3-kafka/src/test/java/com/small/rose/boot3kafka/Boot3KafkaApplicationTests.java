package com.small.rose.boot3rocketmq;

import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultHandlers.print;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ Boot3KafkaApplicationTests ] Embedded Kafka + MockMvc 接口实测
 * @Function: 内嵌 Kafka Broker，不依赖外部 Kafka / docker-compose；访问各案例接口并打印完整报文
 * @Date: 2026/12/4 周五
 * @Version: v1.0
 *
 * 注意：
 *  - @EmbeddedKafka 提供真实 Broker，消息真实发送与消费（非 mock 消息）
 *  - 不执行 docker-compose.yml，端口由测试框架自动分配
 */
@Slf4j
@SpringBootTest
@AutoConfigureMockMvc
@EmbeddedKafka(
        partitions = 1,
        brokerProperties = {
                "transaction.state.log.replication.factor=1",
                "transaction.state.log.min.isr=1",
                "transaction.state.log.num.partitions=1",
                "auto.create.topics.enable=true",
                "offsets.topic.replication.factor=1"
        })
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}"
})
class Boot3KafkaApplicationTests {

    @Autowired
    private MockMvc mockMvc;

    @Test
    void contextLoads() {
    }

    /** A 层基础模型 + B 层部分机制 */
    @Test
    void testBasicCases() throws Exception {
        System.out.println("========== A 层：基础消息模型 ==========");
        requestAndPrint(get("/api/kafka/health"));
        requestAndPrint(post("/api/kafka/p2p").param("name", "mock-p2p"));
        requestAndPrint(post("/api/kafka/payment").param("orderId", "ORD-MOCK-001"));
        requestAndPrint(post("/api/kafka/fanout").param("name", "mock-fanout"));
        requestAndPrint(post("/api/kafka/m2m").param("count", "4"));
        requestAndPrint(post("/api/kafka/ordered").param("key", "KEY-MOCK").param("count", "3"));
        requestAndPrint(post("/api/kafka/delay").param("seconds", "2"));

        System.out.println("========== B 层：分区 / 批量 / 事务 / 幂等 ==========");
        requestAndPrint(post("/api/kafka/partition").param("partition", "2"));
        requestAndPrint(post("/api/kafka/batch").param("count", "5"));
        requestAndPrint(post("/api/kafka/txn/commit"));
        requestAndPrint(post("/api/kafka/txn/rollback"));
        requestAndPrint(post("/api/kafka/idempotent").param("key", "IDEM-MOCK"));

        Thread.sleep(2500);
    }

    /** B 层高级机制：重试 / 手动 ack / 回溯 / 请求响应 / Header */
    @Test
    void testAdvancedCases() throws Exception {
        System.out.println("========== B 层：重试 / ack / seek / reply / header ==========");
        requestAndPrint(post("/api/kafka/retry").param("status", "FAIL"));
        requestAndPrint(post("/api/kafka/manual"));
        requestAndPrint(post("/api/kafka/seek"));
        requestAndPrint(post("/api/kafka/reply"));
        requestAndPrint(post("/api/kafka/headers").param("traceId", "mock-trace-001"));

        Thread.sleep(2000);
    }

    private void requestAndPrint(MockHttpServletRequestBuilder builder) throws Exception {
        MvcResult result = mockMvc.perform(builder)
                .andExpect(status().isOk())
                .andDo(print())
                .andReturn();
        log.info("接口响应: {}", result.getResponse().getContentAsString());
    }
}
