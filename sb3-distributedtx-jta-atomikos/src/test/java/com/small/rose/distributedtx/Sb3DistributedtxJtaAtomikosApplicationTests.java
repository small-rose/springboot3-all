package com.small.rose.distributedtx;

import lombok.extern.slf4j.Slf4j;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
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
 * @Description: [ Sb3DistributedtxJtaAtomikosApplicationTests ] MockMvc 接口验证
 * @Function: 通过 MockMvc 访问三个 REST 接口，打印请求/响应报文验证 JTA 提交与回滚
 * @Date: 2026/12/4 周五 16:53
 * @Version: v2.0
 *
 * 注意：测试类不加 @Transactional，否则会干扰 JTA 事务边界，回滚场景无法验证。
 * Atomikos 事务日志目录指向 target/test-txlogs，避免与正在运行的应用冲突。
 */
@Slf4j
@SpringBootTest
@AutoConfigureMockMvc
@TestPropertySource(properties = "spring.jta.atomikos.properties.log-base-dir=target/test-txlogs")
class Sb3DistributedtxJtaAtomikosApplicationTests {

    @Autowired
    private MockMvc mockMvc;

    @Test
    void contextLoads() {
    }

    @Test
    void testJtaTransactionViaMockMvc() throws Exception {
        System.out.println("========== 1. 初始记录 ==========");
        requestAndPrint(get("/api/tx/records"));

        System.out.println("========== 2. 正常提交 ==========");
        requestAndPrint(post("/api/tx/commit")
                .param("name", "mock-commit")
                .param("age", "20"));
        requestAndPrint(get("/api/tx/records"));

        System.out.println("========== 3. 异常回滚 ==========");
        requestAndPrint(post("/api/tx/rollback")
                .param("name", "mock-rollback")
                .param("age", "30"));
        requestAndPrint(get("/api/tx/records"));
    }

    private void requestAndPrint(MockHttpServletRequestBuilder builder) throws Exception {
        MvcResult result = mockMvc.perform(builder)
                .andExpect(status().isOk())
                .andDo(print())
                .andReturn();
        log.info("接口响应: {}", result.getResponse().getContentAsString());
    }
}
