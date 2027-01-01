package com.small.rose.boot3rocketmq.config;

import jakarta.annotation.PostConstruct;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ RocketMQConsumerConfig ] 消费者侧配置说明与启动自检
 * @Function: 功能：打印消费端公共参数（ACL 开关、Trace 开关），集中说明消费模型配置来源
 * @Scenario: 场景：全部 @RocketMQMessageListener 监听器
 * @Solution: 方案：
 *            消费模型（CLUSTERING / BROADCASTING）、消费模式（CONCURRENTLY / ORDERLY）、
 *            Tag/SQL92 过滤、重试次数、Trace 等均在监听器注解上按场景声明（见各 Consumer 类）；
 *            公共配置（accessKey / secretKey / traceTopic）在 application.yaml。
 * @Important: 重要：
 *            1. 广播模型（BROADCASTING）下消费进度保存在客户端本地，Broker 不维护 offset
 *            2. 顺序消费（ORDERLY）会锁定 MessageQueue，吞吐低于并发消费，非必要不使用
 *            3. ACL 未开启时 accessKey / secretKey 必须留空，否则 Broker 鉴权失败
 * @Date: 2026/12/6 周日 14:22
 * @Version: v1.0
 */
@Slf4j
@Configuration
public class RocketMQConsumerConfig {

    @Value("${rocketmq.consumer.access-key:}")
    private String accessKey;

    @Value("${rocketmq.consumer.customized-trace-topic:}")
    private String traceTopic;

    /** 启动自检：打印消费端公共配置状态（不打印密钥明文） */
    @PostConstruct
    public void printConsumerConfig() {
        log.info("[RocketMQ 消费者配置] ACL={}, msgTrace={}",
                (accessKey == null || accessKey.isBlank()) ? "关闭" : "开启",
                (traceTopic == null || traceTopic.isBlank()) ? "默认" : traceTopic);
    }
}
