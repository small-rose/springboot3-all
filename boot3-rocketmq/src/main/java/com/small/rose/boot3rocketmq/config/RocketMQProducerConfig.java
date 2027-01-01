package com.small.rose.boot3rocketmq.config;

import jakarta.annotation.PostConstruct;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ RocketMQProducerConfig ] 生产者侧配置说明与启动自检
 * @Function: 功能：
 *            1. 启动日志打印生产端关键参数（nameServer / group / 超时 / 重试 / 压缩阈值）
 *            2. 集中说明发送语义配置的来源，便于排障
 * @Scenario: 场景：全部 18 个案例的生产端
 * @Solution: 方案：
 *            RocketMQTemplate 由 starter 的 RocketMQAutoConfiguration 自动注册（@ConditionalOnMissingBean），
 *            本类【不重复定义模板 Bean】，否则会覆盖自动配置且缺少 producer 初始化导致运行异常。
 *            所有发送参数在 application.yaml 的 rocketmq.producer.* 中配置，此处仅做启动自检打印。
 * @Important: 重要：
 *            1. 生产者 group 必须全局唯一，且不能与消费者 group 混用
 *            2. 事务消息专用 group（gid-order-txn-producer）由 TransactionProducer 单独指定
 *            3. compress-message-body-threshold=4096：超过 4KB 的消息体自动压缩
 * @Date: 2026/12/6 周日 14:20
 * @Version: v1.0
 */
@Slf4j
@Configuration
public class RocketMQProducerConfig {

    @Value("${rocketmq.name-server:127.0.0.1:9876}")
    private String nameServer;

    @Value("${rocketmq.producer.group:gid-order-producer}")
    private String producerGroup;

    @Value("${rocketmq.producer.send-message-timeout:5000}")
    private long sendTimeout;

    @Value("${rocketmq.producer.retry-times-when-send-failed:2}")
    private int retryTimes;

    @Value("${rocketmq.producer.compress-message-body-threshold:4096}")
    private int compressThreshold;

    /** 启动自检：把分散在 yaml 的配置集中打印，便于确认 Broker 连接目标 */
    @PostConstruct
    public void printProducerConfig() {
        log.info("[RocketMQ 生产者配置] nameServer={}, group={}, timeout={}ms, retry={}, compressThreshold={}B",
                nameServer, producerGroup, sendTimeout, retryTimes, compressThreshold);
    }
}
