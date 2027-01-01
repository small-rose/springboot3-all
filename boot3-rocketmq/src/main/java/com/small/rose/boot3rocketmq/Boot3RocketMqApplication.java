package com.small.rose.boot3rocketmq;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ Boot3RocketMqApplication ] 启动类：boot3-rocketmq 全场景案例入口
 * @Function: 启动 Spring Boot 应用；开启定时调度（供延迟消息 Pull 案例使用）
 * @Scenario: 场景：18 个 RocketMQ 案例（A 层基础模型 5 个 + B 层特有机制 13 个）由本类统一加载
 * @Solution: 方案：v4 remoting 协议直连 Broker，依赖 rocketmq-spring-boot-starter 2.3.3
 * @Important: 重要：@EnableScheduling 供 Pull 案例的定时拉取演示；如不需要可去掉
 * @Date: 2026/12/6 周日 14:00
 * @Version: v1.0
 */
@SpringBootApplication
@EnableScheduling
public class Boot3RocketMqApplication {

    public static void main(String[] args) {
        SpringApplication.run(Boot3RocketMqApplication.class, args);
    }
}
