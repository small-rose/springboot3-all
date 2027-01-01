package com.small.rose.boot3rocketmq;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ Boot3KafkaApplication ] Spring Boot 3 + Spring Kafka 案例启动入口
 * @Function: 启动应用；@EnableScheduling 支撑延迟消息的定时转发调度器
 * @Version: v1.0
 */
@EnableScheduling
@SpringBootApplication
public class Boot3KafkaApplication {

    public static void main(String[] args) {
        SpringApplication.run(Boot3KafkaApplication.class, args);
    }
}
