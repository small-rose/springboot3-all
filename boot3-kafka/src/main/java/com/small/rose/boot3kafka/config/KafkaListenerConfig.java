package com.small.rose.boot3rocketmq.config;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.function.BiConsumer;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ KafkaListenerConfig ] 监听器周边能力配置
 * @Function: 案例 14 Header 透传工具 Bean；便于在消费者内统一打印 traceId
 * @Version: v1.0
 */
@Configuration
public class KafkaListenerConfig {

    /**
     * 统一打印带 traceId 的消费日志，供 Header 透传案例使用。
     */
    @Bean
    public BiConsumer<String, ConsumerRecord<?, ?>> traceLogger() {
        return (tag, record) -> {
            String trace = record.headers().lastHeader(TopicConstants.HEADER_TRACE_ID) == null
                    ? "-" : new String(record.headers().lastHeader(TopicConstants.HEADER_TRACE_ID).value());
            System.out.printf("[%s] topic=%s key=%s traceId=%s body=%s%n",
                    tag, record.topic(), record.key(), trace, record.value());
        };
    }
}
