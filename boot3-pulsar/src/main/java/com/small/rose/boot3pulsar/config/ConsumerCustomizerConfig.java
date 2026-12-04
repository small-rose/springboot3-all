package com.small.rose.boot3pulsar.config;

import org.apache.pulsar.client.api.ConsumerBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.pulsar.core.ConsumerBuilderCustomizer;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ ConsumerCustomizerConfig ] 说明： 无
 * @Function: 功能描述：  共享的 ConsumerBuilderCustomizer Bean  ，可为所有消费者设置通用属性
 * @Date: 2026/12/4 周五 14:39
 * @Version: v1.0
 */
@Configuration
public class ConsumerCustomizerConfig {

    /**
     * 全局消费者定制器：设置接收队列大小为 1000，并启用重试
     */
    @Bean
    public ConsumerBuilderCustomizer<Object> globalConsumerCustomizer() {
        return new ConsumerBuilderCustomizer<>() {
            @Override
            public void customize(ConsumerBuilder<Object> builder) {
                // 接收队列大小，影响背压行为
                builder.receiverQueueSize(1000);
                // 启用重试（配合死信策略使用）  注意：只对 Shared / Key_Shared 订阅生效
                builder.enableRetry(true);
            }
        };
    }
}
