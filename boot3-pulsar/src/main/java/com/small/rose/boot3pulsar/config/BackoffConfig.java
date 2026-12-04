package com.small.rose.boot3pulsar.config;

import com.small.rose.boot3pulsar.common.TopicConstants;
import org.apache.pulsar.client.api.DeadLetterPolicy;
import org.apache.pulsar.client.api.RedeliveryBackoff;
import org.apache.pulsar.client.impl.MultiplierRedeliveryBackoff;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ BackoffConfig ] 说明： 无
 * @Function: 功能描述：  # ack/nack RedeliveryBackoff Bean  重试退避和死信策略配置
 * @Date: 2026/12/4 周五 14:39
 * @Version: v1.0
 */
@Configuration
public class BackoffConfig {

    /**
     * 负确认（nack）重试退避策略：初始 1 秒，最大 30 秒，每次翻倍
     */
    @Bean
    public RedeliveryBackoff nackBackoff() {
        return MultiplierRedeliveryBackoff.builder()
                .minDelayMs(1000)
                .maxDelayMs(30_000)
                .multiplier(2)
                .build();
    }

    /**
     * 死信策略：最多重试 3 次，之后进入死信队列
     */
    @Bean
    public DeadLetterPolicy orderDlqPolicy() {
        return DeadLetterPolicy.builder()
                .maxRedeliverCount(3)
                .deadLetterTopic(TopicConstants.ORDER_DEAD_QUEEN)
                .initialSubscriptionName("dlq-common-sub")
                .build();
    }
}
