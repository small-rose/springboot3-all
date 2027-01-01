package com.small.rose.boot3rocketmq.config;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ KafkaTopicConfig ] Topic 自动补建（NewTopic Bean）
 * @Function: 便于本地/测试环境一键运行；生产环境建议关闭，改由 init-topics.sh 或运维流程管理
 * @Version: v1.0
 */
@Configuration
public class KafkaTopicConfig {

    private NewTopic topic(String name, int partitions) {
        return TopicBuilder.name(name)
                .partitions(partitions)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic topicP2p() {
        return topic(TopicConstants.ORDER_P2P, 1);
    }

    @Bean
    public NewTopic topicFanout() {
        return topic(TopicConstants.ORDER_FANOUT, 1);
    }

    @Bean
    public NewTopic topicM2m() {
        return topic(TopicConstants.ORDER_M2M, 6);
    }

    @Bean
    public NewTopic topicOrdered() {
        return topic(TopicConstants.ORDER_ORDERED, 12);
    }

    @Bean
    public NewTopic topicDelay() {
        return topic(TopicConstants.ORDER_DELAY, 1);
    }

    @Bean
    public NewTopic topicDelayTarget() {
        return topic(TopicConstants.ORDER_DELAY_TARGET, 1);
    }

    @Bean
    public NewTopic topicPartition() {
        return topic(TopicConstants.ORDER_PARTITION, 4);
    }

    @Bean
    public NewTopic topicBatch() {
        return topic(TopicConstants.ORDER_BATCH, 2);
    }

    @Bean
    public NewTopic topicTxnIn() {
        return topic(TopicConstants.ORDER_TXN_IN, 1);
    }

    @Bean
    public NewTopic topicTxnOut() {
        return topic(TopicConstants.ORDER_TXN_OUT, 1);
    }

    @Bean
    public NewTopic topicIdempotent() {
        return topic(TopicConstants.ORDER_IDEMPOTENT, 1);
    }

    @Bean
    public NewTopic topicRetry() {
        return topic(TopicConstants.ORDER_RETRY, 1);
    }

    @Bean
    public NewTopic topicManual() {
        return topic(TopicConstants.ORDER_MANUAL, 1);
    }

    @Bean
    public NewTopic topicSeek() {
        return topic(TopicConstants.ORDER_SEEK, 1);
    }

    @Bean
    public NewTopic topicReply() {
        return topic(TopicConstants.ORDER_REPLY, 1);
    }

    @Bean
    public NewTopic topicReplyTarget() {
        return topic(TopicConstants.ORDER_REPLY_TARGET, 1);
    }
}
