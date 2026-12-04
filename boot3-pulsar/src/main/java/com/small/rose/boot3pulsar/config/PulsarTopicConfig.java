package com.small.rose.boot3pulsar.config;

import com.small.rose.boot3pulsar.common.TopicConstants;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ PulsarTopicConfig ] 说明： 无
 * @Function: 功能描述： # 启动时用 PulsarAdministration 建/扩分区 Topic
 *                     启动时自动创建Topic（生产环境应改为脚本，这里仅为演示方便）
 * @Date: 2026/12/4 周五 14:38
 * @Version: v1.0
 */
@Configuration
public class PulsarTopicConfig {

    private static final Logger log = LoggerFactory.getLogger(PulsarTopicConfig.class);

    @Bean
    CommandLineRunner ensureTopicsExist(PulsarAdmin admin) {
        return args -> {
            var topics = new String[]{
                    TopicConstants.ORDER_P2P,
                    TopicConstants.ORDER_FANOUT,
                    TopicConstants.ORDER_M2M,
                    TopicConstants.ORDER_DELAY,
                    TopicConstants.ORDER_TXN_IN,
                    TopicConstants.ORDER_TXN_OUT
            };
            for (String topic : topics) {
                try {
                    if (!admin.topics().getList("public/default").contains(topic)) {
                        admin.topics().createNonPartitionedTopic(topic);
                        log.info("Created non-partitioned topic: {}", topic);
                    }
                } catch (Exception e) {
                    log.warn("Could not create topic {}: {}", topic, e.getMessage());
                }
            }
            // 分区Topic单独处理
            String partitionedTopic = TopicConstants.ORDER_ORDERED;
            try {
                var partitions = admin.topics().getPartitionedTopicMetadata(partitionedTopic);
                if (partitions == null || partitions.partitions == 0) {
                    admin.topics().createPartitionedTopic(partitionedTopic, 12);
                    log.info("Created partitioned topic: {} with 12 partitions", partitionedTopic);
                }
            } catch (Exception e) {
                log.warn("Could not create partitioned topic {}: {}", partitionedTopic, e.getMessage());
            }
        };
    }
}
