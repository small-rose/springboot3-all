package com.small.rose.boot3rocketmq.config;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.support.serializer.JsonDeserializer;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ KafkaConsumerConfig ] 多监听器容器工厂配置
 * @Function: 为不同案例提供独立的 ack 模式 / 批量监听 / 事务 / 重平衡监听工厂
 * @Version: v1.0
 */
@Configuration
public class KafkaConsumerConfig {

    @Bean
    public ConsumerFactory<String, Object> consumerFactory(KafkaProperties properties) {
        Map<String, Object> props = new HashMap<>(properties.buildConsumerProperties());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "com.small.rose.boot3rocketmq.dto");
        props.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, true);
        return new DefaultKafkaConsumerFactory<>(props);
    }

    /**
     * 默认工厂：批量 ack + RecordInterceptor 链路埋点（案例 16）
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> kafkaListenerContainerFactory(
            ConsumerFactory<String, Object> consumerFactory,
            @Qualifier("kafkaTemplate") KafkaTemplate<String, Object> kafkaTemplate) {
        ConcurrentKafkaListenerContainerFactory<String, Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setReplyTemplate(kafkaTemplate);   // 案例 13 @SendTo 需要
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.BATCH);
        factory.setRecordInterceptor((record, consumer) -> {
            String trace = record.headers().lastHeader("traceId") == null
                    ? "-" : new String(record.headers().lastHeader("traceId").value());
            System.out.printf("[拦截器] topic=%s partition=%d offset=%d traceId=%s%n",
                    record.topic(), record.partition(), record.offset(), trace);
            return record;
        });
        return factory;
    }

    /**
     * 案例 11：手动立即提交，监听器方法注入 Acknowledgment
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> manualAckKafkaListenerContainerFactory(
            ConsumerFactory<String, Object> consumerFactory) {
        ConcurrentKafkaListenerContainerFactory<String, Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        return factory;
    }

    /**
     * 案例 7：批量监听，一次回调接收 List<ConsumerRecord>
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> batchKafkaListenerContainerFactory(
            ConsumerFactory<String, Object> consumerFactory) {
        ConcurrentKafkaListenerContainerFactory<String, Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setBatchListener(true);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.BATCH);
        return factory;
    }

    /**
     * 案例 3/15：竞争消费 + 重平衡监听，分区分配变化直接打印
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> rebalanceKafkaListenerContainerFactory(
            ConsumerFactory<String, Object> consumerFactory) {
        ConcurrentKafkaListenerContainerFactory<String, Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        ConsumerRebalanceListener listener = new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                System.out.println("[重平衡] 撤销分区: " + partitions);
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                System.out.println("[重平衡] 分配分区: " + partitions);
            }
        };
        factory.getContainerProperties().setConsumerRebalanceListener(listener);
        return factory;
    }

    /** 案例 13：请求-响应的应答监听容器 */
    @Bean
    public ConcurrentMessageListenerContainer<String, Object> repliesContainer(
            ConsumerFactory<String, Object> consumerFactory) {
        ContainerProperties props = new ContainerProperties(TopicConstants.ORDER_REPLY_TARGET);
        props.setGroupId(TopicConstants.GROUP_REPLY);
        ConcurrentMessageListenerContainer<String, Object> container =
                new ConcurrentMessageListenerContainer<>(consumerFactory, props);
        container.setAutoStartup(true);
        return container;
    }
}
