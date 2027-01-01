package com.small.rose.boot3rocketmq.config;

import org.springframework.context.annotation.Configuration;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ KafkaErrorHandlerConfig ] 错误处理配置说明占位
 * @Function: 案例 10 的重试与死信采用监听器上的 @RetryableTopic 注解实现（声明式、可读性更好），
 *            因此本类不注册 Bean；保留文件用于集中说明策略，避免与注解配置冲突。
 *
 * 说明：
 *  - @RetryableTopic(attempts="4", backoff=@Backoff(delay=1000, multiplier=2),
 *      includeHeaders=true, dltTopicSuffix="-dlt") 自动生成 order-retry-retry-N 与 order-retry-dlt
 *  - 非重试类监听器使用 Boot 默认 DefaultErrorHandler（固定延迟 0，按需在 listener 上覆盖）
 * @Version: v1.0
 */
@Configuration
public class KafkaErrorHandlerConfig {
}
