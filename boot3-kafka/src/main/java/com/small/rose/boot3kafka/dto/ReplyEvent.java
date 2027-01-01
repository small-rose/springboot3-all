package com.small.rose.boot3rocketmq.dto;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ ReplyEvent ] 请求-响应案例的应答消息体
 * @Function: 案例 13 ReplyingKafkaTemplate，通过 correlationId 关联请求与应答
 * @Version: v1.0
 *
 * @param correlationId 关联 id（KafkaHeaders.CORRELATION_ID）
 * @param code          业务状态码
 * @param message       应答描述
 */
public record ReplyEvent(
        String correlationId,
        String code,
        String message) {
}
