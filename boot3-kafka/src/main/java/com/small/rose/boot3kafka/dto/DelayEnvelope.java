package com.small.rose.boot3rocketmq.dto;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ DelayEnvelope ] 延迟消息信封
 * @Function: 案例 5 延迟投递：消息先进入 order-delay，携带到期时间与目标 Topic，由定时任务转发
 * @Version: v1.0
 *
 * @param id         消息唯一标识
 * @param targetTopic 到期后转发到的 Topic
 * @param messageKey 转发时使用的 key
 * @param payload    原始订单事件 JSON 字符串
 * @param deliverAt  预计投递时间（epoch millis）
 */
public record DelayEnvelope(
        String id,
        String targetTopic,
        String messageKey,
        String payload,
        long deliverAt) {
}
