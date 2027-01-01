package com.small.rose.boot3rocketmq.dto;

import java.time.LocalDateTime;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ ReplyEvent ] 请求-响应应答消息体（场景 12）
 * @Function: 功能：承载应答码、应答说明、处理结果、应答时间
 * @Scenario: 场景 12（请求-响应）：生产者 sendAndReceive 发请求，应答端消费后回写本对象
 * @Solution: 方案：RocketMQ 的 request-reply 由客户端自动创建 reply-topic 并用 correlationId 关联；
 *            本对象作为应答 JSON 载荷，sendAndReceive 的 TypeReference 指定反序列化目标
 * @Important: 重要：request-reply 要求 Broker 开启 reply 支持（4.9+ / 5.x 默认支持）
 * @Date: 2026/12/6 周日 14:16
 * @Version: v1.0
 *
 * @param code      应答码：200 成功 / 500 失败
 * @param message   应答说明
 * @param orderId   关联订单号（便于核对请求-应答配对）
 * @param replyTime 应答时间
 */
public record ReplyEvent(
        int code,
        String message,
        String orderId,
        LocalDateTime replyTime) {

    public static ReplyEvent ok(String orderId) {
        return new ReplyEvent(200, "处理成功", orderId, LocalDateTime.now());
    }
}
