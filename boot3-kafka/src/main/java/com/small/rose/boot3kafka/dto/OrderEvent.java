package com.small.rose.boot3rocketmq.dto;

import java.time.LocalDateTime;
import java.util.UUID;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ OrderEvent ] 统一订单事件消息体（JSON）
 * @Function: Java 17 record，Jackson 原生支持；与 boot3-pulsar 语义保持一致
 * @Version: v1.0
 *
 * @param orderId     订单号
 * @param productName 商品名
 * @param amount      金额
 * @param status      状态
 * @param createdAt   创建时间
 */
public record OrderEvent(
        String orderId,
        String productName,
        String amount,
        String status,
        LocalDateTime createdAt) {

    public static OrderEvent of(String productName, String amount) {
        return new OrderEvent(
                UUID.randomUUID().toString().substring(0, 8),
                productName,
                amount,
                "CREATED",
                LocalDateTime.now());
    }
}
