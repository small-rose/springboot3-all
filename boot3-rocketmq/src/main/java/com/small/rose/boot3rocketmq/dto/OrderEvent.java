package com.small.rose.boot3rocketmq.dto;

import java.time.LocalDateTime;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ OrderEvent ] 订单事件：全模块统一主消息体（Java 17 record + JSON）
 * @Function: 功能：承载订单号、商品、金额、状态、创建时间
 * @Scenario: 场景：A 层全部 5 个案例 + B 层事务/顺序/批量/重试/死信等案例共用
 * @Solution: 方案：使用 record  immutable 结构，Jackson 2.21 原生支持 record 反序列化，无需额外配置
 * @Important: 重要：orderId 作为业务 key 与顺序路由 key，必须保证全局唯一或至少同业务实体内稳定
 * @Date: 2026/12/6 周日 14:10
 * @Version: v1.0
 *
 * @param orderId   订单号（业务主键 + 顺序路由 key）
 * @param product   商品名称
 * @param amount    金额（字符串，避免浮点精度问题在消息体产生歧义）
 * @param status    订单状态：CREATED / PAID / TIMEOUT
 * @param createdAt 事件创建时间
 */
public record OrderEvent(
        String orderId,
        String product,
        String amount,
        String status,
        LocalDateTime createdAt) {

    /** 便捷工厂：自动生成订单号与创建时间 */
    public static OrderEvent of(String product, String amount, String status) {
        return new OrderEvent(
                "ORD-" + java.util.UUID.randomUUID().toString().substring(0, 8).toUpperCase(),
                product, amount, status, LocalDateTime.now());
    }
}
