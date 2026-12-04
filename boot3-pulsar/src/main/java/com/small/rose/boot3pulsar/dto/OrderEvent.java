package com.small.rose.boot3pulsar.dto;

import java.time.Instant;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ OrderEvent ] 说明： 无
 * @Function: 功能描述： 业务消息体（JSON Schema）
 *
 * @Date: 2026/12/3 周四 17:28
 * @Version: v1.0

 * 订单事件消息体（普通 POJO，不使用 record）
 */
public class OrderEvent {

    private String orderId ;
    private String userId ;
    private double amount ;
    private Instant timestamp ;

    // 无参构造器（Jackson 反序列化需要）
    public OrderEvent() {
    }

    public OrderEvent(String orderId, String userId, double amount, Instant timestamp) {
        this.orderId = orderId;
        this.userId = userId;
        this.amount = amount;
        this.timestamp = timestamp;
    }
    public String getOrderId(){
        return orderId;
    }

    public void setOrderId(String orderId){
        this.orderId = orderId;
    }

    public String getUserId(){
        return userId;
    }

    public void setUserId(String userId){
        this.userId = userId;
    }

    public double getAmount(){
        return amount;
    }

    public void setAmount(double amount){
        this.amount = amount;
    }

    public Instant getTimestamp(){
        return timestamp;
    }

    public void setTimestamp(Instant timestamp){
        this.timestamp = timestamp;
    }
    @Override
    public String toString() {
        return "OrderEvent{" +
                "orderId='" + orderId + '\'' +
                ", userId='" + userId + '\'' +
                ", amount=" + amount +
                ", timestamp=" + timestamp +
                '}';
    }
}
