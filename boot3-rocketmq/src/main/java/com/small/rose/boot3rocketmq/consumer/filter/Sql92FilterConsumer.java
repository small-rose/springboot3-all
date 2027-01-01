package com.small.rose.boot3rocketmq.consumer.filter;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.annotation.SelectorType;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ Sql92FilterConsumer ] SQL92 属性过滤消费者（场景 8）
 * @Function: 功能：按用户属性表达式过滤消息（金额、渠道、VIP 等级）
 * @Scenario: 场景 8（SQL92 过滤）：只消费大额 VIP 订单，例如 amount > 100 AND vip = true
 * @Solution: 方案：
 *            selectorType=SQL92 + selectorExpression 为 SQL92 语法：
 *            - 数值比较：amount > 100（用户属性需为 BigDecimal）
 *            - 字符串：channel = 'VIP'（注意单引号）
 *            - 逻辑运算：AND / OR / IN
 * @Important: 重要：
 *            1. Broker 必须开启 enablePropertyFilter=true（见 docker-compose.yml 的 broker.conf 片段）
 *            2. 未设置用户属性的消息不满足过滤条件，不会被消费
 *            3. SQL92 过滤比 Tag 更灵活但性能略低（需解析属性）
 * @Date: 2026/12/6 周日 15:55
 * @Version: v1.0
 */
@Slf4j
@Component
@RocketMQMessageListener(
        topic = TopicConstants.ORDER_FILTER_SQL,
        consumerGroup = TopicConstants.GID_FILTER_SQL,
        selectorType = SelectorType.SQL92,
        selectorExpression = "amount > 100 AND vip = true")
public class Sql92FilterConsumer implements RocketMQListener<OrderEvent> {

    @Override
    public void onMessage(OrderEvent event) {
        log.info("[SQL92 过滤消费者] 收到大额 VIP 订单: orderId={}, amount={}", event.orderId(), event.amount());
    }
}
