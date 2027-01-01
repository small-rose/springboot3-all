package com.small.rose.boot3rocketmq.consumer.reply;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import com.small.rose.boot3rocketmq.dto.ReplyEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.SendTo;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ ReplyConsumer ] 案例 13：请求-响应服务端
 * @Function: @SendTo 无参数时按请求头的 REPLY_TOPIC 回写，correlationId 原样带回供客户端匹配
 * @Version: v1.0
 */
@Component
public class ReplyConsumer {

    @KafkaListener(topics = TopicConstants.ORDER_REPLY, groupId = TopicConstants.GROUP_REPLY + "-server")
    @SendTo
    public ReplyEvent reply(ConsumerRecord<String, Object> record,
                            @Header(name = KafkaHeaders.CORRELATION_ID, required = false) byte[] correlationId) {
        String id = correlationId == null ? "-" : new String(correlationId);
        System.out.println("[请求-响应服务端] 处理请求 orderId=" + record.key() + " correlationId=" + id);
        return new ReplyEvent(id, "200", "订单已受理: " + record.key());
    }
}
