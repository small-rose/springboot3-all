package com.small.rose.boot3rocketmq.consumer.trace;

import com.small.rose.boot3rocketmq.common.TopicConstants;
import com.small.rose.boot3rocketmq.dto.OrderEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ HeaderTraceConsumer ] 案例 14：Header 链路透传观察
 * @Function: 打印 traceId / source 自定义 Header，验证跨生产消费链路的上下文传递
 * @Version: v1.0
 */
@Component
public class HeaderTraceConsumer {

    @KafkaListener(topics = TopicConstants.ORDER_FANOUT, groupId = "group-header-trace")
    public void consume(ConsumerRecord<String, Object> record) {
        String traceId = record.headers().lastHeader(TopicConstants.HEADER_TRACE_ID) == null
                ? "-" : new String(record.headers().lastHeader(TopicConstants.HEADER_TRACE_ID).value());
        String source = record.headers().lastHeader(TopicConstants.HEADER_SOURCE) == null
                ? "-" : new String(record.headers().lastHeader(TopicConstants.HEADER_SOURCE).value());
        System.out.printf("[链路透传消费者] traceId=%s source=%s body=%s%n", traceId, source, record.value());
    }
}
