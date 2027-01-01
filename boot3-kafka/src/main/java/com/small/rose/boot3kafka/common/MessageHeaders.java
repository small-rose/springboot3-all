package com.small.rose.boot3rocketmq.common;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ MessageHeaders ] 消息头常量封装
 * @Function: 案例 14 链路透传使用，统一 traceId / source 的 Header 键
 * @Version: v1.0
 */
public final class MessageHeaders {

    public static final String TRACE_ID = TopicConstants.HEADER_TRACE_ID;
    public static final String SOURCE = TopicConstants.HEADER_SOURCE;

    private MessageHeaders() {
    }
}
