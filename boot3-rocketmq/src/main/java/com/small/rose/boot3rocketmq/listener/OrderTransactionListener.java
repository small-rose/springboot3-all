package com.small.rose.boot3rocketmq.listener;

import com.small.rose.boot3rocketmq.dto.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQTransactionListener;
import org.apache.rocketmq.spring.core.RocketMQLocalTransactionListener;
import org.apache.rocketmq.spring.core.RocketMQLocalTransactionState;
import org.springframework.messaging.Message;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ OrderTransactionListener ] 事务监听器：本地事务执行 + 回查（场景 6）
 * @Function: 功能：
 *            executeLocalTransaction：半消息发送成功后执行本地事务，返回 COMMIT / ROLLBACK / UNKNOWN
 *            checkLocalTransaction：Broker 对 UNKNOWN 状态定时回查，查询本地事务结果
 * @Scenario: 场景 6（事务半消息 + 回查）：订单创建与消息投递的原子性保证
 * @Solution: 方案：
 *            用 @RocketMQTransactionListener(rocketMQTemplateBeanName="transactionProducerTemplate")
 *            绑定到事务专用模板，确保事务 group 唯一。
 *            本地事务状态用内存 ConcurrentHashMap 模拟（key=orderId, value=状态），
 *            生产环境必须换成 DB 事务表（README C 层给出详细实现步骤）。
 * @Important: 重要：
 *            1. executeLocalTransaction 的 arg 是 sendMessageInTransaction 传入的第三个参数
 *            2. checkLocalTransaction 只能从消息体/KEYS 取业务标识（拿不到 arg），
 *               因此本地事务状态必须持久化，本例从消息 payload 的 orderId 反查
 *            3. 回查间隔由 Broker 的 transactionCheckInterval 配置（默认 60s）
 *            4. UNKNOWN 状态会一直回查直到超时（默认事务超时 60s 后回滚）
 * @Date: 2026/12/6 周日 15:25
 * @Version: v1.0
 */
@Slf4j
@RocketMQTransactionListener(rocketMQTemplateBeanName = "transactionProducerTemplate")
public class OrderTransactionListener implements RocketMQLocalTransactionListener {

    /**
     * 本地事务状态表（内存模拟）。
     * key = orderId，value = true 表示本地事务成功（COMMIT）/ false 表示失败（ROLLBACK）。
     *
     * 【重要】这是教学简化：生产环境必须用数据库事务表 + 本地事务同库提交，
     * 否则应用重启后状态丢失，回查会误判。详见 README 第九节案例 19。
     */
    private final Map<String, Boolean> localTxState = new ConcurrentHashMap<>();

    /** 执行本地事务：演示用 orderId 后缀决定是否成功（-fail 结尾模拟失败） */
    @Override
    public RocketMQLocalTransactionState executeLocalTransaction(Message message, Object arg) {
        OrderEvent event = (OrderEvent) message.getPayload();
        String orderId = event.orderId();
        boolean success = !orderId.endsWith("-fail");
        localTxState.put(orderId, success);
        log.info("[事务监听器] 执行本地事务: orderId={}, 结果={}", orderId, success ? "成功→COMMIT" : "失败→ROLLBACK");
        return success ? RocketMQLocalTransactionState.COMMIT : RocketMQLocalTransactionState.ROLLBACK;
    }

    /** Broker 回查：查询本地事务状态（从消息体取 orderId） */
    @Override
    public RocketMQLocalTransactionState checkLocalTransaction(Message message) {
        OrderEvent event = (OrderEvent) message.getPayload();
        String orderId = event.orderId();
        Boolean state = localTxState.get(orderId);
        log.info("[事务监听器] 收到回查: orderId={}, 本地状态={}", orderId, state);
        if (state == null) {
            // 状态未知：返回 UNKNOWN 让 Broker 下次继续回查（生产环境应记录回查次数并设置上限）
            return RocketMQLocalTransactionState.UNKNOWN;
        }
        return state ? RocketMQLocalTransactionState.COMMIT : RocketMQLocalTransactionState.ROLLBACK;
    }
}
