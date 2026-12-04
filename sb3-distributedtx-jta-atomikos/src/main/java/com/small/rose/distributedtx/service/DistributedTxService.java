package com.small.rose.distributedtx.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ DistributedTxService ] 跨库分布式事务案例
 * @Function: 提交 / 回滚两个场景，验证 Atomikos JTA 的原子性
 * @Date: 2026/12/4 周五 16:28
 * @Version: v2.0
 *
 * @Transactional 默认使用 Spring Boot 自动配置的 JtaTransactionManager，
 * 两个 XA 数据源的写操作由 Atomikos 统一协调，方法正常返回则一起提交，抛异常则一起回滚。
 */
@Slf4j
@Service
public class DistributedTxService {

    @Autowired
    private M1Service m1Service;

    @Autowired
    private M2Service m2Service;

    /**
     * 案例1：正常提交 —— 两个库都写入成功
     */
    @Transactional
    public void commitBoth(String name, int age) {
        m1Service.insert(name + "-m1", age);
        m2Service.insert(name + "-m2", age);
        log.info("[JTA] 两库写入完成，准备统一提交");
    }

    /**
     * 案例2：异常回滚 —— m1 和 m2 都写入后抛异常，两库应同时回滚
     */
    @Transactional
    public void rollbackBoth(String name, int age) {
        m1Service.insert(name + "-m1", age);
        m2Service.insert(name + "-m2", age);
        log.warn("[JTA] 故意抛异常，触发两库统一回滚");
        throw new IllegalStateException("模拟业务失败，验证跨库回滚");
    }

    /**
     * 查询两个库的记录数，用于验证提交/回滚结果
     */
    public String records() {
        return String.format("T_M1(m1库)=%d, T_M2(m2库)=%d", m1Service.count(), m2Service.count());
    }
}
