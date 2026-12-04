package com.small.rose.distributedtx.controller;

import com.small.rose.distributedtx.service.DistributedTxService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ DsTestController ] JTA 跨库事务案例的 REST 入口
 * @Function: 提交 / 回滚 / 查询三个验证接口
 * @Date: 2026/12/4 周五 16:28
 * @Version: v2.0
 */
@RestController
public class DsTestController {

    @Autowired
    private DistributedTxService distributedTxService;

    /**
     * 案例1：正常提交，预期两个库各多一条记录
     */
    @PostMapping("/api/tx/commit")
    public String commit(@RequestParam(defaultValue = "tx-ok") String name,
            @RequestParam(defaultValue = "20") int age) {
        distributedTxService.commitBoth(name, age);
        return "OK: 两库写入完成并统一提交，可用 /api/tx/records 查看";
    }

    /**
     * 案例2：故意抛异常，预期两个库都没有新增记录
     */
    @PostMapping("/api/tx/rollback")
    public String rollback(@RequestParam(defaultValue = "tx-rollback") String name,
            @RequestParam(defaultValue = "30") int age) {
        try {
            distributedTxService.rollbackBoth(name, age);
            return "UNEXPECTED: 事务没有回滚，请检查 JTA 配置";
        } catch (IllegalStateException e) {
            return "OK: 已按预期跨库回滚（" + e.getMessage() + "），可用 /api/tx/records 查看";
        }
    }

    /**
     * 查询两库当前记录数，验证提交/回滚结果
     */
    @GetMapping("/api/tx/records")
    public String records() {
        return distributedTxService.records();
    }

    /**
     * 保留原有兼容接口
     */
    @RequestMapping("/ds1")
    public String ds1(String name, int age) {
        return "ok";
    }
}
