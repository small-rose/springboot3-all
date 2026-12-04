package com.small.rose.distributedtx.service;

import com.small.rose.distributedtx.mapper.m2.M2Mapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ M2Service ] 数据源 m2 的业务服务
 * @Function: 写入 T_M2、统计记录数
 * @Date: 2026/12/4 周五 16:27
 * @Version: v2.0
 */
@Slf4j
@Service
public class M2Service {

    @Autowired
    private M2Mapper m2Mapper;

    public void insert(String name, int age) {
        m2Mapper.insertM2(name, age);
        log.info("[m2] 写入 T_M2: name={}, age={}", name, age);
    }

    public int count() {
        return m2Mapper.countAll();
    }
}
