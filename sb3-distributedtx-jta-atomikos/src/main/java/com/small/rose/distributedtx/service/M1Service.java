package com.small.rose.distributedtx.service;

import com.small.rose.distributedtx.mapper.m1.M1Mapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ M1Service ] 数据源 m1 的业务服务
 * @Function: 写入 T_M1、统计记录数
 * @Date: 2026/12/4 周五 16:27
 * @Version: v2.0
 */
@Slf4j
@Service
public class M1Service {

    @Autowired
    private M1Mapper m1Mapper;

    public void insert(String name, int age) {
        m1Mapper.insertM1(name, age);
        log.info("[m1] 写入 T_M1: name={}, age={}", name, age);
    }

    public int count() {
        return m1Mapper.countAll();
    }
}
