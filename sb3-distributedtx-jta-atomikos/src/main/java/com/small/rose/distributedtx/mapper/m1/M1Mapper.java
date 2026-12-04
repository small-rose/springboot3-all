package com.small.rose.distributedtx.mapper.m1;

import org.apache.ibatis.annotations.Param;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ M1Mapper ] 数据源 m1 的 Mapper 接口
 * @Function: 写入 T_M1、统计记录数
 * @Date: 2026/12/4 周五 16:26
 * @Version: v2.0
 */
public interface M1Mapper {

    void insertM1(@Param("name") String name, @Param("age") int age);

    int countAll();
}
