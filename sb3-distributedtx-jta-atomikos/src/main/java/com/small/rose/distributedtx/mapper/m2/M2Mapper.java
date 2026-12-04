package com.small.rose.distributedtx.mapper.m2;

import org.apache.ibatis.annotations.Param;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ M2Mapper ] 数据源 m2 的 Mapper 接口
 * @Function: 写入 T_M2、统计记录数
 * @Date: 2026/12/4 周五 16:26
 * @Version: v2.0
 */
public interface M2Mapper {

    void insertM2(@Param("name") String name, @Param("age") int age);

    int countAll();
}
