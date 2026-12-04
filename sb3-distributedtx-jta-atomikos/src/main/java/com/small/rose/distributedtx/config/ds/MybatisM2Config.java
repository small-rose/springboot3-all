package com.small.rose.distributedtx.config.ds;

import javax.sql.DataSource;
import org.apache.ibatis.session.SqlSessionFactory;
import org.mybatis.spring.SqlSessionFactoryBean;
import org.mybatis.spring.SqlSessionTemplate;
import org.mybatis.spring.annotation.MapperScan;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.support.PathMatchingResourcePatternResolver;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ MybatisM2Config ] 数据源 m2 的 MyBatis 配置
 * @Function: 扫描 mapper.m2 接口 + mapper/m2/*.xml，绑定到 m2DataSource
 * @Date: 2026/12/4 周五 16:25
 * @Version: v2.0
 */
@Configuration
@MapperScan(basePackages = "com.small.rose.distributedtx.mapper.m2", sqlSessionTemplateRef = "m2SqlSessionTemplate")
public class MybatisM2Config {

    @Bean("m2SqlSessionFactory")
    public SqlSessionFactory m2SqlSessionFactory(@Qualifier("m2DataSource") DataSource dataSource) throws Exception {
        SqlSessionFactoryBean factory = new SqlSessionFactoryBean();
        factory.setDataSource(dataSource);
        factory.setMapperLocations(new PathMatchingResourcePatternResolver()
                .getResources("classpath*:mapper/m2/*.xml"));
        return factory.getObject();
    }

    @Bean(name = "m2SqlSessionTemplate")
    public SqlSessionTemplate m2SqlSessionTemplate(@Qualifier("m2SqlSessionFactory") SqlSessionFactory sqlSessionFactory) {
        return new SqlSessionTemplate(sqlSessionFactory);
    }
}
