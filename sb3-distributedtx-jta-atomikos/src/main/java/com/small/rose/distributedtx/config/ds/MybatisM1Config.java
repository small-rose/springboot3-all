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
 * @Description: [ MybatisM1Config ] 数据源 m1 的 MyBatis 配置
 * @Function: 扫描 mapper.m1 接口 + mapper/m1/*.xml，绑定到 m1DataSource
 * @Date: 2026/12/4 周五 16:25
 * @Version: v2.0
 *
 * 注意：不要在这里注册 DataSourceTransactionManager，否则会覆盖 JTA 事务管理器。
 * 事务统一交给 Atomikos 提供的 JtaTransactionManager（Spring Boot 自动配置）。
 */
@Configuration
@MapperScan(basePackages = "com.small.rose.distributedtx.mapper.m1", sqlSessionTemplateRef = "m1SqlSessionTemplate")
public class MybatisM1Config {

    @Bean("m1SqlSessionFactory")
    public SqlSessionFactory m1SqlSessionFactory(@Qualifier("m1DataSource") DataSource dataSource) throws Exception {
        SqlSessionFactoryBean factory = new SqlSessionFactoryBean();
        factory.setDataSource(dataSource);
        factory.setMapperLocations(new PathMatchingResourcePatternResolver()
                .getResources("classpath*:mapper/m1/*.xml"));
        return factory.getObject();
    }

    @Bean(name = "m1SqlSessionTemplate")
    public SqlSessionTemplate m1SqlSessionTemplate(@Qualifier("m1SqlSessionFactory") SqlSessionFactory sqlSessionFactory) {
        return new SqlSessionTemplate(sqlSessionFactory);
    }
}
