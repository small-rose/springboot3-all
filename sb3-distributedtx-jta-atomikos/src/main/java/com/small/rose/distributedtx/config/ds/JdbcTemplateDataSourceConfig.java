package com.small.rose.distributedtx.config.ds;

import javax.sql.DataSource;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * @description: TODO 功能角色说明：
 * TODO 描述：
 * @author: 张小菜
 * @date: 2022/3/12 14:56
 * @version: v1.0
 */
@Configuration
public class JdbcTemplateDataSourceConfig {

    //JdbcTemplate主数据源 mysql 数据源
    @Primary
    @Bean( name = "m1JdbcTemplate" )
    public JdbcTemplate mysqlJdbcTemplate(@Qualifier( "m1DataSource" ) DataSource dataSource) {
        return new JdbcTemplate(dataSource);
    }

    //JdbcTemplate第二个 kingbase数据源
    @Bean( name = "m2JdbcTemplate" )
    public JdbcTemplate ds2JdbcTemplate(@Qualifier( "m2DataSource" ) DataSource dataSource) {
        return new JdbcTemplate(dataSource);
    }

}