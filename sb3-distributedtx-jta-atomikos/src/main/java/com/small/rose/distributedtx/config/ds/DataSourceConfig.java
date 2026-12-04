package com.small.rose.distributedtx.config.ds;

import com.atomikos.jdbc.AtomikosDataSourceBean;
import java.util.Properties;
import javax.sql.DataSource;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.jdbc.DataSourceProperties;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ DataSourceConfig ] 双 XA 数据源配置
 * @Function: 用 AtomikosDataSourceBean 包装 MysqlXADataSource，使两个数据源都纳入 JTA 事务
 * @Date: 2026/12/4 周五 16:25
 * @Version: v2.0
 *
 * 说明：普通 Hikari/Druid 连接不参与 XA，必须换成 AtomikosDataSourceBean。
 * uniqueResourceName 全局唯一，是 Atomikos 恢复日志区分资源的标识。
 */
@Configuration
public class DataSourceConfig {

    @Primary
    @Bean(name = "m1DataSourceProperties")
    @ConfigurationProperties(prefix = "spring.datasource.druid.master1")
    public DataSourceProperties m1DataSourceProperties() {
        return new DataSourceProperties();
    }

    @Bean(name = "m2DataSourceProperties")
    @ConfigurationProperties(prefix = "spring.datasource.druid.master2")
    public DataSourceProperties m2DataSourceProperties() {
        return new DataSourceProperties();
    }

    @Primary
    @Bean(name = "m1DataSource")
    public DataSource m1DataSource(@Qualifier("m1DataSourceProperties") DataSourceProperties props) {
        return buildXaDataSource(props, "m1DataSource");
    }

    @Bean(name = "m2DataSource")
    public DataSource m2DataSource(@Qualifier("m2DataSourceProperties") DataSourceProperties props) {
        return buildXaDataSource(props, "m2DataSource");
    }

    private AtomikosDataSourceBean buildXaDataSource(DataSourceProperties props, String uniqueName) {
        AtomikosDataSourceBean ds = new AtomikosDataSourceBean();
        ds.setUniqueResourceName(uniqueName);
        ds.setXaDataSourceClassName("com.mysql.cj.jdbc.MysqlXADataSource");
        Properties xa = new Properties();
        xa.setProperty("url", props.getUrl());
        xa.setProperty("user", props.getUsername());
        xa.setProperty("password", props.getPassword());
        ds.setXaProperties(xa);
        ds.setPoolSize(5);
        ds.setBorrowConnectionTimeout(60);
        return ds;
    }
}
