package com.small.rose.distributedtx.config.properties;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ Ds1Properties ] 说明： 无
 * @Function: 功能描述： 无
 * @Date: 2026/11/20 周五 15:16
 * @Version: v1.0
 */
@Configuration
@ConfigurationProperties( prefix = "spring.datasource.druid.master2" )
public class Ds2Properties {

    private String driverClassName ;
    private String url ;
    private String username ;
    private String password ;

    public String getDriverClassName(){
        return driverClassName;
    }

    public void setDriverClassName(String driverClassName){
        this.driverClassName = driverClassName;
    }

    public String getUrl(){
        return url;
    }

    public void setUrl(String url){
        this.url = url;
    }

    public String getUsername(){
        return username;
    }

    public void setUsername(String username){
        this.username = username;
    }

    public String getPassword(){
        return password;
    }

    public void setPassword(String password){
        this.password = password;
    }
}
