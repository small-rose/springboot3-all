package com.small.rose.boot3pulsar.config;

import com.small.rose.boot3pulsar.dto.OrderEvent;
import java.time.Duration;
import org.apache.pulsar.client.api.Schema;
import org.springframework.boot.autoconfigure.pulsar.PulsarContainerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.pulsar.config.ConcurrentPulsarListenerContainerFactory;
import org.springframework.pulsar.core.DefaultSchemaResolver;
import org.springframework.pulsar.core.PulsarTemplateCustomizer;
import org.springframework.pulsar.core.SchemaResolver;


/**
 * @Project: springboot3-all
 * @Author: 张小菜
 * @Description: [ PulsarContainerConfig ] 说明： 无
 * @Function: 功能描述： PulsarContainerFactoryCustomizer（事务超时等） 容器工厂和事务模板配置
 * @Date: 2026/12/4 周五 14:39
 * @Version: v1.0

 * 容器与模板的事务配置。
 *
 * 说明：
 * 1) Spring Pulsar 2.0.x 中，事务总开关走 spring.pulsar.transaction.enabled，
 *    容器层没有 setTransactionEnabled 这种顶层方法（事务设置收在 PulsarContainerProperties.transactions() 里）。
 * 2) 模板事务超时通过 PulsarTemplateCustomizer 设置，官方推荐做法。
 * 3) 不存在 PulsarTransactionTemplate 这个类，本地事务统一用 PulsarTemplate.executeInTransaction。
 */
@Configuration
public class PulsarConfig {


    /**
     * 全局容器工厂定制器：关闭默认的事务支持，让特定监听器手动控制事务
     */
    /*
    @Bean
    public PulsarContainerFactoryCustomizer<ConcurrentPulsarListenerContainerFactory> containerCustomizer() {
        return factory -> {
            var props = factory.getContainerProperties();
            // 全局关闭事务，避免影响非事务监听器
            props.setTransactionEnabled(false);
        };
    }
    /**
     * 事务模板，供TransactionalProducerService使用 供事务性生产者/消费者使用
     */
    /*
    @Bean
    public PulsarTransactionTemplate pulsarTransactionTemplate(PulsarClient client) {
        return new PulsarTransactionTemplate(client,
                builder -> builder.withTransactionTimeout(Duration.ofSeconds(30)));
    }
    */



    /**
     * 【容器侧】设置监听器容器事务超时。
     *
     * 作用对象：ConcurrentPulsarListenerContainerFactory 的 PulsarContainerProperties.TransactionSettings
     * 生效场景：方案 A —— spring.pulsar.transaction.enabled=true 时，
     *          每个 @PulsarListener 方法在外层同步事务中执行，
     *          方法内 template.send() 自动登记进该事务，
     *          方法正常返回容器 commit、抛异常容器 rollback，
     *          该事务的超时由此处的 setTimeout 决定。
     *
     * 官方出处：事务参考文档“Transactional Receiving with @PulsarListener”章节示例。
     */
    @Bean
    public PulsarContainerFactoryCustomizer<ConcurrentPulsarListenerContainerFactory<?>> txContainerCustomizer() {
        return factory -> factory.getContainerProperties()
                .transactions()
                .setTimeout(Duration.ofSeconds(30));
    }

    /**
     * 【模板侧】设置 PulsarTemplate 自身事务属性超时。
     *
     * 作用对象：Spring Boot 自动配置的 PulsarTemplate 实例的 TransactionProperties
     * 生效场景：方案 B —— 代码中显式调用 template.executeInTransaction(callback)
     *          开启的“本地事务”（Pulsar 原生事务，不走 Spring TransactionManager），
     *          其超时由此处的 setTimeout 决定。
     *          另外，模板被外层同步事务纳管时，模板侧事务属性也读这里的配置。
     *
     * 官方出处：事务参考文档“Transactional Publishing with PulsarTemplate”章节示例。
     */
    @Bean
    public PulsarTemplateCustomizer<?> pulsarTemplateTxCustomizer() {
        return template -> template.transactions().setTimeout(Duration.ofSeconds(30));
    }



    /**
     * 注册 Schema 解析器，将 OrderEvent 类映射为 JSON Schema
     */
    @Bean
    public SchemaResolver.SchemaResolverCustomizer<DefaultSchemaResolver> schemaCustomizer() {
        return resolver -> resolver.addCustomSchemaMapping(OrderEvent.class, Schema.JSON(OrderEvent.class));
    }
}
