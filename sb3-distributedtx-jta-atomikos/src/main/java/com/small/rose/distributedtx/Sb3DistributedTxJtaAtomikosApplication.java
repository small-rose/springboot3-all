package com.small.rose.distributedtx;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 *  jta + atomikos 分布式方案，适合非高并发、中小型项目
 */
@SpringBootApplication
public class Sb3DistributedTxJtaAtomikosApplication {

    public static void main(String[] args){
        SpringApplication.run(Sb3DistributedTxJtaAtomikosApplication.class, args);
    }

}
