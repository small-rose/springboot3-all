package com.small.rose.boot3pulsar;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.pulsar.annotation.EnablePulsar;

@EnablePulsar
@SpringBootApplication
public class Boot3PulsarApplication {

    public static void main(String[] args){
        SpringApplication.run(Boot3PulsarApplication.class, args);
    }

}
