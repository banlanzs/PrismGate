package com.banlan.prismgate;

import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@MapperScan("com.banlan.prismgate.infra.mapper")
@EnableScheduling
public class PrismGateApplication {

    public static void main(String[] args) {
        SpringApplication.run(PrismGateApplication.class, args);
    }

}
