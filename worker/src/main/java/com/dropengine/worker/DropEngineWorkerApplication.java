package com.dropengine.worker;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
@ConfigurationPropertiesScan
public class DropEngineWorkerApplication {

    public static void main(String[] args) {
        SpringApplication.run(DropEngineWorkerApplication.class, args);
    }
}
