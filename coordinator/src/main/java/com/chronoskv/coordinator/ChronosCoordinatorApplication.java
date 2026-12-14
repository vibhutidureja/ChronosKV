package com.chronoskv.coordinator;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.EnableScheduling;

import com.chronoskv.coordinator.config.ClusterProperties;

@SpringBootApplication
@EnableScheduling
@EnableConfigurationProperties(ClusterProperties.class)
public class ChronosCoordinatorApplication {

    public static void main(String[] args) {
        SpringApplication.run(ChronosCoordinatorApplication.class, args);
    }
}
