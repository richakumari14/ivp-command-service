package com.bux.ivp;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class IvpCommandServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(IvpCommandServiceApplication.class, args);
    }
}
