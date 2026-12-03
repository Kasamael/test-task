package com.payments.gateway;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/** Entry point for merchant and bank webhooks: store the event, hand it to Kafka through the outbox. */
@SpringBootApplication(scanBasePackages = {"com.payments.common", "com.payments.gateway"})
@EnableScheduling
public class GatewayApplication {

    public static void main(String[] args) {
        SpringApplication.run(GatewayApplication.class, args);
    }
}
