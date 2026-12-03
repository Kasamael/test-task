package com.payments.notification;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/** Delivers merchant webhooks (arrows 2 and 4 of the TZ) with retry and a circuit breaker per merchant. */
@SpringBootApplication(scanBasePackages = {"com.payments.common", "com.payments.notification"})
@EnableScheduling
public class NotificationApplication {

    public static void main(String[] args) {
        SpringApplication.run(NotificationApplication.class, args);
    }
}
