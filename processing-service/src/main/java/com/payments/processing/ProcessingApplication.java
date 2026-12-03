package com.payments.processing;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/** Issues cards for payment requests, matches bank notifications to them, expires stale ones. Runs as N replicas. */
@SpringBootApplication(scanBasePackages = {"com.payments.common", "com.payments.processing"})
@EnableScheduling
public class ProcessingApplication {

    public static void main(String[] args) {
        SpringApplication.run(ProcessingApplication.class, args);
    }
}
