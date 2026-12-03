package com.payments.common.testsupport;

import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;

/**
 * One Postgres and one Kafka per test JVM, started once and shared by every integration test of a module
 * (Failsafe runs each module in its own JVM). Ryuk removes them when the JVM exits.
 */
public final class Containers {

    public static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine")
            .withDatabaseName("payments");

    // 3.8.x: with 3.9.0 the broker rejects the listeners Testcontainers configures (advertised 0.0.0.0).
    public static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.8.1");

    static {
        Startables.deepStart(POSTGRES, KAFKA).join();
    }

    private Containers() {
    }
}
