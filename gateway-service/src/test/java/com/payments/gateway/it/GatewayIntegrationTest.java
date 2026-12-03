package com.payments.gateway.it;

import com.payments.common.testsupport.Containers;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;

/** Real Postgres + Kafka (Testcontainers), the whole gateway context on a random port. */
// Boot switches metrics export off in tests by default; we assert on /actuator/prometheus.
@AutoConfigureObservability
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "app.outbox.interval-ms=100",
        "app.outbox.send-timeout-ms=2000",
        "app.outbox.backlog-check-ms=500"
})
abstract class GatewayIntegrationTest {

    @ServiceConnection
    static final PostgreSQLContainer<?> POSTGRES = Containers.POSTGRES;

    @ServiceConnection
    static final KafkaContainer KAFKA = Containers.KAFKA;
}
