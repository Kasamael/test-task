package com.payments.gateway.api;

import java.util.UUID;

/** The webhook is stored and will be processed asynchronously. */
public record AcceptedResponse(UUID eventId, String correlationId, String status) {
}
