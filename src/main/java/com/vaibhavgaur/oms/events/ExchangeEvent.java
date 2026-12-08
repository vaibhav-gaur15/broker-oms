package com.vaibhavgaur.oms.events;

import java.util.UUID;

/**
 * What the exchange reports back. {@code eventId} is unique per event and is what makes applying it
 * idempotent; Kafka may deliver the same event more than once.
 *
 * @param qty for FILL the filled quantity, for CANCELLED the quantity that was still open
 */
public record ExchangeEvent(String eventId, Type type, UUID orderId, long qty, long pricePaise, String reason) {

	public enum Type {

		ACK, FILL, CANCELLED, REJECTED

	}

}
