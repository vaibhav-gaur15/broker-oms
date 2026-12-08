package com.vaibhavgaur.oms.order;

import com.vaibhavgaur.oms.events.Side;

import java.time.Instant;
import java.util.UUID;

public record Order(UUID id, long accountId, String symbol, Side side, OrderType type, long qty,
		long limitPricePaise, long blockedPaise, long filledQty, long filledValuePaise, OrderStatus status,
		String rejectReason, boolean cancelRequested, String requestHash, Instant createdAt) {

	public long remainingQty() {
		return qty - filledQty;
	}

	/** Volume-weighted average fill price, rounded down to the paisa; null before the first fill. */
	public Long avgFillPricePaise() {
		return filledQty == 0 ? null : filledValuePaise / filledQty;
	}

}
