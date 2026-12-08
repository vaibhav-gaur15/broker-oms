package com.vaibhavgaur.oms.order;

import com.vaibhavgaur.oms.events.Side;

import java.time.Instant;
import java.util.UUID;

/** The public shape of an order. Internal fields (request hash, blocked amount) stay out. */
public record OrderView(UUID id, long accountId, String symbol, Side side, OrderType type, long qty,
		long limitPricePaise, long filledQty, Long avgFillPricePaise, OrderStatus status, String rejectReason,
		boolean cancelRequested, Instant createdAt) {

	static OrderView of(Order o) {
		return new OrderView(o.id(), o.accountId(), o.symbol(), o.side(), o.type(), o.qty(), o.limitPricePaise(),
				o.filledQty(), o.avgFillPricePaise(), o.status(), o.rejectReason(), o.cancelRequested(),
				o.createdAt());
	}

}
