package com.vaibhavgaur.oms.events;

import java.util.UUID;

/** What the OMS sends to the exchange. CANCEL carries only the order id. */
public record OrderCommand(Type type, UUID orderId, String symbol, Side side, long qty, long limitPricePaise) {

	public enum Type {

		NEW, CANCEL

	}

	public static OrderCommand cancel(UUID orderId) {
		return new OrderCommand(Type.CANCEL, orderId, null, null, 0, 0);
	}

}
