package com.vaibhavgaur.oms.events;

public final class Topics {

	/** OMS to exchange: NEW and CANCEL commands, keyed by order id so they stay in order. */
	public static final String ORDER_COMMANDS = "orders.commands";

	/** Exchange to OMS: ACK, FILL, CANCELLED, REJECTED, keyed by order id. */
	public static final String EXCHANGE_EVENTS = "exchange.events";

	/** Exchange to everyone: last traded price per symbol. Not keyed by order; losing one is harmless. */
	public static final String MARKET_TICKS = "market.ticks";

	private Topics() {
	}

}
