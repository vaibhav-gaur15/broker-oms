package com.vaibhavgaur.oms.events;

import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

public final class Topics {

	/** OMS to exchange: NEW and CANCEL commands, keyed by order id so they stay in order. */
	public static final String ORDER_COMMANDS = "orders.commands";

	/** Exchange to OMS: ACK, FILL, CANCELLED, REJECTED, keyed by order id. */
	public static final String EXCHANGE_EVENTS = "exchange.events";

	/** Exchange to everyone: last traded price per symbol. Not keyed by order; losing one is harmless. */
	public static final String MARKET_TICKS = "market.ticks";

	/** Partitions bound how many consumers can apply events in parallel; keys keep one order's events in order. */
	public static final int PARTITIONS = 6;

	/**
	 * Every topic with its partition count. Both the OMS and the exchange register these at startup, so
	 * whichever starts first creates them correctly. If a consumer could subscribe first and have the broker
	 * auto-create a 1-partition topic, a later increase to 6 goes unseen by that consumer until its metadata
	 * refreshes (5 minutes by default), and the messages on the new partitions wait unread.
	 */
	public static KafkaAdmin.NewTopics declarations() {
		return new KafkaAdmin.NewTopics(TopicBuilder.name(ORDER_COMMANDS).partitions(PARTITIONS).build(),
				TopicBuilder.name(EXCHANGE_EVENTS).partitions(PARTITIONS).build(),
				TopicBuilder.name(EXCHANGE_EVENTS + "-dlt").partitions(PARTITIONS).build(),
				TopicBuilder.name(MARKET_TICKS).partitions(1).build());
	}

	private Topics() {
	}

}
