package com.vaibhavgaur.oms.order;

import com.vaibhavgaur.oms.account.Ledger;
import com.vaibhavgaur.oms.events.ExchangeEvent;
import com.vaibhavgaur.oms.events.Side;
import com.vaibhavgaur.oms.events.Topics;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

import java.time.Duration;
import java.time.Instant;

/**
 * Applies exchange events to orders, cash and holdings, exactly once.
 *
 * <p>Kafka delivers at least once, and the exchange may itself send an event twice. The event id is
 * inserted into processed_events in the same transaction as its effects, so a second delivery finds the
 * id there and changes nothing. The Kafka offset is committed after the transaction; a crash between the
 * two only causes a redelivery, which is then skipped.
 */
@Component
public class ExchangeEventHandler {

	private static final Logger log = LoggerFactory.getLogger(ExchangeEventHandler.class);

	private final OrderRepository orders;

	private final Ledger ledger;

	private final JdbcClient jdbc;

	private final JsonMapper json;

	private final MeterRegistry metrics;

	private final Timer ackLatency;

	public ExchangeEventHandler(OrderRepository orders, Ledger ledger, JdbcClient jdbc, JsonMapper json,
			MeterRegistry metrics) {
		this.orders = orders;
		this.ledger = ledger;
		this.jdbc = jdbc;
		this.json = json;
		this.metrics = metrics;
		this.ackLatency = Timer.builder("oms.order.ack.latency")
			.description("From order placement to the exchange acknowledgement being applied")
			.publishPercentileHistogram()
			.publishPercentiles(0.5, 0.95, 0.99)
			.register(metrics);
	}

	// Transactional here too: the listener calls apply() on this object, not through the Spring proxy.
	@KafkaListener(topics = Topics.EXCHANGE_EVENTS, groupId = "oms", concurrency = "${app.events.concurrency:3}")
	@Transactional
	public void onMessage(String payload) {
		apply(json.readValue(payload, ExchangeEvent.class));
	}

	/** Returns false if the event had already been applied. */
	@Transactional
	public boolean apply(ExchangeEvent e) {
		int fresh = jdbc.sql("insert into processed_events (event_id) values (?) on conflict do nothing")
			.param(e.eventId())
			.update();
		if (fresh == 0) {
			metrics.counter("oms.events.duplicate").increment();
			return false;
		}
		Order o = orders.findForUpdate(e.orderId())
			.orElseThrow(() -> new InvalidEventException("event " + e.eventId() + " for unknown order " + e.orderId()));

		switch (e.type()) {
			case ACK -> {
				if (o.status() == OrderStatus.PENDING) {
					orders.update(o.id(), OrderStatus.OPEN, o.blockedPaise(), o.filledQty(), o.filledValuePaise(), null);
					ackLatency.record(Duration.between(o.createdAt(), Instant.now()));
				}
			}
			case FILL -> applyFill(o, e);
			case CANCELLED -> close(o, OrderStatus.CANCELLED, null, e);
			case REJECTED -> close(o, OrderStatus.REJECTED, e.reason() == null ? "EXCHANGE_REJECTED" : e.reason(), e);
		}
		metrics.counter("oms.events.applied", "type", e.type().name()).increment();
		return true;
	}

	private void applyFill(Order o, ExchangeEvent e) {
		long q = e.qty();
		long p = e.pricePaise();
		if (o.status().isTerminal() || q <= 0 || q > o.remainingQty() || p <= 0) {
			throw new InvalidEventException("fill " + e.eventId() + " (" + q + " @ " + p + ") does not fit order "
					+ o.id() + " (" + o.status() + ", remaining " + o.remainingQty() + ")");
		}
		long value = Math.multiplyExact(q, p);
		long blocked = o.blockedPaise();
		if (o.side() == Side.BUY) {
			if (p > o.limitPricePaise()) {
				throw new InvalidEventException("buy fill " + e.eventId() + " above limit " + o.limitPricePaise());
			}
			// Release the block for these shares at the limit price, then pay the actual price. The
			// difference (price improvement) stays in available cash.
			long release = Math.multiplyExact(q, o.limitPricePaise());
			ledger.releaseCash(o.accountId(), o.id(), release);
			ledger.debitForBuy(o.accountId(), o.id(), value);
			ledger.addShares(o.accountId(), o.symbol(), q, p);
			blocked -= release;
		}
		else {
			if (p < o.limitPricePaise()) {
				throw new InvalidEventException("sell fill " + e.eventId() + " below limit " + o.limitPricePaise());
			}
			ledger.removeBlockedShares(o.accountId(), o.symbol(), q);
			ledger.creditForSell(o.accountId(), o.id(), value);
		}
		long filled = o.filledQty() + q;
		OrderStatus next = filled == o.qty() ? OrderStatus.FILLED : OrderStatus.PARTIALLY_FILLED;
		orders.update(o.id(), next, blocked, filled, o.filledValuePaise() + value, null);
	}

	/** Cancel or reject: give back whatever is still blocked for the unfilled part. */
	private void close(Order o, OrderStatus status, String reason, ExchangeEvent e) {
		if (o.status().isTerminal()) {
			log.info("ignoring {} for order {} already {}", e.type(), o.id(), o.status());
			return;
		}
		if (o.side() == Side.BUY) {
			ledger.releaseCash(o.accountId(), o.id(), o.blockedPaise());
		}
		else {
			ledger.releaseShares(o.accountId(), o.symbol(), o.remainingQty());
		}
		orders.update(o.id(), status, 0, o.filledQty(), o.filledValuePaise(), reason);
	}

}
