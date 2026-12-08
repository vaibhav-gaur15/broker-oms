package com.vaibhavgaur.exchange;

import com.vaibhavgaur.oms.events.ExchangeEvent;
import com.vaibhavgaur.oms.events.OrderCommand;
import com.vaibhavgaur.oms.events.Side;
import com.vaibhavgaur.oms.events.Tick;
import com.vaibhavgaur.oms.events.Topics;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;

/**
 * All state is guarded by one lock: the command listener and the price ticker both touch the book.
 * Throughput here is not the point; the OMS is.
 */
@Component
class ExchangeSimulator {

	/** Made-up symbols and starting prices in paise. */
	static final Map<String, Long> START_PRICES = new TreeMap<>(
			Map.of("ALPHA", 25_000L, "BRAVO", 120_000L, "CHARLIE", 48_050L, "DELTA", 310_000L, "ECHO", 7_525L));

	/** Remembered order ids; old ones are forgotten so memory stays bounded on long runs. */
	private static final int SEEN_CAPACITY = 1_000_000;

	private static final class Resting {

		final OrderCommand cmd;

		long remaining;

		Resting(OrderCommand cmd) {
			this.cmd = cmd;
			this.remaining = cmd.qty();
		}

	}

	private final Object lock = new Object();

	private final Map<String, Long> price = new TreeMap<>(START_PRICES);

	private final Map<String, LinkedHashMap<UUID, Resting>> book = new TreeMap<>();

	private final Set<UUID> seen = java.util.Collections.newSetFromMap(new LinkedHashMap<>() {
		@Override
		protected boolean removeEldestEntry(Map.Entry<UUID, Boolean> eldest) {
			return size() > SEEN_CAPACITY;
		}
	});

	/** CANCELs that overtook their NEW (possible with several OMS outbox relays). */
	private final Set<UUID> earlyCancels = new HashSet<>();

	private final KafkaTemplate<String, String> kafka;

	private final JsonMapper json;

	private final MeterRegistry metrics;

	private final Random rng;

	private final double rejectRate;

	private final double duplicateRate;

	private final double volatility;

	ExchangeSimulator(KafkaTemplate<String, String> kafka, JsonMapper json, MeterRegistry metrics,
			@Value("${exchange.reject-rate:0.01}") double rejectRate,
			@Value("${exchange.duplicate-rate:0.05}") double duplicateRate,
			@Value("${exchange.volatility:0.002}") double volatility, @Value("${exchange.seed:42}") long seed) {
		this.kafka = kafka;
		this.json = json;
		this.metrics = metrics;
		this.rejectRate = rejectRate;
		this.duplicateRate = duplicateRate;
		this.volatility = volatility;
		this.rng = new Random(seed);
		START_PRICES.keySet().forEach(s -> book.put(s, new LinkedHashMap<>()));
	}

	@KafkaListener(topics = Topics.ORDER_COMMANDS, groupId = "exchange")
	void onCommand(String payload) {
		OrderCommand c = json.readValue(payload, OrderCommand.class);
		synchronized (lock) {
			switch (c.type()) {
				case NEW -> onNew(c);
				case CANCEL -> onCancel(c.orderId());
			}
		}
	}

	private void onNew(OrderCommand c) {
		if (!seen.add(c.orderId())) {
			metrics.counter("exchange.commands.duplicate").increment();
			return; // the outbox may send a NEW twice; the second one is ignored
		}
		if (!price.containsKey(c.symbol())) {
			emit(c.orderId(), ExchangeEvent.Type.REJECTED, 0, 0, "UNKNOWN_SYMBOL");
			return;
		}
		if (rng.nextDouble() < rejectRate) {
			emit(c.orderId(), ExchangeEvent.Type.REJECTED, 0, 0, "EXCHANGE_RISK_CHECK");
			return;
		}
		emit(c.orderId(), ExchangeEvent.Type.ACK, 0, 0, null);
		if (earlyCancels.remove(c.orderId())) {
			emit(c.orderId(), ExchangeEvent.Type.CANCELLED, c.qty(), 0, null);
			return;
		}
		book.get(c.symbol()).put(c.orderId(), new Resting(c));
	}

	private void onCancel(UUID orderId) {
		for (LinkedHashMap<UUID, Resting> orders : book.values()) {
			Resting r = orders.remove(orderId);
			if (r != null) {
				emit(orderId, ExchangeEvent.Type.CANCELLED, r.remaining, 0, null);
				return;
			}
		}
		if (!seen.contains(orderId)) {
			earlyCancels.add(orderId);
		}
		// otherwise the order is already filled or rejected; the OMS ignores a cancel that comes too late
	}

	@Scheduled(fixedRateString = "${exchange.tick-interval-ms:100}")
	void tick() {
		synchronized (lock) {
			for (var entry : price.entrySet()) {
				String symbol = entry.getKey();
				long p = entry.getValue();
				long start = START_PRICES.get(symbol);
				// Random walk with a pull back to the start price, so long runs don't drift away from limits.
				double move = p * volatility * rng.nextGaussian() + (start - p) * 0.01;
				p = Math.max(1, Math.round(p + move));
				entry.setValue(p);
				kafka.send(Topics.MARKET_TICKS, symbol, json.writeValueAsString(new Tick(symbol, p)));
				match(symbol, p);
			}
		}
	}

	/** Fills resting orders the new price crosses, in arrival order, a random part of each at a time. */
	private void match(String symbol, long p) {
		Iterator<Resting> it = book.get(symbol).values().iterator();
		while (it.hasNext()) {
			Resting r = it.next();
			boolean crosses = r.cmd.side() == Side.BUY ? p <= r.cmd.limitPricePaise() : p >= r.cmd.limitPricePaise();
			if (!crosses) {
				continue;
			}
			long qty = 1 + (long) (rng.nextDouble() * r.remaining);
			r.remaining -= qty;
			emit(r.cmd.orderId(), ExchangeEvent.Type.FILL, qty, p, null);
			if (r.remaining == 0) {
				it.remove();
			}
		}
	}

	private void emit(UUID orderId, ExchangeEvent.Type type, long qty, long pricePaise, String reason) {
		var event = new ExchangeEvent(UUID.randomUUID().toString(), type, orderId, qty, pricePaise, reason);
		String payload = json.writeValueAsString(event);
		kafka.send(Topics.EXCHANGE_EVENTS, orderId.toString(), payload);
		if (rng.nextDouble() < duplicateRate) {
			// At-least-once delivery, simulated: the OMS must apply this event once, not twice.
			kafka.send(Topics.EXCHANGE_EVENTS, orderId.toString(), payload);
			metrics.counter("exchange.events.duplicated").increment();
		}
		metrics.counter("exchange.events.sent", "type", type.name()).increment();
	}

}
