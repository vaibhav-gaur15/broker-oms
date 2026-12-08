package com.vaibhavgaur.oms.market;

import com.vaibhavgaur.oms.events.Tick;
import com.vaibhavgaur.oms.events.Topics;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Last traded price per symbol, kept in memory from the tick stream. Each OMS instance reads every tick
 * (its own consumer group) and starts from the newest tick: old prices are worthless.
 */
@Component
public class PriceBook {

	private final Map<String, Long> last = new ConcurrentHashMap<>();

	private final JsonMapper json;

	public PriceBook(JsonMapper json) {
		this.json = json;
	}

	@KafkaListener(topics = Topics.MARKET_TICKS, groupId = "oms-ticks-${random.uuid}",
			properties = "auto.offset.reset=latest")
	void onTick(String payload) {
		Tick t = json.readValue(payload, Tick.class);
		last.put(t.symbol(), t.pricePaise());
	}

	public OptionalLong lastPrice(String symbol) {
		Long p = last.get(symbol);
		return p == null ? OptionalLong.empty() : OptionalLong.of(p);
	}

	/** For tests. */
	public void set(String symbol, long pricePaise) {
		last.put(symbol, pricePaise);
	}

}
