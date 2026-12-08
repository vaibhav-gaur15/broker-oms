package com.vaibhavgaur.oms.outbox;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

/**
 * Writes a message to send, in the caller's transaction. The message exists if and only if the business
 * change commits; there is no window where the order is saved but the exchange never hears about it
 * (or the reverse), which a direct Kafka send inside the transaction would allow.
 */
@Component
public class Outbox {

	private final JdbcClient jdbc;

	private final JsonMapper json;

	public Outbox(JdbcClient jdbc, JsonMapper json) {
		this.jdbc = jdbc;
		this.json = json;
	}

	@Transactional(propagation = Propagation.MANDATORY)
	public void add(String topic, String key, Object message) {
		jdbc.sql("insert into outbox (topic, msg_key, payload) values (?, ?, ?)")
			.params(topic, key, json.writeValueAsString(message))
			.update();
	}

}
