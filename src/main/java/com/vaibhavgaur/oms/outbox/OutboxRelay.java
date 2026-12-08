package com.vaibhavgaur.oms.outbox;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * Publishes outbox rows to Kafka and deletes them once Kafka has acknowledged them (acks=all).
 *
 * <p>Delivery is at least once: if the process dies after Kafka accepted a batch but before the delete
 * commits, the batch is sent again. The exchange ignores a NEW it has already seen.
 *
 * <p>Rows are claimed with FOR UPDATE SKIP LOCKED, so two OMS instances never send the same batch at once.
 * With more than one instance, a NEW and a later CANCEL for one order could leave in two batches from two
 * instances; the exchange handles a CANCEL that arrives first (see ExchangeSimulator).
 */
@Component
@ConditionalOnProperty(name = "app.outbox.relay-enabled", havingValue = "true", matchIfMissing = true)
public class OutboxRelay {

	private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

	static final int BATCH = 500;

	private record Row(long id, String topic, String key, String payload) {
	}

	private final JdbcClient jdbc;

	private final KafkaTemplate<String, String> kafka;

	private final TransactionTemplate tx;

	private final Counter published;

	public OutboxRelay(JdbcClient jdbc, KafkaTemplate<String, String> kafka, TransactionTemplate tx,
			MeterRegistry registry) {
		this.jdbc = jdbc;
		this.kafka = kafka;
		this.tx = tx;
		this.published = Counter.builder("oms.outbox.published").register(registry);
		Gauge.builder("oms.outbox.depth", this, OutboxRelay::depth)
			.description("Messages written but not yet acknowledged by Kafka")
			.register(registry);
	}

	@Scheduled(fixedDelayString = "${app.outbox.poll-interval-ms:20}")
	public void drain() {
		try {
			while (publishBatch() == BATCH) {
				// a full batch means there may be more; keep going without waiting for the next tick
			}
		}
		catch (RuntimeException ex) {
			log.warn("outbox publish failed, will retry: {}", ex.toString());
		}
	}

	/** Returns how many rows it published. */
	int publishBatch() {
		Integer n = tx.execute(status -> {
			List<Row> rows = jdbc.sql("""
					select id, topic, msg_key, payload from outbox order by id limit ? for update skip locked""")
				.param(BATCH)
				.query((rs, i) -> new Row(rs.getLong(1), rs.getString(2), rs.getString(3), rs.getString(4)))
				.list();
			if (rows.isEmpty()) {
				return 0;
			}
			List<CompletableFuture<SendResult<String, String>>> sends = new ArrayList<>(rows.size());
			for (Row r : rows) {
				sends.add(kafka.send(r.topic(), r.key(), r.payload()));
			}
			try {
				// One wait for the whole batch: the producer pipelines the sends.
				CompletableFuture.allOf(sends.toArray(CompletableFuture[]::new)).get(10, TimeUnit.SECONDS);
			}
			catch (Exception ex) {
				if (ex instanceof InterruptedException) {
					Thread.currentThread().interrupt();
				}
				throw new IllegalStateException("Kafka did not acknowledge the batch", ex);
			}
			Long[] ids = rows.stream().map(Row::id).toArray(Long[]::new);
			jdbc.sql("delete from outbox where id = any(?)").param(ids).update();
			return rows.size();
		});
		published.increment(n == null ? 0 : n);
		return n == null ? 0 : n;
	}

	private double depth() {
		try {
			return jdbc.sql("select count(*) from outbox").query(Long.class).single();
		}
		catch (RuntimeException ex) {
			return Double.NaN;
		}
	}

}
