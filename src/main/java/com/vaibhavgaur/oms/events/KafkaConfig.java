package com.vaibhavgaur.oms.events;

import io.micrometer.core.instrument.MeterRegistry;

import com.vaibhavgaur.oms.order.InvalidEventException;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.ExponentialBackOff;
import tools.jackson.core.JacksonException;

@Configuration
public class KafkaConfig {

	/** Partitions bound how many consumers can apply events in parallel; keys keep one order's events in order. */
	static final int PARTITIONS = 6;

	@Bean
	NewTopic orderCommands() {
		return TopicBuilder.name(Topics.ORDER_COMMANDS).partitions(PARTITIONS).build();
	}

	@Bean
	NewTopic exchangeEvents() {
		return TopicBuilder.name(Topics.EXCHANGE_EVENTS).partitions(PARTITIONS).build();
	}

	@Bean
	NewTopic exchangeEventsDlt() {
		return TopicBuilder.name(Topics.EXCHANGE_EVENTS + "-dlt").partitions(PARTITIONS).build();
	}

	@Bean
	NewTopic marketTicks() {
		return TopicBuilder.name(Topics.MARKET_TICKS).partitions(1).build();
	}

	/**
	 * A fill must never be dropped because the database blinked, so transient failures are retried with
	 * backoff for as long as it takes (the partition waits, keeping its order). Events that can never apply
	 * (bad JSON, a fill that contradicts its order) are not retried: they go to exchange.events-dlt for a
	 * human to look at, and the partition moves on.
	 */
	@Bean
	DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<String, String> template, MeterRegistry metrics) {
		var backOff = new ExponentialBackOff(200, 2.0);
		backOff.setMaxInterval(10_000);
		var toDlt = new DeadLetterPublishingRecoverer(template);
		var deadLettered = metrics.counter("oms.events.dead_lettered");
		var handler = new DefaultErrorHandler((record, ex) -> {
			deadLettered.increment(); // alert on this: an event a human has to look at
			toDlt.accept(record, ex);
		}, backOff);
		handler.addNotRetryableExceptions(JacksonException.class, InvalidEventException.class);
		return handler;
	}

}
