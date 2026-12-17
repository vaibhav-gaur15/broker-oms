package com.vaibhavgaur.exchange;

import com.vaibhavgaur.oms.events.Topics;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.KafkaAdmin;

import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * A stand-in for the stock exchange: it takes order commands from Kafka, keeps a book per symbol, moves
 * prices on a random walk, and reports acknowledgements, fills, cancels and rejects back. It also misbehaves
 * on purpose (duplicate events, random rejects) so the OMS's guarantees are exercised, not assumed.
 *
 * <p>Separate package from the OMS, so neither scans the other's beans; no database, no web server.
 */
@SpringBootApplication
@EnableScheduling
public class ExchangeSimulatorApplication {

	public static SpringApplicationBuilder builder() {
		return new SpringApplicationBuilder(ExchangeSimulatorApplication.class).web(WebApplicationType.NONE)
			// Its own config file (exchange.yml), and no DataSource: the simulator keeps its state in memory.
			.properties("spring.config.name=exchange",
					"spring.autoconfigure.exclude=org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration");
	}

	/** The same topic declarations as the OMS, so starting first cannot leave a topic with too few partitions. */
	@Bean
	KafkaAdmin.NewTopics topics() {
		return Topics.declarations();
	}

	public static void main(String[] args) {
		builder().run(args);
	}

}
