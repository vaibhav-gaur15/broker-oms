package com.vaibhavgaur.oms;

import com.vaibhavgaur.exchange.ExchangeSimulatorApplication;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * One image, two processes. By default this starts the order management service; with
 * APP_ROLE=exchange it starts the exchange simulator instead (see docker-compose.yml).
 */
@SpringBootApplication
@EnableScheduling
public class BrokerOmsApplication {

	public static void main(String[] args) {
		if ("exchange".equalsIgnoreCase(System.getenv("APP_ROLE"))) {
			ExchangeSimulatorApplication.main(args);
			return;
		}
		SpringApplication.run(BrokerOmsApplication.class, args);
	}

}
