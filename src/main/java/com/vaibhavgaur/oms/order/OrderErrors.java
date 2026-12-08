package com.vaibhavgaur.oms.order;

import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

final class OrderErrors {

	private OrderErrors() {
	}

	static ResponseStatusException keyReused() {
		return new ResponseStatusException(HttpStatus.UNPROCESSABLE_CONTENT,
				"This Idempotency-Key was already used for a different order request");
	}

	static ResponseStatusException noPrice(String symbol) {
		return new ResponseStatusException(HttpStatus.CONFLICT,
				"No market price for " + symbol + " yet; place a LIMIT order or retry shortly");
	}

	static ResponseStatusException notCancellable(OrderStatus status) {
		return new ResponseStatusException(HttpStatus.CONFLICT, "Order is " + status + " and cannot be cancelled");
	}

}
