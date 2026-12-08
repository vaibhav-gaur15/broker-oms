package com.vaibhavgaur.oms.market;

import com.vaibhavgaur.oms.common.error.NotFoundException;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class QuoteController {

	public record Quote(String symbol, long lastPricePaise) {
	}

	private final PriceBook prices;

	public QuoteController(PriceBook prices) {
		this.prices = prices;
	}

	@GetMapping("/v1/quotes/{symbol}")
	public Quote quote(@PathVariable String symbol) {
		return new Quote(symbol, prices.lastPrice(symbol).orElseThrow(() -> new NotFoundException("quote", symbol)));
	}

}
