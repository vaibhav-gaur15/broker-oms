package com.vaibhavgaur.oms.order;

import com.vaibhavgaur.oms.events.Side;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;

/**
 * @param limitPricePaise required for LIMIT, must be absent for MARKET (the OMS sets a protection price)
 */
public record PlaceOrderRequest(@NotNull @Pattern(regexp = "[A-Z][A-Z0-9]{0,19}") String symbol, @NotNull Side side,
		@NotNull OrderType type, @Min(1) @Max(1_000_000) long qty,
		@Min(1) @Max(100_000_000) Long limitPricePaise) {

	@AssertTrue(message = "limitPricePaise is required for LIMIT orders and not allowed for MARKET orders")
	boolean isLimitPriceConsistent() {
		return type == null || (type == OrderType.LIMIT) == (limitPricePaise != null);
	}

	/** What the idempotency key is bound to: the client's request, not values the OMS derives from it. */
	String canonical() {
		return String.join("|", symbol, side.name(), type.name(), Long.toString(qty), String.valueOf(limitPricePaise));
	}

}
