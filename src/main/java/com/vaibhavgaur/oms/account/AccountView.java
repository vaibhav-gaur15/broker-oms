package com.vaibhavgaur.oms.account;

import java.util.List;

public record AccountView(long id, long cashAvailablePaise, long cashBlockedPaise, List<Holding> holdings) {

	public record Holding(String symbol, long qtyAvailable, long qtyBlocked, long avgCostPaise) {
	}

}
