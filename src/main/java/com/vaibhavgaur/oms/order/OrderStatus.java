package com.vaibhavgaur.oms.order;

/**
 * PENDING -> OPEN -> PARTIALLY_FILLED -> FILLED, with CANCELLED or REJECTED possible from any
 * non-terminal state. REJECTED straight from placement means the OMS refused it (no money or shares).
 */
public enum OrderStatus {

	PENDING, OPEN, PARTIALLY_FILLED, FILLED, CANCELLED, REJECTED;

	public boolean isTerminal() {
		return this == FILLED || this == CANCELLED || this == REJECTED;
	}

}
