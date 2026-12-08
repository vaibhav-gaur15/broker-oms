package com.vaibhavgaur.oms.order;

/** An exchange event that contradicts the order it refers to. Not retried: it goes to the dead-letter topic. */
public class InvalidEventException extends RuntimeException {

	public InvalidEventException(String message) {
		super(message);
	}

}
