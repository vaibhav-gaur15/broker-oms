package com.vaibhavgaur.oms.order;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Pattern;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.UUID;

@RestController
@Validated
@RequestMapping("/v1/accounts/{accountId}/orders")
public class OrderController {

	private final OrderService service;

	public OrderController(OrderService service) {
		this.service = service;
	}

	/**
	 * 201 for a new order (including one the OMS rejected: it is stored, and its status says why), 200 with
	 * Idempotent-Replayed: true when the key was seen before.
	 */
	@PostMapping
	public ResponseEntity<OrderView> place(@PathVariable long accountId,
			@RequestHeader("Idempotency-Key") @Pattern(regexp = "[A-Za-z0-9._:-]{8,64}") String idempotencyKey,
			@Valid @RequestBody PlaceOrderRequest req) {
		OrderService.Placed placed = service.place(accountId, idempotencyKey, req);
		return ResponseEntity.status(placed.replayed() ? HttpStatus.OK : HttpStatus.CREATED)
			.header("Idempotent-Replayed", Boolean.toString(placed.replayed()))
			.body(OrderView.of(placed.order()));
	}

	@GetMapping("/{orderId}")
	public OrderView get(@PathVariable long accountId, @PathVariable UUID orderId) {
		return OrderView.of(service.get(accountId, orderId));
	}

	@GetMapping
	public List<OrderView> list(@PathVariable long accountId,
			@RequestParam(defaultValue = "50") @jakarta.validation.constraints.Max(500) int limit) {
		return service.list(accountId, limit).stream().map(OrderView::of).toList();
	}

	/** 202: the cancel is requested; the order becomes CANCELLED when the exchange confirms. */
	@PostMapping("/{orderId}/cancel")
	public ResponseEntity<OrderView> cancel(@PathVariable long accountId, @PathVariable UUID orderId) {
		return ResponseEntity.accepted().body(OrderView.of(service.requestCancel(accountId, orderId)));
	}

}
