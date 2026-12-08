package com.vaibhavgaur.oms.order;

import com.vaibhavgaur.oms.account.Ledger;
import com.vaibhavgaur.oms.common.error.NotFoundException;
import com.vaibhavgaur.oms.events.OrderCommand;
import com.vaibhavgaur.oms.events.Side;
import com.vaibhavgaur.oms.events.Topics;
import com.vaibhavgaur.oms.market.PriceBook;
import com.vaibhavgaur.oms.outbox.Outbox;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

@Service
public class OrderService {

	public record Placed(Order order, boolean replayed) {
	}

	private final OrderRepository orders;

	private final Ledger ledger;

	private final Outbox outbox;

	private final PriceBook prices;

	private final MeterRegistry metrics;

	private final long protectionBps;

	public OrderService(OrderRepository orders, Ledger ledger, Outbox outbox, PriceBook prices, MeterRegistry metrics,
			@Value("${app.market-protection-bps:300}") long protectionBps) {
		this.orders = orders;
		this.ledger = ledger;
		this.outbox = outbox;
		this.prices = prices;
		this.metrics = metrics;
		this.protectionBps = protectionBps;
	}

	/**
	 * Places an order exactly once per (account, idempotency key). Everything happens in one transaction:
	 * the order row, the cash or share block, the journal entry and the outbox message commit together or
	 * not at all. A retry with the same key and body gets the original order back, whatever happened to it
	 * since; the same key with a different body is refused.
	 *
	 * <p>An order the OMS cannot fund is still stored, as REJECTED, so a retry sees the same answer.
	 */
	@Transactional
	public Placed place(long accountId, String idempotencyKey, PlaceOrderRequest req) {
		if (!ledger.exists(accountId)) {
			throw new NotFoundException("account", accountId);
		}
		String hash = sha256(req.canonical());

		var existing = orders.findByIdempotencyKey(accountId, idempotencyKey);
		if (existing.isPresent()) {
			return replay(existing.get(), hash);
		}

		long limit = req.type() == OrderType.LIMIT ? req.limitPricePaise() : protectionPrice(req.symbol(), req.side());
		UUID id = UUID.randomUUID();
		if (!orders.insertIfAbsent(id, accountId, idempotencyKey, hash, req, limit)) {
			// Lost a race with a concurrent request carrying the same key; it has committed by now.
			return replay(orders.findByIdempotencyKey(accountId, idempotencyKey).orElseThrow(), hash);
		}

		String rejectReason = null;
		if (req.side() == Side.BUY) {
			long amount = Math.multiplyExact(req.qty(), limit);
			if (ledger.blockCash(accountId, id, amount)) {
				orders.setBlocked(id, amount);
			}
			else {
				rejectReason = "INSUFFICIENT_FUNDS";
			}
		}
		else if (!ledger.blockShares(accountId, req.symbol(), req.qty())) {
			rejectReason = "INSUFFICIENT_HOLDINGS";
		}

		if (rejectReason != null) {
			orders.reject(id, rejectReason);
		}
		else {
			outbox.add(Topics.ORDER_COMMANDS, id.toString(),
					new OrderCommand(OrderCommand.Type.NEW, id, req.symbol(), req.side(), req.qty(), limit));
		}
		metrics.counter("oms.orders.placed", "side", req.side().name(), "type", req.type().name(), "result",
				rejectReason == null ? "accepted" : rejectReason).increment();
		return new Placed(orders.find(id).orElseThrow(), false);
	}

	/**
	 * Asks the exchange to cancel. Nothing is released here: the exchange may already have filled the
	 * order, so the block is released only when the CANCELLED event says how much was left.
	 */
	@Transactional
	public Order requestCancel(long accountId, UUID orderId) {
		Order o = orders.findForUpdate(orderId)
			.filter(x -> x.accountId() == accountId)
			.orElseThrow(() -> new NotFoundException("order", orderId));
		if (o.status().isTerminal()) {
			throw OrderErrors.notCancellable(o.status());
		}
		if (!o.cancelRequested()) {
			orders.markCancelRequested(orderId);
			outbox.add(Topics.ORDER_COMMANDS, orderId.toString(), OrderCommand.cancel(orderId));
		}
		return orders.find(orderId).orElseThrow();
	}

	@Transactional(readOnly = true)
	public Order get(long accountId, UUID orderId) {
		return orders.find(orderId)
			.filter(o -> o.accountId() == accountId)
			.orElseThrow(() -> new NotFoundException("order", orderId));
	}

	@Transactional(readOnly = true)
	public List<Order> list(long accountId, int limit) {
		return orders.listByAccount(accountId, limit);
	}

	/**
	 * A market order is sent as a limit order at the last price plus (buy) or minus (sell) a margin, so a
	 * thin or fast market cannot fill it at any price, and so the OMS knows how much cash to block.
	 */
	long protectionPrice(String symbol, Side side) {
		long last = prices.lastPrice(symbol).orElseThrow(() -> OrderErrors.noPrice(symbol));
		long margin = -Math.floorDiv(-Math.multiplyExact(last, protectionBps), 10_000L); // ceiling division
		return side == Side.BUY ? last + margin : Math.max(1, last - margin);
	}

	private static Placed replay(Order existing, String requestHash) {
		if (!existing.requestHash().equals(requestHash)) {
			throw OrderErrors.keyReused();
		}
		return new Placed(existing, true);
	}

	private static String sha256(String s) {
		try {
			return HexFormat.of()
				.formatHex(MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8)));
		}
		catch (NoSuchAlgorithmException ex) {
			throw new IllegalStateException(ex);
		}
	}

}
