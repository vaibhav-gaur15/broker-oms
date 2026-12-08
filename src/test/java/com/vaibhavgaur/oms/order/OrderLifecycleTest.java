package com.vaibhavgaur.oms.order;

import com.vaibhavgaur.oms.IntegrationTest;
import com.vaibhavgaur.oms.account.Ledger;
import com.vaibhavgaur.oms.events.ExchangeEvent;
import com.vaibhavgaur.oms.events.ExchangeEvent.Type;
import com.vaibhavgaur.oms.events.Side;
import com.vaibhavgaur.oms.market.PriceBook;
import com.vaibhavgaur.oms.ops.InvariantsController;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.server.ResponseStatusException;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** The money rules, driven directly: exchange events are applied by hand, so every step is checked. */
class OrderLifecycleTest extends IntegrationTest {

	@Autowired
	OrderService service;

	@Autowired
	ExchangeEventHandler events;

	@Autowired
	Ledger ledger;

	@Autowired
	JdbcClient jdbc;

	@Autowired
	PriceBook prices;

	@Autowired
	InvariantsController invariants;

	@AfterEach
	void ledgerStillReconciles() {
		assertThat(invariants.check()).containsEntry("ok", true);
	}

	@Test
	void buyBlocksCashOnceAndARetryReturnsTheSameOrder() {
		long acct = account(100_000);
		var req = limit("ALPHA", Side.BUY, 10, 5_000);

		var first = service.place(acct, "key-0000001", req);
		var retry = service.place(acct, "key-0000001", req);

		assertThat(first.replayed()).isFalse();
		assertThat(retry.replayed()).isTrue();
		assertThat(retry.order().id()).isEqualTo(first.order().id());
		assertThat(cash(acct)).containsExactly(50_000L, 50_000L);
	}

	@Test
	void sameKeyWithADifferentRequestIsRefused() {
		long acct = account(100_000);
		service.place(acct, "key-0000002", limit("ALPHA", Side.BUY, 10, 5_000));

		assertThatThrownBy(() -> service.place(acct, "key-0000002", limit("ALPHA", Side.BUY, 11, 5_000)))
			.isInstanceOf(ResponseStatusException.class)
			.hasMessageContaining("422");
	}

	@Test
	void notEnoughCashStoresARejectedOrderAndBlocksNothing() {
		long acct = account(1_000);

		Order o = service.place(acct, "key-0000003", limit("ALPHA", Side.BUY, 10, 5_000)).order();

		assertThat(o.status()).isEqualTo(OrderStatus.REJECTED);
		assertThat(o.rejectReason()).isEqualTo("INSUFFICIENT_FUNDS");
		assertThat(cash(acct)).containsExactly(1_000L, 0L);
		assertThat(ledgerEntriesFor(o.id())).as("no block, so no journal entry").isZero();
	}

	@Test
	void concurrentRetriesOfOneKeyCreateOneOrder() throws Exception {
		long acct = account(1_000_000);
		var req = limit("BRAVO", Side.BUY, 3, 10_000);
		int threads = 16;
		ExecutorService pool = Executors.newFixedThreadPool(threads);
		CountDownLatch go = new CountDownLatch(1);
		List<Future<OrderService.Placed>> results = new ArrayList<>();
		for (int i = 0; i < threads; i++) {
			results.add(pool.submit(() -> {
				go.await();
				return service.place(acct, "key-concurrent", req);
			}));
		}
		go.countDown();
		Set<UUID> ids = new HashSet<>();
		int created = 0;
		for (var f : results) {
			var placed = f.get();
			ids.add(placed.order().id());
			created += placed.replayed() ? 0 : 1;
		}
		pool.shutdown();

		assertThat(ids).hasSize(1);
		assertThat(created).isEqualTo(1);
		assertThat(cash(acct)).containsExactly(970_000L, 30_000L);
	}

	@Test
	void aFillDeliveredTwiceIsAppliedOnce() {
		long acct = account(100_000);
		Order o = service.place(acct, "key-0000004", limit("CHARLIE", Side.BUY, 10, 5_000)).order();
		events.apply(event(Type.ACK, o.id(), 0, 0));
		ExchangeEvent fill = event(Type.FILL, o.id(), 10, 4_900);

		assertThat(events.apply(fill)).isTrue();
		assertThat(events.apply(fill)).isFalse();

		Order filled = service.get(acct, o.id());
		assertThat(filled.status()).isEqualTo(OrderStatus.FILLED);
		assertThat(filled.avgFillPricePaise()).isEqualTo(4_900);
		// Paid 49,000; the 1,000 of price improvement went back to available cash.
		assertThat(cash(acct)).containsExactly(51_000L, 0L);
		assertThat(shares(acct, "CHARLIE")).containsExactly(10L, 0L, 4_900L);
	}

	@Test
	void cancelAfterAPartialFillReleasesOnlyTheUnfilledPart() {
		long acct = account(100_000);
		Order o = service.place(acct, "key-0000005", limit("DELTA", Side.BUY, 10, 5_000)).order();
		events.apply(event(Type.ACK, o.id(), 0, 0));
		events.apply(event(Type.FILL, o.id(), 4, 5_000));

		service.requestCancel(acct, o.id());
		assertThat(cash(acct)).as("nothing is released until the exchange confirms").containsExactly(50_000L, 30_000L);
		events.apply(event(Type.CANCELLED, o.id(), 6, 0));

		Order done = service.get(acct, o.id());
		assertThat(done.status()).isEqualTo(OrderStatus.CANCELLED);
		assertThat(done.filledQty()).isEqualTo(4);
		assertThat(cash(acct)).containsExactly(80_000L, 0L);
	}

	@Test
	void sellBlocksSharesAndCreditsCashOnFill() {
		long acct = account(100_000);
		Order buy = service.place(acct, "key-0000006", limit("ECHO", Side.BUY, 10, 1_000)).order();
		events.apply(event(Type.FILL, buy.id(), 10, 1_000));

		Order sell = service.place(acct, "key-0000007", limit("ECHO", Side.SELL, 6, 1_200)).order();
		assertThat(shares(acct, "ECHO")).containsExactly(4L, 6L, 1_000L);
		assertThat(service.place(acct, "key-0000008", limit("ECHO", Side.SELL, 5, 1_200)).order().rejectReason())
			.isEqualTo("INSUFFICIENT_HOLDINGS");

		events.apply(event(Type.FILL, sell.id(), 6, 1_250));
		assertThat(shares(acct, "ECHO")).containsExactly(4L, 0L, 1_000L);
		assertThat(cash(acct)).containsExactly(100_000L - 10_000L + 7_500L, 0L);
	}

	@Test
	void anImpossibleFillChangesNothing() {
		long acct = account(100_000);
		Order o = service.place(acct, "key-0000009", limit("ALPHA", Side.BUY, 5, 1_000)).order();
		ExchangeEvent tooMany = event(Type.FILL, o.id(), 6, 1_000);

		assertThatThrownBy(() -> events.apply(tooMany)).isInstanceOf(InvalidEventException.class);

		assertThat(jdbc.sql("select count(*) from processed_events where event_id = ?").param(tooMany.eventId())
			.query(Long.class).single()).as("rolled back with the rest").isZero();
		assertThat(service.get(acct, o.id()).filledQty()).isZero();
	}

	@Test
	void marketOrdersBlockAtTheProtectionPrice() {
		long acct = account(1_000_000);
		prices.set("BRAVO", 10_001);

		Order o = service.place(acct, "key-0000010", new PlaceOrderRequest("BRAVO", Side.BUY, OrderType.MARKET, 2, null))
			.order();

		// 10,001 + 3% = 10,301.03, rounded up so the block always covers the worst allowed price.
		assertThat(o.limitPricePaise()).isEqualTo(10_302);
		assertThat(cash(acct)).containsExactly(1_000_000L - 20_604L, 20_604L);
	}

	@Test
	void marketOrderWithoutAPriceIsRefused() {
		long acct = account(1_000_000);
		assertThatThrownBy(() -> service.place(acct, "key-0000011",
				new PlaceOrderRequest("NOPRICE", Side.BUY, OrderType.MARKET, 1, null)))
			.isInstanceOf(ResponseStatusException.class)
			.hasMessageContaining("409");
	}

	private long account(long cash) {
		return ledger.openAccount(cash);
	}

	private static PlaceOrderRequest limit(String symbol, Side side, long qty, long price) {
		return new PlaceOrderRequest(symbol, side, OrderType.LIMIT, qty, price);
	}

	private static ExchangeEvent event(Type type, UUID orderId, long qty, long price) {
		return new ExchangeEvent(UUID.randomUUID().toString(), type, orderId, qty, price, null);
	}

	private List<Long> cash(long acct) {
		return jdbc.sql("select cash_available, cash_blocked from accounts where id = ?").param(acct)
			.query((rs, i) -> List.of(rs.getLong(1), rs.getLong(2))).single();
	}

	private List<Long> shares(long acct, String symbol) {
		return jdbc.sql("select qty_available, qty_blocked, avg_cost_paise from holdings where account_id = ? and symbol = ?")
			.params(acct, symbol)
			.query((rs, i) -> List.of(rs.getLong(1), rs.getLong(2), rs.getLong(3))).single();
	}

	private long ledgerEntriesFor(UUID orderId) {
		return jdbc.sql("select count(*) from ledger_entries where order_id = ?").param(orderId).query(Long.class).single();
	}

}
