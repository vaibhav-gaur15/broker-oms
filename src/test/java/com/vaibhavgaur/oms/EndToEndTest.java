package com.vaibhavgaur.oms;

import com.vaibhavgaur.exchange.ExchangeSimulatorApplication;
import com.vaibhavgaur.oms.account.Ledger;
import com.vaibhavgaur.oms.events.Side;
import com.vaibhavgaur.oms.market.PriceBook;
import com.vaibhavgaur.oms.ops.InvariantsController;
import com.vaibhavgaur.oms.order.Order;
import com.vaibhavgaur.oms.order.OrderService;
import com.vaibhavgaur.oms.order.OrderStatus;
import com.vaibhavgaur.oms.order.OrderType;
import com.vaibhavgaur.oms.order.PlaceOrderRequest;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.server.ResponseStatusException;
import io.micrometer.core.instrument.MeterRegistry;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The whole loop through Kafka against the misbehaving exchange simulator (20% duplicated events, 5% random
 * rejects): many accounts, concurrent buys and sells, client retries, cancels. At the end, every order is
 * settled and the books reconcile.
 */
class EndToEndTest extends IntegrationTest {

	static ConfigurableApplicationContext exchange;

	@Autowired
	OrderService service;

	@Autowired
	Ledger ledger;

	@Autowired
	PriceBook prices;

	@Autowired
	InvariantsController invariants;

	@Autowired
	JdbcClient jdbc;

	@Autowired
	MeterRegistry metrics;

	@Value("${spring.kafka.bootstrap-servers}")
	String brokers;

	@AfterAll
	static void stopExchange() {
		if (exchange != null) {
			exchange.close();
		}
	}

	@Test
	void ordersSettleAndTheBooksReconcile() throws Exception {
		// Command-line args: builder().properties() are only defaults, and exchange.yml would override them.
		exchange = ExchangeSimulatorApplication.builder()
			.run("--spring.kafka.bootstrap-servers=" + brokers, "--exchange.duplicate-rate=0.2",
					"--exchange.reject-rate=0.05", "--exchange.tick-interval-ms=20", "--exchange.volatility=0.01");
		List<String> symbols = List.of("ALPHA", "BRAVO", "CHARLIE");
		await().atMost(Duration.ofSeconds(30))
			.until(() -> symbols.stream().allMatch(s -> prices.lastPrice(s).isPresent()));

		List<Long> accounts = new ArrayList<>();
		for (int i = 0; i < 10; i++) {
			accounts.add(ledger.openAccount(10_000_000));
		}
		List<UUID> placed = java.util.Collections.synchronizedList(new ArrayList<>());
		// Phase 1: buys. Phase 2: sells of shares the accounts now hold.
		runConcurrently(200, n -> {
			Random rng = new Random(n);
			String symbol = symbols.get(rng.nextInt(symbols.size()));
			placeWithRetry(accounts.get(n % accounts.size()), "buy-" + n, order(rng, symbol, Side.BUY, 1 + rng.nextInt(20)),
					rng, placed);
		});
		Thread.sleep(1_000);
		runConcurrently(100, n -> {
			Random rng = new Random(1_000 + n);
			long acct = accounts.get(n % accounts.size());
			var held = jdbc.sql("select symbol, qty_available from holdings where account_id = ? and qty_available > 0 limit 1")
				.param(acct).query((rs, i) -> Map.entry(rs.getString(1), rs.getLong(2))).optional();
			if (held.isEmpty()) {
				return;
			}
			long qty = 1 + rng.nextLong(held.get().getValue());
			placeWithRetry(acct, "sell-" + n, order(rng, held.get().getKey(), Side.SELL, qty), rng, placed);
		});

		// Give the market time to fill, then cancel whatever still rests on the book and wait for it all to settle.
		Thread.sleep(2_000);
		System.out.println("before cancel-all: " + invariants.check().get("orders_by_status"));
		await().atMost(Duration.ofSeconds(60)).pollInterval(Duration.ofMillis(250)).untilAsserted(() -> {
			for (UUID id : placed) {
				Order o = service.get(accountOf(id), id);
				if (o.status() == OrderStatus.OPEN || o.status() == OrderStatus.PARTIALLY_FILLED) {
					cancelQuietly(o); // idempotent once requested
				}
			}
			List<String> stuck = jdbc.sql("""
					select status || ':' || count(*) from orders
					where status not in ('FILLED','CANCELLED','REJECTED') group by status""")
				.query(String.class)
				.list();
			assertThat(stuck).as(() -> "orders not yet settled, by status; " + diagnostics()).isEmpty();
		});

		Map<String, Object> report = invariants.check();
		System.out.println("end-to-end report: " + report + ", duplicates skipped: "
				+ metrics.counter("oms.events.duplicate").count());
		assertThat(report).containsEntry("ok", true);
		assertThat(jdbc.sql("select count(*) from orders where status = 'FILLED'").query(Long.class).single())
			.as("the market actually traded").isPositive();
		assertThat(jdbc.sql("select count(*) from orders").query(Long.class).single()).isEqualTo(placed.size());
		assertThat(jdbc.sql("select count(*) from orders where side = 'SELL' and filled_qty > 0").query(Long.class).single())
			.as("sells traded too, not only buys").isPositive();
		assertThat(metrics.counter("oms.events.duplicate").count())
			.as("the exchange's duplicate events reached the OMS and were skipped").isPositive();
	}

	private PlaceOrderRequest order(Random rng, String symbol, Side side, long qty) {
		return rng.nextBoolean() ? new PlaceOrderRequest(symbol, side, OrderType.MARKET, qty, null)
				: new PlaceOrderRequest(symbol, side, OrderType.LIMIT, qty,
						prices.lastPrice(symbol).getAsLong() + (rng.nextInt(400) - 200));
	}

	private void placeWithRetry(long acct, String key, PlaceOrderRequest req, Random rng, List<UUID> placed) {
		Order o = service.place(acct, key, req).order();
		assertThat(service.place(acct, key, req).order().id()).as("a client retry gets the same order")
			.isEqualTo(o.id());
		placed.add(o.id());
		if (rng.nextInt(4) == 0 && !o.status().isTerminal()) {
			cancelQuietly(o);
		}
	}

	private static void runConcurrently(int tasks, java.util.function.IntConsumer task) throws InterruptedException {
		ExecutorService pool = Executors.newFixedThreadPool(8);
		List<java.util.concurrent.Future<?>> futures = new ArrayList<>();
		for (int i = 0; i < tasks; i++) {
			int n = i;
			futures.add(pool.submit(() -> task.accept(n)));
		}
		pool.shutdown();
		assertThat(pool.awaitTermination(60, TimeUnit.SECONDS)).isTrue();
		for (var f : futures) {
			try {
				f.get(); // surface any failure inside a task
			}
			catch (java.util.concurrent.ExecutionException ex) {
				throw new AssertionError(ex.getCause());
			}
		}
	}

	/** The exchange may fill the order between our read and the cancel; a 409 then is the right answer. */
	/** What a stuck run needs to explain itself: where in the pipeline did events stop? */
	private String diagnostics() {
		MeterRegistry ex = exchange.getBean(MeterRegistry.class);
		return "outbox_depth=" + jdbc.sql("select count(*) from outbox").query(Long.class).single()
				+ " oms_applied=" + counts(metrics, "oms.events.applied", "type")
				+ " oms_duplicates=" + metrics.counter("oms.events.duplicate").count()
				+ " oms_dead_lettered=" + metrics.counter("oms.events.dead_lettered").count()
				+ " exchange_sent=" + counts(ex, "exchange.events.sent", "type")
				+ " exchange_duplicate_commands=" + ex.counter("exchange.commands.duplicate").count()
				+ " pending_ids=" + jdbc.sql("select id from orders where status = 'PENDING' limit 3")
					.query(String.class).list();
	}

	private static Map<String, Double> counts(MeterRegistry registry, String name, String tag) {
		Map<String, Double> m = new java.util.TreeMap<>();
		registry.find(name).counters().forEach(c -> m.put(c.getId().getTag(tag), c.count()));
		return m;
	}

	private void cancelQuietly(Order o) {
		try {
			service.requestCancel(o.accountId(), o.id());
		}
		catch (ResponseStatusException ex) {
			assertThat(ex.getStatusCode().value()).isEqualTo(409);
		}
	}

	private long accountOf(UUID orderId) {
		return jdbc.sql("select account_id from orders where id = ?").param(orderId).query(Long.class).single();
	}

}
