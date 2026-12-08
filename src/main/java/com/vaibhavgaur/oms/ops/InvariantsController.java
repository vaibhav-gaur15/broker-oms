package com.vaibhavgaur.oms.ops;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Reconciles balances against the journal and the open orders. Each query counts rows that break a rule;
 * all counts must be zero. CI calls this after the load test. Runs in one REPEATABLE READ snapshot so the
 * checks see one consistent moment even while orders are flowing.
 *
 * <p>This is an operator endpoint: in a real deployment it would sit behind internal auth, not the public API.
 */
@RestController
public class InvariantsController {

	private static final Map<String, String> CHECKS = new LinkedHashMap<>();

	static {
		CHECKS.put("cash_available_matches_journal", """
				select count(*) from accounts a left join (
				  select account_id,
				    sum(case kind when 'DEPOSIT' then amount_paise when 'RELEASE' then amount_paise
				                  when 'SELL_CREDIT' then amount_paise else -amount_paise end) as v
				  from ledger_entries group by account_id) j on j.account_id = a.id
				where a.cash_available <> coalesce(j.v, 0)""");
		CHECKS.put("cash_blocked_matches_journal", """
				select count(*) from accounts a left join (
				  select account_id, sum(case kind when 'BLOCK' then amount_paise when 'RELEASE' then -amount_paise else 0 end) as v
				  from ledger_entries group by account_id) j on j.account_id = a.id
				where a.cash_blocked <> coalesce(j.v, 0)""");
		CHECKS.put("cash_blocked_matches_open_buys", """
				select count(*) from accounts a left join (
				  select account_id, sum(blocked_paise) as v from orders where side = 'BUY' group by account_id
				) o on o.account_id = a.id
				where a.cash_blocked <> coalesce(o.v, 0)""");
		CHECKS.put("terminal_orders_hold_nothing", """
				select count(*) from orders
				where status in ('FILLED', 'CANCELLED', 'REJECTED') and blocked_paise <> 0""");
		CHECKS.put("buy_block_matches_unfilled_qty", """
				select count(*) from orders
				where side = 'BUY' and status not in ('FILLED', 'CANCELLED', 'REJECTED')
				  and blocked_paise <> (qty - filled_qty) * limit_price_paise""");
		CHECKS.put("shares_blocked_match_open_sells", """
				select count(*) from holdings h left join (
				  select account_id, symbol, sum(qty - filled_qty) as v from orders
				  where side = 'SELL' and status not in ('FILLED', 'CANCELLED', 'REJECTED') group by account_id, symbol
				) o on o.account_id = h.account_id and o.symbol = h.symbol
				where h.qty_blocked <> coalesce(o.v, 0)""");
		CHECKS.put("shares_match_net_fills", """
				select count(*) from holdings h full join (
				  select account_id, symbol, sum(case side when 'BUY' then filled_qty else -filled_qty end) as v
				  from orders group by account_id, symbol
				) o on o.account_id = h.account_id and o.symbol = h.symbol
				where coalesce(h.qty_available + h.qty_blocked, 0) <> coalesce(o.v, 0)""");
	}

	private final JdbcClient jdbc;

	public InvariantsController(JdbcClient jdbc) {
		this.jdbc = jdbc;
	}

	@GetMapping("/internal/invariants")
	@Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ)
	public Map<String, Object> check() {
		Map<String, Long> violations = new LinkedHashMap<>();
		CHECKS.forEach((name, sql) -> violations.put(name, jdbc.sql(sql).query(Long.class).single()));
		Map<String, Object> out = new LinkedHashMap<>();
		out.put("ok", violations.values().stream().allMatch(v -> v == 0));
		out.put("violations", violations);
		Map<String, Long> byStatus = new LinkedHashMap<>();
		jdbc.sql("select status, count(*) from orders group by status order by status")
			.query(rs -> {
				byStatus.put(rs.getString(1), rs.getLong(2));
			});
		out.put("orders_by_status", byStatus);
		out.put("outbox_depth", jdbc.sql("select count(*) from outbox").query(Long.class).single());
		out.put("events_applied", jdbc.sql("select count(*) from processed_events").query(Long.class).single());
		return out;
	}

}
