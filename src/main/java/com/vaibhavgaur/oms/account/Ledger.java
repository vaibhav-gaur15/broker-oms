package com.vaibhavgaur.oms.account;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.util.UUID;

/**
 * Every change to cash or shares goes through here. Each method is one conditional UPDATE, so the
 * check ("is there enough?") and the change happen atomically in Postgres, with no read-modify-write
 * race and no explicit lock. Cash changes also append to ledger_entries in the same transaction.
 *
 * <p>Callers must run these inside a transaction; none of them is safe on its own across two statements.
 */
@Repository
public class Ledger {

	private final JdbcClient jdbc;

	public Ledger(JdbcClient jdbc) {
		this.jdbc = jdbc;
	}

	public long openAccount(long depositPaise) {
		long id = jdbc.sql("insert into accounts (cash_available) values (0) returning id").query(Long.class).single();
		if (depositPaise > 0) {
			deposit(id, depositPaise);
		}
		return id;
	}

	public boolean exists(long accountId) {
		return jdbc.sql("select exists (select 1 from accounts where id = ?)").param(accountId).query(Boolean.class)
			.single();
	}

	public void deposit(long accountId, long amountPaise) {
		int n = jdbc.sql("update accounts set cash_available = cash_available + ? where id = ?")
			.params(amountPaise, accountId)
			.update();
		if (n == 0) {
			throw new IllegalStateException("account " + accountId + " does not exist");
		}
		journal(accountId, null, "DEPOSIT", amountPaise);
	}

	/** Moves cash from available to blocked if there is enough. Returns false, changing nothing, if not. */
	public boolean blockCash(long accountId, UUID orderId, long amountPaise) {
		int n = jdbc.sql("""
				update accounts set cash_available = cash_available - :amt, cash_blocked = cash_blocked + :amt
				where id = :id and cash_available >= :amt""")
			.param("amt", amountPaise)
			.param("id", accountId)
			.update();
		if (n == 1) {
			journal(accountId, orderId, "BLOCK", amountPaise);
		}
		return n == 1;
	}

	public void releaseCash(long accountId, UUID orderId, long amountPaise) {
		if (amountPaise == 0) {
			return;
		}
		requireOne(jdbc.sql("""
				update accounts set cash_available = cash_available + :amt, cash_blocked = cash_blocked - :amt
				where id = :id""").param("amt", amountPaise).param("id", accountId).update(), "release cash");
		journal(accountId, orderId, "RELEASE", amountPaise);
	}

	/** Pays for shares from available cash. Callers release the order's block for those shares first. */
	public void debitForBuy(long accountId, UUID orderId, long amountPaise) {
		requireOne(jdbc.sql("update accounts set cash_available = cash_available - ? where id = ?")
			.params(amountPaise, accountId)
			.update(), "debit for buy");
		journal(accountId, orderId, "BUY_DEBIT", amountPaise);
	}

	public void creditForSell(long accountId, UUID orderId, long amountPaise) {
		requireOne(jdbc.sql("update accounts set cash_available = cash_available + ? where id = ?")
			.params(amountPaise, accountId)
			.update(), "credit for sell");
		journal(accountId, orderId, "SELL_CREDIT", amountPaise);
	}

	/** Moves shares from available to blocked if there are enough. Returns false, changing nothing, if not. */
	public boolean blockShares(long accountId, String symbol, long qty) {
		return jdbc.sql("""
				update holdings set qty_available = qty_available - :q, qty_blocked = qty_blocked + :q
				where account_id = :a and symbol = :s and qty_available >= :q""")
			.param("q", qty)
			.param("a", accountId)
			.param("s", symbol)
			.update() == 1;
	}

	public void releaseShares(long accountId, String symbol, long qty) {
		if (qty == 0) {
			return;
		}
		requireOne(jdbc.sql("""
				update holdings set qty_available = qty_available + :q, qty_blocked = qty_blocked - :q
				where account_id = :a and symbol = :s""").param("q", qty).param("a", accountId).param("s", symbol)
			.update(), "release shares");
	}

	/** Shares bought arrive; the average cost is weighted by quantity and rounded down to the paisa. */
	public void addShares(long accountId, String symbol, long qty, long pricePaise) {
		jdbc.sql("""
				insert into holdings (account_id, symbol, qty_available, avg_cost_paise) values (:a, :s, :q, :p)
				on conflict (account_id, symbol) do update set
				  avg_cost_paise = (holdings.avg_cost_paise * (holdings.qty_available + holdings.qty_blocked) + :q * :p)
				                   / (holdings.qty_available + holdings.qty_blocked + :q),
				  qty_available = holdings.qty_available + :q""")
			.param("a", accountId)
			.param("s", symbol)
			.param("q", qty)
			.param("p", pricePaise)
			.update();
	}

	/** Shares sold leave from the blocked pool, where the sell order put them. */
	public void removeBlockedShares(long accountId, String symbol, long qty) {
		requireOne(jdbc.sql("""
				update holdings set qty_blocked = qty_blocked - :q
				where account_id = :a and symbol = :s""").param("q", qty).param("a", accountId).param("s", symbol)
			.update(), "remove sold shares");
	}

	private void journal(long accountId, UUID orderId, String kind, long amountPaise) {
		jdbc.sql("insert into ledger_entries (account_id, order_id, kind, amount_paise) values (?, ?, ?, ?)")
			.params(accountId, orderId, kind, amountPaise)
			.update();
	}

	private static void requireOne(int rows, String what) {
		if (rows != 1) {
			throw new IllegalStateException(what + ": expected 1 row, updated " + rows);
		}
	}

}
