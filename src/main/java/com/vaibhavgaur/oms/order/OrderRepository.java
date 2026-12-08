package com.vaibhavgaur.oms.order;

import com.vaibhavgaur.oms.events.Side;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class OrderRepository {

	private static final String COLUMNS = """
			id, account_id, symbol, side, type, qty, limit_price_paise, blocked_paise, filled_qty,
			filled_value_paise, status, reject_reason, cancel_requested, request_hash, created_at""";

	private static final RowMapper<Order> MAPPER = (rs, i) -> new Order(rs.getObject("id", UUID.class),
			rs.getLong("account_id"), rs.getString("symbol"), Side.valueOf(rs.getString("side")),
			OrderType.valueOf(rs.getString("type")), rs.getLong("qty"), rs.getLong("limit_price_paise"),
			rs.getLong("blocked_paise"), rs.getLong("filled_qty"), rs.getLong("filled_value_paise"),
			OrderStatus.valueOf(rs.getString("status")), rs.getString("reject_reason"),
			rs.getBoolean("cancel_requested"), rs.getString("request_hash"),
			rs.getTimestamp("created_at").toInstant());

	private final JdbcClient jdbc;

	public OrderRepository(JdbcClient jdbc) {
		this.jdbc = jdbc;
	}

	/**
	 * Inserts the order unless one with the same (account, idempotency key) exists. If another transaction
	 * is inserting the same key right now, Postgres makes this statement wait for it to finish, so two
	 * concurrent retries can never both create an order.
	 */
	boolean insertIfAbsent(UUID id, long accountId, String idempotencyKey, String requestHash, PlaceOrderRequest req,
			long limitPricePaise) {
		return jdbc.sql("""
				insert into orders (id, account_id, idempotency_key, request_hash, symbol, side, type, qty,
				                    limit_price_paise, status)
				values (?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING')
				on conflict (account_id, idempotency_key) do nothing""")
			.params(id, accountId, idempotencyKey, requestHash, req.symbol(), req.side().name(), req.type().name(),
					req.qty(), limitPricePaise)
			.update() == 1;
	}

	Optional<Order> findByIdempotencyKey(long accountId, String key) {
		return jdbc.sql("select " + COLUMNS + " from orders where account_id = ? and idempotency_key = ?")
			.params(accountId, key)
			.query(MAPPER)
			.optional();
	}

	public Optional<Order> find(UUID id) {
		return jdbc.sql("select " + COLUMNS + " from orders where id = ?").param(id).query(MAPPER).optional();
	}

	/** Row lock for the rest of the transaction: serializes exchange events and cancels on one order. */
	public Optional<Order> findForUpdate(UUID id) {
		return jdbc.sql("select " + COLUMNS + " from orders where id = ? for update").param(id).query(MAPPER).optional();
	}

	List<Order> listByAccount(long accountId, int limit) {
		return jdbc.sql("select " + COLUMNS + " from orders where account_id = ? order by created_at desc limit ?")
			.params(accountId, limit)
			.query(MAPPER)
			.list();
	}

	void setBlocked(UUID id, long blockedPaise) {
		jdbc.sql("update orders set blocked_paise = ?, updated_at = now() where id = ?").params(blockedPaise, id).update();
	}

	void reject(UUID id, String reason) {
		jdbc.sql("update orders set status = 'REJECTED', reject_reason = ?, blocked_paise = 0, updated_at = now() where id = ?")
			.params(reason, id)
			.update();
	}

	void markCancelRequested(UUID id) {
		jdbc.sql("update orders set cancel_requested = true, updated_at = now() where id = ?").param(id).update();
	}

	public void update(UUID id, OrderStatus status, long blockedPaise, long filledQty, long filledValuePaise,
			String rejectReason) {
		jdbc.sql("""
				update orders set status = ?, blocked_paise = ?, filled_qty = ?, filled_value_paise = ?,
				                  reject_reason = coalesce(?, reject_reason), updated_at = now()
				where id = ?""")
			.params(status.name(), blockedPaise, filledQty, filledValuePaise, rejectReason, id)
			.update();
	}

}
