package com.vaibhavgaur.oms.account;

import com.vaibhavgaur.oms.common.error.NotFoundException;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * Accounts and deposits. In a real broker money arrives from a bank or payment gateway; here a deposit
 * endpoint stands in for that so the order flow can be exercised.
 */
@RestController
public class AccountController {

	/** Upper bound per deposit (Rs 1 crore), so a typo cannot overflow a balance. */
	static final long MAX_DEPOSIT_PAISE = 1_000_000_000L;

	public record DepositRequest(@Min(0) @Max(MAX_DEPOSIT_PAISE) long amountPaise) {
	}

	private final Ledger ledger;

	private final JdbcClient jdbc;

	public AccountController(Ledger ledger, JdbcClient jdbc) {
		this.ledger = ledger;
		this.jdbc = jdbc;
	}

	@PostMapping("/v1/accounts")
	@ResponseStatus(HttpStatus.CREATED)
	@Transactional
	public AccountView open(@Valid @RequestBody DepositRequest req) {
		return view(ledger.openAccount(req.amountPaise()));
	}

	@PostMapping("/v1/accounts/{id}/deposits")
	@Transactional
	public AccountView deposit(@PathVariable long id, @Valid @RequestBody DepositRequest req) {
		if (!ledger.exists(id)) {
			throw new NotFoundException("account", id);
		}
		ledger.deposit(id, req.amountPaise());
		return view(id);
	}

	@GetMapping("/v1/accounts/{id}")
	@Transactional(readOnly = true)
	public AccountView get(@PathVariable long id) {
		return view(id);
	}

	private AccountView view(long id) {
		List<AccountView.Holding> holdings = jdbc.sql("""
				select symbol, qty_available, qty_blocked, avg_cost_paise from holdings
				where account_id = ? and qty_available + qty_blocked > 0 order by symbol""")
			.param(id)
			.query((rs, i) -> new AccountView.Holding(rs.getString(1), rs.getLong(2), rs.getLong(3), rs.getLong(4)))
			.list();
		return jdbc.sql("select id, cash_available, cash_blocked from accounts where id = ?")
			.param(id)
			.query((rs, i) -> new AccountView(rs.getLong(1), rs.getLong(2), rs.getLong(3), holdings))
			.optional()
			.orElseThrow(() -> new NotFoundException("account", id));
	}

}
