package com.vaibhavgaur.oms.order;

import com.vaibhavgaur.oms.IntegrationTest;
import com.vaibhavgaur.oms.account.Ledger;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/** The HTTP contract: status codes, the idempotency headers, and problem+json errors. */
class OrderApiTest extends IntegrationTest {

	@Autowired
	MockMvc mvc;

	@Autowired
	Ledger ledger;

	@Test
	void placeThenReplay() throws Exception {
		long acct = ledger.openAccount(1_000_000);
		String body = """
				{"symbol":"ALPHA","side":"BUY","type":"LIMIT","qty":4,"limitPricePaise":25000}""";

		place(acct, "api-key-0001", body).andExpect(status().isCreated())
			.andExpect(header().string("Idempotent-Replayed", "false"))
			.andExpect(jsonPath("$.status").value("PENDING"))
			.andExpect(jsonPath("$.limitPricePaise").value(25000));

		place(acct, "api-key-0001", body).andExpect(status().isOk())
			.andExpect(header().string("Idempotent-Replayed", "true"));

		mvc.perform(get("/v1/accounts/{id}", acct))
			.andExpect(jsonPath("$.cashAvailablePaise").value(900_000))
			.andExpect(jsonPath("$.cashBlockedPaise").value(100_000));
	}

	@Test
	void sameKeyDifferentBodyIs422() throws Exception {
		long acct = ledger.openAccount(1_000_000);
		place(acct, "api-key-0002", """
				{"symbol":"ALPHA","side":"BUY","type":"LIMIT","qty":1,"limitPricePaise":25000}""")
			.andExpect(status().isCreated());
		place(acct, "api-key-0002", """
				{"symbol":"ALPHA","side":"BUY","type":"LIMIT","qty":2,"limitPricePaise":25000}""")
			.andExpect(status().isUnprocessableContent());
	}

	@Test
	void missingIdempotencyKeyIs400() throws Exception {
		long acct = ledger.openAccount(1_000);
		mvc.perform(post("/v1/accounts/{id}/orders", acct).contentType(MediaType.APPLICATION_JSON).content("""
				{"symbol":"ALPHA","side":"BUY","type":"LIMIT","qty":1,"limitPricePaise":100}"""))
			.andExpect(status().isBadRequest());
	}

	@Test
	void limitOrderWithoutPriceIs400WithTheReason() throws Exception {
		long acct = ledger.openAccount(1_000);
		place(acct, "api-key-0003", """
				{"symbol":"ALPHA","side":"BUY","type":"LIMIT","qty":1}""")
			.andExpect(status().isBadRequest())
			.andExpect(jsonPath("$.errors.limitPriceConsistent").exists());
	}

	@Test
	void anotherAccountsOrderIs404() throws Exception {
		long owner = ledger.openAccount(1_000_000);
		long other = ledger.openAccount(1_000_000);
		String id = com.jayway.jsonpath.JsonPath.read(place(owner, "api-key-0004", """
				{"symbol":"ALPHA","side":"BUY","type":"LIMIT","qty":1,"limitPricePaise":100}""")
			.andReturn().getResponse().getContentAsString(), "$.id");

		mvc.perform(get("/v1/accounts/{a}/orders/{o}", other, id)).andExpect(status().isNotFound());
		mvc.perform(post("/v1/accounts/{a}/orders/{o}/cancel", other, id)).andExpect(status().isNotFound());
		mvc.perform(post("/v1/accounts/{a}/orders/{o}/cancel", owner, id)).andExpect(status().isAccepted())
			.andExpect(jsonPath("$.cancelRequested").value(true));
	}

	@Test
	void unknownAccountIs404() throws Exception {
		place(999_999_999L, "api-key-0005", """
				{"symbol":"ALPHA","side":"BUY","type":"LIMIT","qty":1,"limitPricePaise":100}""")
			.andExpect(status().isNotFound());
	}

	private ResultActions place(long acct, String key, String body) throws Exception {
		return mvc.perform(post("/v1/accounts/{id}/orders", acct).header("Idempotency-Key", key)
			.contentType(MediaType.APPLICATION_JSON)
			.content(body));
	}

}
