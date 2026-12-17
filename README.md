# broker-oms

Order management for a retail stock broker. It takes buy and sell orders from a mobile app, blocks the
customer's cash or shares, sends each order to the exchange over Kafka, and applies the exchange's
acknowledgements, fills, cancels and rejects back onto orders, cash and holdings.

The point of this repo is the guarantees, which are tested rather than assumed:

- **A retried request never places a second order.** Mobile clients on a bad network retry; the
  `Idempotency-Key` is enforced by a unique index, so this holds even for two retries arriving in the
  same millisecond.
- **Money is never spent twice or lost.** Cash and shares are blocked with one conditional `UPDATE`,
  every movement is journaled, and seven invariants reconcile balances against the journal and the
  open orders. CI runs a load test and then fails the build if any of them is off by a single paisa.
- **Every exchange event is applied exactly once.** Kafka delivers at least once, and the simulated
  exchange sends duplicates on purpose. The event id is recorded in the same transaction as its effects.
- **The exchange hears about an order if, and only if, the order is committed.** A transactional outbox,
  not a Kafka send inside the database transaction.

## Architecture

```mermaid
flowchart LR
    client[Mobile app] -- "POST /v1/accounts/{id}/orders\nIdempotency-Key" --> api

    subgraph oms[OMS - Spring Boot]
        api[OrderController] --> svc[OrderService]
        relay[OutboxRelay]
        handler[ExchangeEventHandler]
        book[PriceBook]
    end

    svc -- "one transaction:\norder + block + journal + outbox" --> pg[(Postgres)]
    relay -- "claim rows\nFOR UPDATE SKIP LOCKED" --> pg
    relay -- "orders.commands\nkey = order id" --> kafka{{Kafka}}
    kafka --> exch[Exchange simulator]
    exch -- "exchange.events\nACK / FILL / CANCELLED / REJECTED" --> kafka
    exch -- market.ticks --> kafka
    kafka --> handler
    kafka --> book
    handler -- "one transaction:\nprocessed_events + order + cash + holdings" --> pg
    handler -. "unappliable events" .-> dlt[(exchange.events-dlt)]
```

The exchange simulator is the same image started with `APP_ROLE=exchange`. It keeps a book per symbol,
moves prices on a random walk, fills crossing orders a random part at a time, rejects 1% of orders,
and **sends 5% of its events twice**.

## The order path

1. **Place** (`OrderService.place`, one transaction):
   - insert the order with `ON CONFLICT (account_id, idempotency_key) DO NOTHING`. If the key exists,
     return the stored order (`200`, `Idempotent-Replayed: true`), or `422` if the body differs.
   - block cash (`qty × limit price`) or shares with a conditional `UPDATE ... WHERE available >= x`.
     If there isn't enough, the order is stored as `REJECTED` so a retry gets the same answer.
   - write a `BLOCK` journal entry and a `NEW` command to the outbox.
2. **Relay** (`OutboxRelay`): claims up to 500 rows, sends them to Kafka (`acks=all`), waits for all
   acknowledgements, deletes the rows. Commands are keyed by order id, so NEW and CANCEL for one order
   stay in order on one partition.
3. **Apply** (`ExchangeEventHandler`, one transaction per event): insert the event id into
   `processed_events` (a duplicate stops here), lock the order row, then:
   - `ACK`: PENDING to OPEN.
   - `FILL` (buy): release `q × limit` from the block, debit `q × price`, add shares and update the
     average cost. The difference is price improvement, and it goes back to available cash.
   - `FILL` (sell): remove the blocked shares, credit `q × price`.
   - `CANCELLED` / `REJECTED`: release whatever is still blocked for the unfilled quantity.
4. **Cancel** (`POST .../cancel`, `202`): sets `cancel_requested` and sends CANCEL. Nothing is released
   yet; the exchange may already have filled part of the order, and only its CANCELLED event says how much
   was left.

## Decisions and trade-offs

| Decision | Why | Cost |
|---|---|---|
| Money as `bigint` paise, quantities as whole shares | No rounding errors in balances; the database checks `>= 0` | Average cost is rounded down to the paisa (documented in `Ledger.addShares`) |
| Conditional `UPDATE` instead of `SELECT ... FOR UPDATE` then `UPDATE` | The check and the change are one atomic statement; no read-modify-write race and no lock held across a round trip | The caller only learns "not enough", not the current balance |
| Idempotency by unique index, not a cache | Survives restarts and holds across instances; a concurrent duplicate waits on the index and then sees the committed row | One extra index write per order |
| Store rejected orders instead of returning an error | A retry of a rejected request gets the same rejection, not a different outcome because money arrived in between | Rejected rows take space |
| Transactional outbox | No order without a command, and no command without an order | Up to one poll interval (20 ms) of extra latency; an extra table |
| `processed_events` in the same transaction as the effects | Exactly-once effects on top of at-least-once delivery, with no Kafka transactions | One insert per event; the table grows (a real system would expire old ids) |
| Market orders sent as protected limit orders (last price ± 3%) | The OMS knows exactly how much to block, and a fast market cannot fill at any price | Can fail to fill in a market that moves more than 3% |
| Retry transient listener errors forever; unappliable events go to a dead-letter topic | A fill is never dropped because the database blinked; a contradictory event does not block its partition | A stuck partition needs an alert on consumer lag (exported to Prometheus) |
| JDBC (`JdbcClient`) instead of JPA | The ledger is a handful of exact SQL statements; seeing them is the point | More hand-written mapping |
| Java/Spring Boot | The stack I can defend line by line | A matching engine in production would more likely be Rust or C++; the OMS around it is a good fit for the JVM |

## Failure modes

| What happens | What the system does |
|---|---|
| Client retries a request (same key, same body) | Same order returned, `Idempotent-Replayed: true`, nothing blocked twice |
| Client reuses a key for a different order | `422`, nothing changes |
| Two retries arrive at the same moment | The second insert waits on the unique index, then returns the first order (tested with 16 threads) |
| Kafka is down when an order is placed | The order commits; its command waits in the outbox and goes out when Kafka is back |
| OMS dies after Kafka accepted a batch, before deleting it | The batch is sent again; the exchange ignores a NEW it has seen |
| Exchange sends an event twice | The second copy finds its id in `processed_events` and changes nothing |
| Database error while applying an event | The transaction rolls back and the event is retried with backoff (up to 10 s apart), in order |
| Event contradicts its order (fill larger than what is left, price beyond the limit) | Rolled back and sent to `exchange.events-dlt`; the partition moves on |
| CANCEL overtakes its NEW (possible with several OMS instances) | The exchange remembers the cancel and cancels the order when NEW arrives |
| Cancel arrives after the order filled | `409` from the API; the exchange ignores a late CANCEL |

## Invariants

`GET /internal/invariants` checks all of these in one `REPEATABLE READ` snapshot, so they hold even while
orders are flowing. Each check counts rows that break it; all must be zero.

| Check | Rule |
|---|---|
| `cash_available_matches_journal` | available = deposits − blocks + releases − buy debits + sell credits |
| `cash_blocked_matches_journal` | blocked = blocks − releases |
| `cash_blocked_matches_open_buys` | blocked cash = sum of what each buy order still holds |
| `terminal_orders_hold_nothing` | filled, cancelled and rejected orders hold no cash |
| `buy_block_matches_unfilled_qty` | an open buy holds exactly `(qty − filled) × limit price` |
| `shares_blocked_match_open_sells` | blocked shares = unfilled quantity of open sells |
| `shares_match_net_fills` | shares held = shares bought − shares sold, per symbol |

## Performance

<!-- Filled from the CI "Load test (k6) and reconciliation" job. Never estimated. -->

Measured in CI ([run 49982709150](https://github.com/vaibhav-gaur15/broker-oms/actions/runs/49982709150),
commit `e81253e`), on a shared GitHub runner with the OMS container limited to 2 CPUs / 1 GB and Postgres,
Kafka and the exchange simulator on the same machine. k6, 60 s at a constant 200 iterations/s: market and
limit buys and sells across 200 accounts, some requests retried with the same Idempotency-Key, reads and
cancels. The exchange simulator sends 5% of its events twice and rejects 1% of orders.

| | |
|---|---|
| requests | 12,657 (207/s), 0% failed |
| place order (`POST /v1/accounts/{id}/orders`) p50 / p95 | 2.85 ms / 17.32 ms (all requests p95 15.71 ms) |
| retried Idempotency-Keys | 0 answered with a different order |
| orders sent to the exchange | 7,225, every one acknowledged (0 left `PENDING`) |
| exchange events applied | 21,276, plus 1,101 duplicates recognised and skipped |
| outcome | 6,401 filled, 1,201 rejected, 75 cancelled, 507 still resting on the book |
| ledger invariants after the run | all 7 hold: cash and shares match the journal, blocks match open orders |

Sells the account could not cover (1,137) were refused by the OMS before reaching the exchange; that is
the risk check working, not an error.

## Run it

Everything (Postgres, Kafka, exchange simulator, OMS, Prometheus, Grafana) with Docker:

```bash
docker compose up -d --build --wait app
```

```bash
# Open an account with Rs 1,00,000 (amounts are in paise)
curl -s -X POST localhost:8080/v1/accounts -H 'Content-Type: application/json' -d '{"amountPaise": 10000000}'

# Buy 5 ALPHA at market; run it twice to see the idempotent replay
curl -si -X POST localhost:8080/v1/accounts/1/orders -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: my-first-order-1' -d '{"symbol":"ALPHA","side":"BUY","type":"MARKET","qty":5}'

curl -s localhost:8080/v1/accounts/1            # cash and holdings
curl -s localhost:8080/v1/accounts/1/orders     # order history
curl -s localhost:8080/internal/invariants      # reconciliation
```

Load test (needs [k6](https://k6.io)), then reconcile:

```bash
k6 run -e BASE_URL=http://localhost:8080 -e TARGET_RPS=200 loadtest/orders.js
curl -s localhost:8080/internal/invariants
```

Grafana is on http://localhost:3000 (dashboard "Broker OMS"), Prometheus on http://localhost:9090.

Tests need only Java 17. They start real Postgres 17 binaries in-process and an in-JVM Kafka broker, so
they run the same with or without Docker:

```bash
./mvnw verify
```

The end-to-end test runs the exchange simulator in the same JVM with 20% duplicated events and 5%
random rejects, places buys and then sells from 8 threads with client retries and cancels, waits for every
order to settle, and checks every invariant.

## Layout

```
src/main/java/com/vaibhavgaur/
  oms/
    account/   Ledger (every cash and share movement), AccountController
    order/     OrderService (place, cancel), ExchangeEventHandler (apply events), OrderController
    outbox/    Outbox (write in the caller's transaction), OutboxRelay (publish to Kafka)
    market/    PriceBook (last price from ticks), QuoteController
    events/    Kafka topics, message records, error handling and dead-letter topic
    ops/       InvariantsController (reconciliation)
  exchange/    ExchangeSimulatorApplication, ExchangeSimulator
src/main/resources/db/migration/V1__init.sql   schema, constraints and the reasons for them
loadtest/orders.js                             k6 scenario
ops/                                           Prometheus and Grafana provisioning
```

## Not in scope

Authentication (the account id is in the path; a real API takes it from the session), market hours and
holidays, exchange connectivity protocols (FIX), T+1 settlement and contract notes, charges and taxes, and
corporate actions. Each of them sits around this core without changing it.
