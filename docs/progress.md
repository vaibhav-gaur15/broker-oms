# Progress

Status of this repo, newest first. CI numbers are only ever copied from CI runs, never estimated.

## 2026-12-17

**State:** unit and end-to-end tests pass in CI (commit `9dc8e41`). The k6 load test with the new topic
setup was still running when this was written; the README's Performance section stays empty until it
passes.

### Found and fixed through CI

1. **Commands stuck on partitions nobody read (the real bug).** In docker compose the exchange simulator
   started before the OMS, subscribed to `orders.commands`, and the broker auto-created that topic with
   1 partition. The OMS then raised it to 6, but the exchange's consumer does not refresh its metadata for
   up to 5 minutes, so commands on partitions 1-5 went unread. CI showed it: 6,365 commands published, only
   988 reached the exchange, 4,919 orders left `PENDING`.
   Fix (`9dc8e41`): every topic and its partition count is declared once (`Topics.declarations()`) and
   registered by both apps at startup; broker auto-create is turned off in compose, so a missing
   declaration now fails loudly instead of silently creating a 1-partition topic.
2. **The load-test gate was too lenient.** It checked the ledger invariants (which held) but not orders
   that were never acknowledged, so the run above passed. It now fails if any order is still `PENDING`
   after the drain wait, and it reports Kafka consumer lag per group (`19f2d63`).
3. **The end-to-end test was not testing what it claimed.** Settings passed with
   `SpringApplicationBuilder.properties()` are defaults that `exchange.yml` overrides, so the 20% duplicate
   rate, 5% reject rate and fast ticks were silently ignored. They are now command-line args, which win
   (`343e315`). Duplicates skipped in a local run went from 21 to ~100.
4. **Diagnostics.** A stuck end-to-end run now reports where events stopped (outbox depth, events applied
   by type, exchange events sent by type, dead-lettered count), and CI surfaces that line
   (`958cc79`, `fdd3955`). New metric `oms.events.dead_lettered` for alerting.

### Still to do

- Confirm the load test passes in CI with the topic fix, then fill the README Performance section from
  that run.
- Watch the end-to-end test for the flaky `PENDING:8` seen on two earlier CI runs; if it returns, the
  diagnostics line says where events stopped.
- Add a broker-oms card to the portfolio site once the numbers are in.
