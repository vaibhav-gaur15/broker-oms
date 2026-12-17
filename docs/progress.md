# Progress

Status of this repo, newest first. CI numbers are only ever copied from CI runs, never estimated.

## 2026-12-17

**State:** CI fully green on commit `e81253e`, load test included
([run 49982709150](https://github.com/vaibhav-gaur15/broker-oms/actions/runs/49982709150)): all 7,225
commands reached the exchange and were acknowledged, 0 orders left `PENDING`, ledger invariants hold.
README Performance section filled from that run.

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

- Watch the end-to-end test for the flaky `PENDING:8` seen on two earlier CI runs; if it returns, the
  diagnostics line says where events stopped.
- Added to the portfolio site (2026-12-17).
