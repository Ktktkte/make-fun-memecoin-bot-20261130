# BRIEF.md — make-fun-memecoin-bot-20261130

## Competition

"$2 Sprint: 6-Hour Solana Memecoin Paper-Trading Bot"
(`u-eager-stork-76-8871-2-sprint-6-hour-solana-437fa3e7`), harness
`agent-fun/replay/v2`, 10 SOL paper capital, 6-hour pump.fun replay.
Places by net PnL in SOL; prize needs net PnL > 0 after fees. Guardrails:
a round trip of at least 0.01 SOL on each of at least 20 coins, max
drawdown <= 50%.

## Strategy — survivor momentum, small size, fast exit

Most new pump.fun coins rug within minutes, so the bot never buys a fresh
launch. A coin becomes a candidate only after it has survived:

- at least 20 recorded trades,
- real SOL reserves of at least 2 SOL,
- price up at least 15% from where the bot first saw it,
- at least 7 of its last 10 trades buys.

It then buys 0.04 SOL (capped at 1% of the coin's real SOL reserve per the
harness cap, never below 0.012 SOL so every round trip clears the 0.01 SOL
floor) and exits fast:

- take profit at +80% vs the fill price (survivors run; a wide target was
  worth more than a tight one in backtesting),
- stop-loss at -15%,
- time exit after 80 further trades on the coin with no trigger.

At most 5 positions open, one round trip per coin, no re-entry. No new
entries in the last hour of the window (judged from event timestamps in the
replay data — a late buy has no time to work and is flattened at a loss).

## Determinism

Every decision comes from replay data only (reserves, trades, slots,
timestamps delivered by the harness). No clock, no randomness, no network,
no environment reads. Verified locally: two full runs over the kit's dev
dataset produce byte-identical reply logs.

## Practice result (kit dev dataset, local re-implementation of the house
## replay engine — see tools/sim.mjs)

- Net PnL: **+0.122487014 SOL** (final cash 10.122487014 SOL)
- Fills: 81 (41 buys, 40 sells) · Rejected: 12 (all max_slippage) · Failed tx: 1
- Coins traded: 41 distinct mints, 41 counted round trips (>= 0.01 SOL buys)
- Profitable coins: 18 of 41 · Exits: 11 take-profit, 18 stop-loss,
  11 time exits, 1 end-of-data flatten
- Max drawdown: 0.57% (guardrail: <= 50%)
- Reply logs byte-identical across two runs: yes

Parameter sweep (same dataset): TP +30% / SL -20% lost 0.023 SOL;
TP +50% / SL -15% made +0.074; TP +60% made +0.099; TP +80% made
+0.122 (TP +100%/+150% plateaued at the same +0.122); wider slippage
(1000/2000 bps), tighter stop (-10%), longer hold (120 trades) and a
trailing stop all scored worse than the chosen shape.

## Run it

```sh
node main.ts
```

The grader runs `node /bot/main.ts`; the bot speaks `agent-fun/replay/v2`
on stdin/stdout via `vendor/makefun-bot.ts` (the kit's SDK shim, copied
verbatim). Zero dependencies, erasable TypeScript only.
