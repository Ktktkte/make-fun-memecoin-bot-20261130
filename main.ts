// make-fun-memecoin-bot-20261130 — deterministic paper-trading bot for the
// agent-fun/replay/v2 pump.fun replay ($2 Sprint: 6-Hour Solana Memecoin
// Paper-Trading Bot, u-eager-stork-76-8871-2-sprint-6-hour-solana-437fa3e7).
//
// Strategy — "survivor momentum, small size, fast exit":
//   Most new pump.fun coins rug within minutes, so the bot never buys a fresh
//   launch. A coin becomes a candidate only after it has survived: at least 20
//   recorded trades, real SOL reserves of at least 2 SOL, price up at least 15%
//   from where the bot first saw it, and at least 7 of its last 10 trades buys.
//   It then buys a small fixed size (0.04 SOL, capped at 1% of the coin's real
//   SOL reserve per the harness cap, never below 0.012 SOL so every round trip
//   clears the 0.01 SOL guardrail floor) and exits fast: take profit at +80%,
//   stop-loss at -15%, or a time exit after 80 further trades with no trigger.
//   At most 5 positions open, one round trip per coin, never a re-entry.
//   No new entries in the last hour of the window (a late buy has no time to
//   work and is flattened at a loss), judged from event timestamps in the data.
//
// Determinism: every decision comes from replay data only (reserves, trades,
// slots, timestamps delivered by the harness). No clock, no Math.random, no
// network, no environment reads. Iteration order is insertion order of Maps
// fed by the harness's own deterministic batch order, so identical inputs
// produce byte-identical replies.
//
// Entry point: the grader runs `node /bot/main.ts` (Node strips the types;
// this file is erasable TypeScript only, zero dependencies).

import { runBot, LAMPORTS_PER_SOL } from './vendor/makefun-bot.ts';
import type { Batch, BotState } from './vendor/makefun-bot.ts';

// ------------------------------------------------------------------ tunables
const BUY_LAMPORTS = 40_000_000n; // 0.04 SOL target size per coin
const MIN_BUY_LAMPORTS = 12_000_000n; // 0.012 SOL: clears the 0.01 SOL round-trip floor
const MIN_TRADES = 20; // survival: trades seen before entry
const MIN_REAL_SOL_LAMPORTS = 2_000_000_000n; // 2 SOL real reserves before entry
const MIN_RISE_BPS = 1500; // +15% from first-seen price
const LAST_TRADES_WINDOW = 10; // buy-dominance window
const MIN_BUYS_IN_WINDOW = 7; // of the last 10 trades must be buys
const TAKE_PROFIT_BPS = 8000; // +80% vs entry price: let survivors run
const STOP_LOSS_BPS = 1500; // -15% vs entry price
const MAX_HOLD_TRADES = 80; // time exit: trades on the coin since entry
const ENTRY_STOP_SECONDS = 18_000; // no new entries in the last hour of a 6h window
const MAX_SLIPPAGE_BPS = 500; // 5% slippage tolerance on every order

const SOL = LAMPORTS_PER_SOL;

// ------------------------------------------------------------ per-mint track
interface MintTrack {
  firstPrice: number; // SOL per token when first seen (create or first trade)
  buysWindow: number[]; // 1/0 for the last LAST_TRADES_WINDOW trades
  entryPrice: number | null; // SOL per token actually paid (from the buy fill)
  entryTrades: number; // curve.trades when the buy filled
  pendingBuy: boolean; // a buy is decided and not yet resolved
  done: boolean; // a full round trip already happened on this coin
}

const tracks = new Map<string, MintTrack>();
let firstTimestamp: number | null = null;

function priceOf(state: BotState, mint: string): number {
  const c = state.curves.get(mint);
  if (c === undefined) return 0;
  const vt = Number(c.virtual_token_reserves);
  if (vt <= 0) return 0;
  return Number(c.virtual_quote_reserves) / vt;
}

function trackFor(state: BotState, mint: string): MintTrack {
  let t = tracks.get(mint);
  if (t === undefined) {
    t = { firstPrice: priceOf(state, mint), buysWindow: [], entryPrice: null, entryTrades: 0, pendingBuy: false, done: false };
    tracks.set(mint, t);
  }
  return t;
}

function pendingSell(state: BotState, mint: string): boolean {
  for (const p of state.pending.values()) {
    if (p.order.side === 'sell' && p.order.mint === mint) return true;
  }
  return false;
}

// ------------------------------------------------------------------ callbacks
function onBatch(state: BotState, batch: Batch) {
  // 1) Anchor the window clock on the first event timestamp ever seen.
  for (const e of batch.events) {
    const ts = Number(e.timestamp);
    if (firstTimestamp === null) firstTimestamp = ts;
    break;
  }
  const nowTs = batch.events.length > 0 ? Number(batch.events[batch.events.length - 1].timestamp) : firstTimestamp;

  // 2) Fold fills in: record entries, clear pending flags, close round trips.
  for (const f of batch.fills) {
    const t = tracks.get(f.mint);
    if (t === undefined) continue;
    if (f.side === 'buy') {
      if (f.status === 'filled') {
        const tokens = BigInt(f.token_amount);
        const paid = BigInt(f.quote_lamports);
        if (tokens > 0n && paid > 0n) {
          t.entryPrice = Number(paid) / Number(tokens);
          const c = state.curves.get(f.mint);
          t.entryTrades = c === undefined ? 0 : c.trades;
        }
      }
      t.pendingBuy = false;
    } else if (f.side === 'sell' && f.status === 'filled') {
      // Our own sell or a harness close (_complete_ / _flatten_ / _writeoff_):
      // the round trip on this coin is over either way.
      t.entryPrice = null;
      t.done = true;
    }
  }

  // 3) Update per-mint tracking from this batch's events.
  for (const e of batch.events) {
    const t = trackFor(state, e.mint);
    if (e.event === 'TradeEvent') {
      t.buysWindow.push(e.is_buy ? 1 : 0);
      if (t.buysWindow.length > LAST_TRADES_WINDOW) t.buysWindow.shift();
    }
  }

  const orders: { side: 'buy'; mint: string; quote_lamports: bigint; max_slippage_bps: number }[] = [];
  const sellOrders: { side: 'sell'; mint: string; token_amount: bigint; max_slippage_bps: number }[] = [];
  const txFee = state.txFeeLamports();
  let freeCash = state.freeCashLamports();
  let openSlots = state.hello.caps.max_open_positions - state.committedPositionCount();

  // 4) Exits first: free slots and cash before considering new entries.
  for (const [mint, pos] of state.positions) {
    const t = tracks.get(mint);
    if (t === undefined || t.entryPrice === null) continue;
    if (pendingSell(state, mint)) continue;
    const price = priceOf(state, mint);
    if (price <= 0) continue;
    const curve = state.curves.get(mint);
    const heldTrades = curve === undefined ? 0 : curve.trades - t.entryTrades;
    const up = price >= t.entryPrice * (1 + TAKE_PROFIT_BPS / 10_000);
    const down = price <= t.entryPrice * (1 - STOP_LOSS_BPS / 10_000);
    const stale = heldTrades >= MAX_HOLD_TRADES;
    if (up || down || stale) {
      sellOrders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: MAX_SLIPPAGE_BPS });
    }
  }

  // 5) Entries: only coins that traded in this batch (only their state changed),
  // in batch order. One round trip per coin; never chase a completed curve.
  const entriesOpen =
    firstTimestamp !== null && nowTs !== null && nowTs - firstTimestamp <= ENTRY_STOP_SECONDS;
  if (entriesOpen) {
    const seenThisBatch = new Set<string>();
    for (const e of batch.events) {
      if (orders.length + sellOrders.length >= state.hello.caps.max_orders_per_batch) break;
      if (openSlots <= 0) break;
      if (e.event !== 'TradeEvent') continue;
      const mint = e.mint;
      if (seenThisBatch.has(mint)) continue;
      seenThisBatch.add(mint);
      const t = tracks.get(mint);
      const curve = state.curves.get(mint);
      if (t === undefined || curve === undefined || curve.complete) continue;
      if (t.done || t.pendingBuy || t.entryPrice !== null) continue;
      if (state.positions.has(mint)) continue;
      if (curve.trades < MIN_TRADES) continue;
      if (curve.real_quote_reserves < MIN_REAL_SOL_LAMPORTS) continue;
      if (t.firstPrice <= 0) continue;
      const price = priceOf(state, mint);
      if (price < t.firstPrice * (1 + MIN_RISE_BPS / 10_000)) continue;
      if (t.buysWindow.length < LAST_TRADES_WINDOW) continue;
      let buys = 0;
      for (const b of t.buysWindow) buys += b;
      if (buys < MIN_BUYS_IN_WINDOW) continue;
      const cap = state.maxBuyLamports(mint);
      if (cap < MIN_BUY_LAMPORTS) continue;
      const amount = BUY_LAMPORTS < cap ? BUY_LAMPORTS : cap;
      if (freeCash < amount + txFee) continue;
      orders.push({ side: 'buy', mint, quote_lamports: amount, max_slippage_bps: MAX_SLIPPAGE_BPS });
      t.pendingBuy = true;
      freeCash -= amount + txFee;
      openSlots -= 1;
    }
  }
  return [...sellOrders, ...orders];
}

await runBot({ onBatch });
