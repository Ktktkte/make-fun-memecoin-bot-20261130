// Local backtest for the pump.fun replay bot: a small, dependency-free
// re-implementation of the house replay engine's documented semantics
// (agent-fun/replay/v2) — see the kit's sim/engine.ts + sim/curve.ts —
// used ONLY to validate this entry locally. It is not part of the graded bot
// (the grader runs `node main.ts` against the house engine).
//
// Usage (from the entry dir):
//   node tools/sim.mjs [--runs 2] [--max-batches N]
// It spawns `node main.ts`, feeds it the kit's dev dataset slot by slot,
// resolves orders at decided_slot + 2 with the bonding-curve math, fees
// (95 + 30 bps), 105,000-lamport tx fees, a seeded 2% failed-tx draw, the
// 1%-of-real-reserve buy cap, 5 open positions, completion closes and the
// end-of-data flatten, then prints net PnL, fills, distinct coins, counted
// round trips (>= 0.01 SOL buys), max drawdown, and whether the two runs'
// reply logs are byte-identical.

import { spawn } from 'node:child_process';
import { createReadStream } from 'node:fs';
import { createGunzip } from 'node:zlib';
import { createHash } from 'node:crypto';
import readline from 'node:readline';
import { fileURLToPath } from 'node:url';
import path from 'node:path';

const ENTRY_DIR = path.dirname(path.dirname(fileURLToPath(import.meta.url)));
const KIT = process.env.MAKEFUN_KIT ??
  path.resolve(ENTRY_DIR, '..', '..', 'kits', 'u-eager-stork-76-8871-2-sprint-6-hour-solana-437fa3e7');

const LAMPORTS_PER_SOL = 1_000_000_000n;
const CAPITAL = 10_000_000_000n;
const LATENCY = 2;
const TX_FEE = 105_000n; // base 5,000 + priority 100,000
const PROTOCOL_BPS = 95n;
const CREATOR_BPS = 30n;
const FAILED_TX_BPS = 200;
const MAX_OPEN = 5;
const MAX_ORDER_BPS = 100; // 1% of real quote reserves, per mint per reply
const MAX_ORDERS_PER_BATCH = 16;
const SEED = '1';
const SAMPLE = { modulus: 16, residue: 15 };
const MIN_ROUND_TRIP_BUY = 10_000_000n; // 0.01 SOL

const BPS = 10_000n;
const ceilDiv = (a, b) => (a + b - 1n) / b;
const feeOf = (amount, bps) => ceilDiv(amount * bps, BPS);
// Buy exact-in: tokens out for quote q against reserves {vq, vt}.
const buyTokensOut = (q, s) => (q <= 1n ? 0n : ((q - 1n) * s.vt) / (s.vq + q - 1n));
// Sell t tokens: quote out before fees.
const sellQuoteOut = (t, s) => (t * s.vq) / (s.vt + t);
function exactInSplit(spendable, feeBps, creatorBps) {
  const net0 = (spendable * BPS) / (BPS + feeBps + creatorBps);
  const fee = feeOf(net0, feeBps);
  const creatorFee = feeOf(net0, creatorBps);
  const over = net0 + fee + creatorFee > spendable ? net0 + fee + creatorFee - spendable : 0n;
  return { q: net0 - over, fee, creatorFee };
}
function mintSampleHash(mint) {
  return BigInt(`0x${createHash('sha256').update(mint, 'utf8').digest('hex')}`);
}
function inUniverse(create) {
  if (create.quote_mint !== '11111111111111111111111111111111') return false;
  if (create.is_mayhem_mode || create.is_cashback_enabled) return false;
  return mintSampleHash(create.mint) % BigInt(SAMPLE.modulus) === BigInt(SAMPLE.residue);
}
function txFails(clientId) {
  const h = createHash('sha256').update(`fail|${SEED}|${clientId}`).digest('hex');
  return parseInt(h.slice(0, 8), 16) % 10_000 < FAILED_TX_BPS;
}

// ---------------------------------------------------------------- dataset
async function loadDataset() {
  const events = [];
  for (const part of ['part-00000.ndjson.gz', 'part-00001.ndjson.gz', 'part-00002.ndjson.gz']) {
    const rl = readline.createInterface({
      input: createReadStream(path.join(KIT, 'dataset', 'events', part)).pipe(createGunzip()),
      crlfDelay: Infinity,
    });
    for await (const line of rl) {
      if (line) events.push(JSON.parse(line));
    }
  }
  // Universe membership is decided by each mint's CreateEvent.
  const member = new Set();
  for (const e of events) if (e.event === 'CreateEvent' && inUniverse(e)) member.add(e.mint);
  const kept = events.filter((e) => member.has(e.mint));
  kept.sort((a, b) => a.slot - b.slot || (a.mint < b.mint ? -1 : a.mint > b.mint ? 1 : 0) || a.chain_seq - b.chain_seq);
  return kept;
}

// ---------------------------------------------------------------- one run
async function runOnce(events, maxBatches) {
  // Per-slot event lists.
  const bySlot = new Map();
  for (const e of events) {
    let list = bySlot.get(e.slot);
    if (list === undefined) { list = []; bySlot.set(e.slot, list); }
    list.push(e);
  }
  const slots = [...bySlot.keys()].sort((a, b) => a - b);
  const endSlot = slots[slots.length - 1];

  // Recorded reserves per mint, from the chain log (no bot impact).
  const rec = new Map(); // mint -> {vq, vt, rq, rt, slot, lastFee, lastCreator, complete, lastTradeReserves}
  const offset = new Map(); // mint -> {q, t} net bot flow into the curve
  let cash = CAPITAL;
  const positions = new Map(); // mint -> {tokens, cost}
  const pending = []; // {order, decidedSlot, resolveSlot, snapshot}
  const replyLog = [];
  let fillsSent = 0;
  let rejected = 0;
  const rejectReasons = {};
  let failed = 0;
  const perMint = new Map(); // mint -> {bought, trips, pnl}
  const equity = [CAPITAL];
  let peak = CAPITAL;
  let maxDdNum = 0n; // (peak - equity) tracked in lamports over peak
  let maxDd = 0;
  let batchesSent = 0;
  let closeN = 0;

  function effReserves(mint) {
    const r = rec.get(mint);
    if (r === undefined) return null;
    const o = offset.get(mint) ?? { q: 0n, t: 0n };
    let scale = 1n;
    // Scale the shift down so no real reserve goes below zero (integer scale
    // in millionths, matching the engine's "largest share that fits").
    const SCALE = 1_000_000n;
    let s = SCALE;
    if (o.t > 0n && r.rt - o.t < 0n) s = s < (r.rt * SCALE) / o.t ? s : (r.rt * SCALE) / o.t;
    if (o.q < 0n && r.rq + o.q < 0n) s = s < (r.rq * SCALE) / -o.q ? s : (r.rq * SCALE) / -o.q;
    const q = (o.q * s) / SCALE;
    const t = (o.t * s) / SCALE;
    return { vq: r.vq + q, vt: r.vt - t, rq: r.rq + q, rt: r.rt - t };
  }
  function markValue(mint, tokens) {
    const s = effReserves(mint);
    if (s === null || tokens === 0n) return 0n;
    const q = sellQuoteOut(tokens, s);
    const proceeds = q - feeOf(q, PROTOCOL_BPS) - feeOf(q, CREATOR_BPS);
    return proceeds > 0n ? proceeds : 0n;
  }
  function recordEquity() {
    let eq = cash;
    for (const [mint, p] of positions) eq += markValue(mint, p.tokens);
    equity.push(eq);
    if (eq > peak) peak = eq;
    const dd = peak > 0n ? Number(((peak - eq) * 1_000_000n) / peak) / 1_000_000 : 0;
    if (dd > maxDd) maxDd = dd;
  }
  function mintStats(mint) {
    let st = perMint.get(mint);
    if (st === undefined) { st = { bought: 0n, trips: 0, pnl: 0n, openBought: 0n, open: false, openPrice: 0, exits: { tp: 0, sl: 0, timeout: 0, complete: 0, flatten: 0, writeoff: 0 } }; perMint.set(mint, st); }
    return st;
  }
  function applyClose(mint, slot, kind) {
    // Close at the mint's last trade's post-trade reserves (offset-shifted).
    const p = positions.get(mint);
    if (p === undefined) return null;
    const r = rec.get(mint);
    const s = effReserves(mint);
    const feeBps = r !== undefined ? r.lastFee : PROTOCOL_BPS;
    const creatorBps = r !== undefined ? r.lastCreator : CREATOR_BPS;
    let proceeds = 0n;
    if (s !== null && p.tokens > 0n) {
      const q = sellQuoteOut(p.tokens, s);
      proceeds = q - feeOf(q, feeBps) - feeOf(q, creatorBps);
    }
    const st = mintStats(mint);
    const fill = {
      client_id: `_${kind}_${++closeN}`,
      mint, side: 'sell', status: 'filled', reason: null,
      decided_slot: slot, slot,
      quote_lamports: '0', token_amount: p.tokens.toString(),
      fee_lamports: '0', tx_fee_lamports: '0', fee_fallback: false,
    };
    if (proceeds - TX_FEE <= 0n) {
      // Write-off: tokens abandoned, nothing paid.
      fill.client_id = `_writeoff_${closeN}`;
      fill.quote_lamports = '0';
      st.pnl -= p.cost;
      st.exits.writeoff++;
      if (st.open && st.openBought >= MIN_ROUND_TRIP_BUY) st.trips += 1;
      st.open = false; st.openBought = 0n;
    } else {
      cash += proceeds - TX_FEE;
      fill.quote_lamports = (proceeds - TX_FEE).toString();
      fill.fee_lamports = (feeOf(sellQuoteOut(p.tokens, s), feeBps) + feeOf(sellQuoteOut(p.tokens, s), creatorBps)).toString();
      fill.tx_fee_lamports = TX_FEE.toString();
      st.pnl += proceeds - TX_FEE - p.cost;
      st.exits[kind === 'complete' ? 'complete' : 'flatten']++;
      if (st.open && st.openBought >= MIN_ROUND_TRIP_BUY) st.trips += 1;
      st.open = false; st.openBought = 0n;
    }
    const o = offset.get(mint) ?? { q: 0n, t: 0n };
    const qOut = s !== null ? sellQuoteOut(p.tokens, s) : 0n;
    offset.set(mint, { q: o.q - qOut, t: o.t - p.tokens });
    positions.delete(mint);
    return fill;
  }

  const bot = spawn('node', [process.env.BOT_MAIN ?? 'main.ts'], { cwd: ENTRY_DIR, stdio: ['pipe', 'pipe', 'pipe'] });
  let stderr = '';
  bot.stderr.on('data', (d) => { stderr += d; });
  const botLines = readline.createInterface({ input: bot.stdout, crlfDelay: Infinity });
  const lineQueue = [];
  const lineWaiters = [];
  botLines.on('line', (line) => {
    if (lineWaiters.length > 0) lineWaiters.shift()(line);
    else lineQueue.push(line);
  });
  const nextLine = () => lineQueue.length > 0 ? Promise.resolve(lineQueue.shift()) : new Promise((r) => lineWaiters.push(r));
  const writeLine = (text) => new Promise((resolve, reject) => {
    if (!bot.stdin.write(text + '\n', (err) => (err ? reject(err) : resolve()))) bot.stdin.once('drain', resolve);
  });

  const hello = {
    type: 'hello', protocol: 'agent-fun/replay/v2', seed: SEED,
    universe: { program: '6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P', quote: 'SOL', mayhem: 'excluded', exclude_cashback: true, sample: SAMPLE },
    capital: { lamports: CAPITAL.toString() },
    caps: { max_open_positions: MAX_OPEN, max_order_bps_of_real_reserve: MAX_ORDER_BPS, max_orders_per_batch: MAX_ORDERS_PER_BATCH, shorts: false, leverage: false },
    latency_slots: LATENCY,
    fees: { protocol_bps_fallback: 95, creator_bps_fallback: 30, base_fee_lamports: '5000', priority_fee_lamports: '100000', failed_tx_bps: FAILED_TX_BPS },
  };
  await writeLine(JSON.stringify(hello));

  const queuedFills = []; // fills resolved, waiting for the next batch
  let seq = 0;

  function resolveOrders(slot) {
    // Resolve every pending order whose fill slot is this slot.
    for (let i = pending.length - 1; i >= 0; i--) {
      const po = pending[i];
      if (po.resolveSlot !== slot) continue;
      pending.splice(i, 1);
      const { order } = po;
      const r = rec.get(order.mint);
      const base = {
        client_id: order.client_id, mint: order.mint, side: order.side,
        decided_slot: po.decidedSlot, slot,
        quote_lamports: '0', token_amount: '0',
        fee_lamports: '0', tx_fee_lamports: '0', fee_fallback: false,
      };
      const reject = (reason) => { rejected++; rejectReasons[reason] = (rejectReasons[reason] ?? 0) + 1; queuedFills.push({ ...base, status: 'rejected', reason }); };
      if (r === undefined || r.complete) { reject(r === undefined ? 'not_in_universe' : 'token_complete'); continue; }
      const s = effReserves(order.mint);
      if (s === null) { reject('not_in_universe'); continue; }
      const feeBps = r.lastFee ?? PROTOCOL_BPS;
      const creatorBps = r.lastCreator ?? CREATOR_BPS;
      if (order.side === 'buy') {
        const spend = BigInt(order.quote_lamports);
        if (spend === 0n) { reject('zero_amount'); continue; }
        if (!positions.has(order.mint)) {
          const committed = new Set(positions.keys());
          for (const q of pending) if (q.order.side === 'buy') committed.add(q.order.mint);
          if (committed.size >= MAX_OPEN) { reject('max_open_positions'); continue; }
        }
        const split = exactInSplit(spend, feeBps, creatorBps);
        let t = buyTokensOut(split.q, s);
        let q = split.q; let fee = split.fee; let creatorFee = split.creatorFee;
        if (t > s.rt) {
          t = s.rt;
          if (t === 0n) { reject('zero_amount'); continue; }
          q = (t * s.vq) / (s.vt - t) + 1n;
          fee = feeOf(q, feeBps); creatorFee = feeOf(q, creatorBps);
        }
        if (t === 0n) { reject('zero_amount'); continue; }
        // Slippage vs the decision-time snapshot.
        const expT = buyTokensOut(po.snapshotSplit.q, po.snapshot);
        if (expT > 0n && t * 10_000n < expT * BigInt(10_000 - order.max_slippage_bps)) { reject('max_slippage'); continue; }
        if (cash < spend + TX_FEE) { reject('insufficient_cash'); continue; }
        if (txFails(order.client_id)) {
          cash -= TX_FEE; failed++;
          queuedFills.push({ ...base, status: 'failed', reason: null, tx_fee_lamports: TX_FEE.toString() });
          continue;
        }
        const paid = q + fee + creatorFee;
        cash -= paid + TX_FEE;
        const pos = positions.get(order.mint);
        if (pos === undefined) positions.set(order.mint, { tokens: t, cost: paid + TX_FEE });
        else { pos.tokens += t; pos.cost += paid + TX_FEE; }
        const o = offset.get(order.mint) ?? { q: 0n, t: 0n };
        offset.set(order.mint, { q: o.q + q, t: o.t + t });
        const st = mintStats(order.mint);
        st.bought += paid; st.openBought += paid; st.open = true;
        st.openPrice = Number(paid) / Number(t);
        fillsSent++;
        queuedFills.push({ ...base, status: 'filled', reason: null, quote_lamports: paid.toString(), token_amount: t.toString(), fee_lamports: (fee + creatorFee).toString(), tx_fee_lamports: TX_FEE.toString(), fee_fallback: r.lastFee === null });
      } else {
        const t = BigInt(order.token_amount);
        const pos = positions.get(order.mint);
        if (t === 0n) { reject('zero_amount'); continue; }
        if (pos === undefined || pos.tokens < t) { reject('insufficient_tokens'); continue; }
        const q = sellQuoteOut(t, s);
        if (q > s.rq) { reject('max_order_size'); continue; }
        const fee = feeOf(q, feeBps); const creatorFee = feeOf(q, creatorBps);
        const proceeds = q - fee - creatorFee;
        if (proceeds <= 0n) { reject('zero_amount'); continue; }
        const expQ = sellQuoteOut(t, po.snapshot);
        if (expQ > 0n && q * 10_000n < expQ * BigInt(10_000 - order.max_slippage_bps)) { reject('max_slippage'); continue; }
        if (cash < TX_FEE) { reject('insufficient_cash'); continue; }
        if (txFails(order.client_id)) {
          cash -= TX_FEE; failed++;
          queuedFills.push({ ...base, status: 'failed', reason: null, tx_fee_lamports: TX_FEE.toString() });
          continue;
        }
        cash += proceeds - TX_FEE;
        const st = mintStats(order.mint);
        // Pro-rata cost of the tokens sold.
        const costPart = (pos.cost * t) / pos.tokens;
        st.pnl += proceeds - TX_FEE - costPart;
        if (st.open && st.openPrice > 0) {
          const ratio = (Number(proceeds) / Number(t)) / st.openPrice;
          if (ratio >= 1.25) st.exits.tp++;
          else if (ratio <= 0.85) st.exits.sl++;
          else st.exits.timeout++;
        }
        pos.tokens -= t; pos.cost -= costPart;
        if (pos.tokens === 0n) {
          positions.delete(order.mint);
          if (st.open && st.openBought >= MIN_ROUND_TRIP_BUY) st.trips += 1;
          st.open = false; st.openBought = 0n;
        }
        const o = offset.get(order.mint) ?? { q: 0n, t: 0n };
        offset.set(order.mint, { q: o.q - q, t: o.t - t });
        fillsSent++;
        queuedFills.push({ ...base, status: 'filled', reason: null, quote_lamports: (proceeds - TX_FEE).toString(), token_amount: t.toString(), fee_lamports: (fee + creatorFee).toString(), tx_fee_lamports: TX_FEE.toString(), fee_fallback: r.lastFee === null });
      }
    }
  }

  // Feed every slot in order (resolutions happen at decided_slot + 2 even
  // when that slot carries no events); send one batch per slot carrying
  // universe events.
  const minSlot = slots[0];
  for (let slot = minSlot; slot <= endSlot; slot++) {
    if (maxBatches !== null && batchesSent >= maxBatches) break;
    const slotEvents = bySlot.get(slot);
    const hasBatch = slotEvents !== undefined;
    const fillsForBatch = hasBatch ? queuedFills.splice(0, queuedFills.length) : [];
    // Feed this slot's events into recorded reserves first.
    if (slotEvents !== undefined) {
      for (const e of slotEvents) {
        if (e.event === 'CreateEvent') {
          rec.set(e.mint, {
            vq: BigInt(e.virtual_quote_reserves), vt: BigInt(e.virtual_token_reserves),
            rq: 0n, rt: BigInt(e.real_token_reserves), slot: e.slot,
            lastFee: null, lastCreator: null, complete: false, lastTradeReserves: null,
          });
        } else if (e.event === 'TradeEvent') {
          const r = rec.get(e.mint) ?? {
            vq: 0n, vt: 0n, rq: 0n, rt: 0n, slot: e.slot,
            lastFee: null, lastCreator: null, complete: false, lastTradeReserves: null,
          };
          r.vq = BigInt(e.virtual_quote_reserves); r.vt = BigInt(e.virtual_token_reserves);
          r.rq = BigInt(e.real_quote_reserves); r.rt = BigInt(e.real_token_reserves);
          r.slot = e.slot;
          r.lastFee = BigInt(e.fee_basis_points); r.lastCreator = BigInt(e.creator_fee_basis_points);
          r.lastTradeReserves = { vq: r.vq, vt: r.vt, rq: r.rq, rt: r.rt };
          rec.set(e.mint, r);
        } else if (e.event === 'CompleteEvent') {
          const r = rec.get(e.mint);
          if (r !== undefined) r.complete = true;
          const close = applyClose(e.mint, slot, 'complete');
          if (close !== null) queuedFills.push(close);
        }
      }
    }
    if (hasBatch) {
      // Marks for held / pending mints, at current effective reserves.
      const heldMints = new Set(positions.keys());
      for (const po of pending) if (po.order.side === 'buy') heldMints.add(po.order.mint);
      const marks = [];
      for (const mint of heldMints) {
        const s = effReserves(mint);
        const r = rec.get(mint);
        if (s === null || r === undefined) continue;
        marks.push({
          mint, slot: r.slot,
          virtual_token_reserves: s.vt.toString(), virtual_quote_reserves: s.vq.toString(),
          real_token_reserves: s.rt.toString(), real_quote_reserves: s.rq.toString(),
        });
      }
      const account = {
        cash_lamports: cash.toString(),
        positions: [...positions.entries()].map(([mint, p]) => ({ mint, token_amount: p.tokens.toString(), cost_lamports: p.cost.toString() })),
      };
      const batch = { type: 'batch', seq: seq++, slot, events: slotEvents, marks, fills: fillsForBatch, account };
      await writeLine(JSON.stringify(batch));
      batchesSent++;
      const replyText = await nextLine();
      replyLog.push(replyText);
      const reply = JSON.parse(replyText);
      if (reply.type !== 'reply' || reply.seq !== batch.seq) throw new Error(`bad reply at seq ${batch.seq}: ${replyText.slice(0, 200)}`);
      // Validate + schedule the reply's orders (decision-time snapshot now).
      const perMintBuy = new Map();
      for (const o of reply.orders ?? []) {
        const r = rec.get(o.mint);
        if (o.side === 'buy') {
          if (r === undefined || r.complete) { rejected++; rejectReasons[r === undefined ? 'not_in_universe' : 'token_complete'] = (rejectReasons[r === undefined ? 'not_in_universe' : 'token_complete'] ?? 0) + 1; continue; }
          const s = effReserves(o.mint);
          const cap = (s.rq * BigInt(MAX_ORDER_BPS)) / BPS;
          const already = perMintBuy.get(o.mint) ?? 0n;
          if (already + BigInt(o.quote_lamports) > cap) { rejected++; rejectReasons.max_order_size = (rejectReasons.max_order_size ?? 0) + 1; continue; }
          perMintBuy.set(o.mint, already + BigInt(o.quote_lamports));
          const feeBps = r.lastFee ?? PROTOCOL_BPS;
          const creatorBps = r.lastCreator ?? CREATOR_BPS;
          pending.push({
            order: o, decidedSlot: slot, resolveSlot: slot + LATENCY,
            snapshot: s, snapshotSplit: exactInSplit(BigInt(o.quote_lamports), feeBps, creatorBps),
          });
        } else {
          const s = effReserves(o.mint);
          pending.push({ order: o, decidedSlot: slot, resolveSlot: slot + LATENCY, snapshot: s, snapshotSplit: null });
        }
      }
      recordEquity();
    }
    // Orders decided on slot (slot - 2) resolve now, after this slot's batch
    // went out; their fills are reported in the next batch.
    resolveOrders(slot);
  }

  // End of data: reject orders whose fill slot lies past the end, flatten the rest.
  for (const po of pending.splice(0, pending.length)) {
    if (po.resolveSlot > endSlot) rejected++;
  }
  for (const mint of [...positions.keys()]) {
    const close = applyClose(mint, endSlot, 'flatten');
    if (close !== null) queuedFills.push(close);
  }
  const done = { type: 'done', seq, reason: 'end_of_data', account: { cash_lamports: cash.toString(), positions: [] } };
  await writeLine(JSON.stringify(done));
  // Wait for the bot to exit (runBot returns on done).
  await new Promise((resolve) => bot.on('exit', resolve));
  recordEquity();

  const countedMints = [...perMint.values()].filter((st) => st.trips > 0).length;
  const totalTrips = [...perMint.values()].reduce((a, st) => a + st.trips, 0);
  const wins = [...perMint.values()].filter((st) => st.pnl > 0n).length;
  const exits = { tp: 0, sl: 0, timeout: 0, complete: 0, flatten: 0, writeoff: 0 };
  for (const st of perMint.values()) for (const k of Object.keys(exits)) exits[k] += st.exits[k];
  const netPnl = cash - CAPITAL;
  const logHash = createHash('sha256').update(replyLog.join('\n')).digest('hex');
  return {
    netPnlLamports: netPnl.toString(),
    netPnlSol: Number(netPnl) / 1e9,
    finalCashSol: Number(cash) / 1e9,
    maxDrawdown: maxDd,
    fills: fillsSent, rejected, rejectReasons, failed,
    distinctMints: perMint.size,
    countedMints, totalTrips,
    profitableMints: wins,
    exits,
    batches: batchesSent,
    logHash,
    stderr: stderr.slice(0, 2000),
  };
}

// ---------------------------------------------------------------- main
const args = process.argv.slice(2);
let runs = 2;
let maxBatches = null;
for (let i = 0; i < args.length; i++) {
  if (args[i] === '--runs') runs = Number(args[++i]);
  if (args[i] === '--max-batches') maxBatches = Number(args[++i]);
}
const events = await loadDataset();
console.log(`dataset: ${events.length} universe events`);
const results = [];
for (let r = 0; r < runs; r++) {
  const res = await runOnce(events, maxBatches);
  results.push(res);
  console.log(`run ${r + 1}:`, JSON.stringify(res, null, 2));
}
if (runs > 1) {
  const identical = results.every((x) => x.logHash === results[0].logHash);
  console.log(`byte-identical reply logs: ${identical}`);
}
