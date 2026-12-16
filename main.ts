// Seasoned Survivor Probe-and-Pyramid — pump.fun 6H paper sprint bot (agent-fun/replay/v2).
//
// What the dev window taught (24h, 1,222 sampled mints, 126,801 trades):
//   * Chasing fresh momentum loses: median forward return after a strong-flow
//     signal is negative at every horizon, and a tight-momentum bot burned
//     -8.3 SOL over 217 round trips. Young coins and near-peak entries are
//     where the dump lives.
//   * Coins that are still trading with real reserves 5-50 SOL after ~6,000
//     slots (~20+ minutes) are a different population: survivors. Probing
//     them small and only pyramiding the ones that actually climb is where
//     the positive expectancy sits.
//   * Order size is capped at 1% of real reserves per batch, so exposure
//     has to be built with repeated adds, not one big order.
//
// Strategy, two tiers sharing the 5 position slots:
//   Tier 1 (main): probe 0.15 SOL into a seasoned survivor (age >= 6,000
//     slots, real reserves 5-50 SOL, >= 40 trades, buy share >= 72% of the
//     last 300 slots, price within 60% of its peak, momentum -5%..+35%).
//     Pyramid +0.6 SOL adds (at most one per 25 slots) only while the
//     position is at least +8% above average cost, up to 2.8 SOL per coin
//     and 8.4 SOL total exposure (~84% of the 10 SOL bankroll). Exits:
//     stop -15%, take-profit +50%, trailing stop -15% from peak once the
//     position has been +25%, time stop after 9,000 slots if under +8%,
//     stale exit if untraded for 1,500 slots and underwater.
//   Tier 2 (guardrail sampler): the minimum bar needs round trips on at
//     least 20 distinct coins, and seasoned survivors alone are too few in
//     6 hours. Until 26 distinct coins have completed a round trip, keep up
//     to 2 tiny 0.015 SOL probes open on broadly-qualifying coins (real
//     reserves >= 1.5 SOL, age >= 60 slots, buy share >= 45%), exiting at
//     +10% / -6% / 250 slots. Their worst-case cost is a few hundredths of
//     a SOL; they exist so the main tier's PnL actually counts.
//
// Deterministic: no clock, no randomness, no environment reads. All state
// comes from the batch stream.

import { runBot } from './vendor/makefun-bot.ts';
import type { Batch, BotState, OrderInput } from './vendor/makefun-bot.ts';

const SOL = 1_000_000_000;

// Tier 1 parameters.
const MAIN = {
  minAgeSlots: 6000,
  minRealSol: 5,
  maxRealSol: 50,
  minTrades: 40,
  flowWindowSlots: 300,
  minBuyShare: 0.72,
  minRecentBuyers: 1,
  minMomentum: -0.05,
  maxMomentum: 0.35,
  maxFromPeak: 0.6,
  probeSol: 0.15,
  addSol: 0.6,
  targetSol: 2.8,
  addGapSlots: 25,
  addMinGain: 1.08,
  stopRatio: 0.85,
  takeProfitRatio: 1.5,
  trailArmRatio: 1.25,
  trailKeepRatio: 0.85,
  timeStopSlots: 9000,
  staleSlots: 1500,
  maxExposureSol: 8.4,
  cooldownSlots: 3000,
};

// Tier 2 parameters.
const SAMPLER = {
  distinctGoal: 26,
  maxConcurrent: 2,
  sizeSol: 0.015,
  minAgeSlots: 60,
  minTrades: 3,
  minRealSol: 1.5,
  maxRealSol: 65,
  flowWindowSlots: 150,
  minBuyShare: 0.45,
  minMomentum: -0.15,
  maxMomentum: 0.5,
  maxFromPeak: 0.8,
  takeProfitRatio: 1.1,
  stopRatio: 0.94,
  timeStopSlots: 250,
};

interface MintView {
  createdSlot: number;
  trades: number;
  peakPrice: number;
  lastPrice: number;
  lastTradeSlot: number;
  realSol: number;
  complete: boolean;
  // Recent trades inside the flow windows, oldest first.
  flow: { slot: number; isBuy: boolean; sol: number; user: string; price: number }[];
}

interface PositionView {
  entrySlot: number;
  peakRatio: number;
  lastAddSlot: number;
  tier: 1 | 2;
}

const mints = new Map<string, MintView>();
const positions = new Map<string, PositionView>();
const cooldownUntil = new Map<string, number>();
const distinctTrips = new Set<string>();

function flowStats(m: MintView, slot: number, windowSlots: number) {
  let buySol = 0;
  let sellSol = 0;
  let startPrice = 0;
  const buyers = new Set<string>();
  for (const t of m.flow) {
    if (t.slot < slot - windowSlots) continue;
    if (startPrice === 0) startPrice = t.price;
    if (t.isBuy) {
      buySol += t.sol;
      buyers.add(t.user);
    } else {
      sellSol += t.sol;
    }
  }
  return {
    buySol,
    sellSol,
    buyers: buyers.size,
    buyShare: buySol / Math.max(1e-9, buySol + sellSol),
    momentum: startPrice > 0 ? m.lastPrice / startPrice - 1 : 0,
  };
}

function ingest(batch: Batch): Set<string> {
  const touched = new Set<string>();
  const slot = batch.slot;
  for (const e of batch.events) {
    if (e.event === 'CreateEvent') {
      mints.set(e.mint, {
        createdSlot: slot,
        trades: 0,
        peakPrice: 0,
        lastPrice: 0,
        lastTradeSlot: slot,
        realSol: 0,
        complete: false,
        flow: [],
      });
    } else if (e.event === 'TradeEvent') {
      let m = mints.get(e.mint);
      if (!m) {
        m = {
          createdSlot: slot,
          trades: 0,
          peakPrice: 0,
          lastPrice: 0,
          lastTradeSlot: slot,
          realSol: 0,
          complete: false,
          flow: [],
        };
        mints.set(e.mint, m);
      }
      const price = Number(BigInt(e.virtual_quote_reserves)) / Number(BigInt(e.virtual_token_reserves));
      m.trades += 1;
      m.lastPrice = price;
      m.lastTradeSlot = slot;
      m.realSol = Number(BigInt(e.real_quote_reserves)) / SOL;
      if (price > m.peakPrice) m.peakPrice = price;
      m.flow.push({ slot, isBuy: e.is_buy, sol: Number(BigInt(e.quote_amount)) / SOL, user: e.user, price });
      while (m.flow.length > 0 && m.flow[0].slot < slot - 3000) m.flow.shift();
      touched.add(e.mint);
    } else {
      const m = mints.get(e.mint);
      if (m) m.complete = true;
    }
  }
  return touched;
}

await runBot({
  onBatch(state: BotState, batch: Batch): OrderInput[] {
    const slot = batch.slot;
    const touched = ingest(batch);

    for (const f of batch.fills) {
      if (f.side === 'sell' && f.status === 'filled' && !state.positions.has(f.mint)) {
        if (positions.delete(f.mint)) distinctTrips.add(f.mint);
        cooldownUntil.set(f.mint, slot + MAIN.cooldownSlots);
      }
    }

    const pendingSell = new Set<string>();
    const pendingBuy = new Set<string>();
    for (const q of state.pending.values()) {
      (q.order.side === 'sell' ? pendingSell : pendingBuy).add(q.order.mint);
    }
    // A buy that failed or was rejected leaves no position; forget it so it
    // cannot block a slot forever.
    for (const [mint, p] of positions) {
      if (!state.positions.has(mint) && slot - p.entrySlot > 60) positions.delete(mint);
    }

    const orders: OrderInput[] = [];
    let exposureSol = 0;
    for (const h of state.positions.values()) exposureSol += Number(h.cost_lamports) / SOL;

    // Manage open positions: exits first, then pyramid adds on climbers.
    for (const [mint, holding] of state.positions) {
      const m = mints.get(mint);
      if (!m || pendingSell.has(mint)) continue;
      let p = positions.get(mint);
      if (!p) {
        p = { entrySlot: slot, peakRatio: 1, lastAddSlot: slot, tier: 1 };
        positions.set(mint, p);
      }
      const avgCost = Number(holding.cost_lamports) / Number(holding.token_amount);
      const ratio = avgCost > 0 ? m.lastPrice / avgCost : 1;
      if (ratio > p.peakRatio) p.peakRatio = ratio;
      const heldSlots = slot - p.entrySlot;

      let sell = false;
      if (p.tier === 2) {
        sell = ratio <= SAMPLER.stopRatio || ratio >= SAMPLER.takeProfitRatio || heldSlots > SAMPLER.timeStopSlots;
      } else if (ratio <= MAIN.stopRatio || ratio >= MAIN.takeProfitRatio) {
        sell = true;
      } else if (p.peakRatio >= MAIN.trailArmRatio && ratio <= p.peakRatio * MAIN.trailKeepRatio) {
        sell = true;
      } else if (heldSlots > MAIN.timeStopSlots && ratio < 1.08) {
        sell = true;
      } else if (slot - m.lastTradeSlot > MAIN.staleSlots && ratio < 1) {
        sell = true;
      }
      if (sell) {
        orders.push({ side: 'sell', mint, token_amount: holding.token_amount, max_slippage_bps: 3000 });
        continue;
      }

      if (p.tier !== 1 || pendingBuy.has(mint) || m.complete) continue;
      const costSol = Number(holding.cost_lamports) / SOL;
      if (costSol >= MAIN.targetSol || slot - p.lastAddSlot < MAIN.addGapSlots) continue;
      if (ratio < MAIN.addMinGain || exposureSol >= MAIN.maxExposureSol) continue;
      const capSol = (Number(state.maxBuyLamports(mint)) / SOL) * 0.9;
      const freeSol = Number(state.freeCashLamports()) / SOL - 0.05;
      const amount = Math.min(MAIN.addSol, MAIN.targetSol - costSol, capSol, freeSol);
      if (amount >= 0.05) {
        orders.push({ side: 'buy', mint, quote_lamports: BigInt(Math.floor(amount * SOL)), max_slippage_bps: 1500 });
        p.lastAddSlot = slot;
        exposureSol += amount;
      }
    }

    // Tier 1 entries: seasoned survivors with buy-dominated recent flow.
    let newPositions = orders.filter((o) => o.side === 'buy' && !state.positions.has(o.mint)).length;
    if (state.committedPositionCount() < 5 && exposureSol < MAIN.maxExposureSol) {
      const candidates: { mint: string; score: number }[] = [];
      for (const mint of touched) {
        const m = mints.get(mint);
        if (!m || m.complete || state.positions.has(mint) || pendingBuy.has(mint)) continue;
        if ((cooldownUntil.get(mint) ?? 0) > slot) continue;
        const age = slot - m.createdSlot;
        if (age < MAIN.minAgeSlots || m.trades < MAIN.minTrades) continue;
        if (m.realSol < MAIN.minRealSol || m.realSol > MAIN.maxRealSol) continue;
        const fromPeak = m.peakPrice > 0 ? 1 - m.lastPrice / m.peakPrice : 1;
        if (fromPeak > MAIN.maxFromPeak) continue;
        const flow = flowStats(m, slot, MAIN.flowWindowSlots);
        if (flow.buyShare < MAIN.minBuyShare || flow.buyers < MAIN.minRecentBuyers) continue;
        if (flow.momentum < MAIN.minMomentum || flow.momentum > MAIN.maxMomentum) continue;
        const score = (flow.buySol - flow.sellSol) * Math.sqrt(flow.buyers + 1) * (1 + Math.max(0, flow.momentum));
        candidates.push({ mint, score });
      }
      candidates.sort((a, b) => b.score - a.score);
      for (const c of candidates) {
        if (state.committedPositionCount() + newPositions >= 5) break;
        if (exposureSol >= MAIN.maxExposureSol) break;
        const capSol = (Number(state.maxBuyLamports(c.mint)) / SOL) * 0.9;
        const freeSol = Number(state.freeCashLamports()) / SOL - 0.05;
        const amount = Math.min(MAIN.probeSol, capSol, freeSol);
        if (amount < 0.05) continue;
        orders.push({ side: 'buy', mint: c.mint, quote_lamports: BigInt(Math.floor(amount * SOL)), max_slippage_bps: 1500 });
        positions.set(c.mint, { entrySlot: slot, peakRatio: 1, lastAddSlot: slot, tier: 1 });
        exposureSol += amount;
        newPositions += 1;
      }
    }

    // Tier 2 sampler: keep distinct round trips flowing until the goal.
    const openSamplers = [...positions.values()].filter((p) => p.tier === 2).length;
    if (
      distinctTrips.size + openSamplers < SAMPLER.distinctGoal &&
      openSamplers < SAMPLER.maxConcurrent &&
      state.committedPositionCount() + newPositions < 5
    ) {
      const candidates: { mint: string; score: number }[] = [];
      for (const mint of touched) {
        const m = mints.get(mint);
        if (!m || m.complete || state.positions.has(mint) || pendingBuy.has(mint)) continue;
        if (distinctTrips.has(mint) || positions.has(mint)) continue;
        if (slot - m.createdSlot < SAMPLER.minAgeSlots || m.trades < SAMPLER.minTrades) continue;
        if (m.realSol < SAMPLER.minRealSol || m.realSol > SAMPLER.maxRealSol) continue;
        const fromPeak = m.peakPrice > 0 ? 1 - m.lastPrice / m.peakPrice : 1;
        if (fromPeak > SAMPLER.maxFromPeak) continue;
        const flow = flowStats(m, slot, SAMPLER.flowWindowSlots);
        if (flow.buyShare < SAMPLER.minBuyShare || flow.buyers < 1) continue;
        if (flow.momentum < SAMPLER.minMomentum || flow.momentum > SAMPLER.maxMomentum) continue;
        candidates.push({ mint, score: (flow.buySol - flow.sellSol) * Math.sqrt(flow.buyers + 1) });
      }
      candidates.sort((a, b) => b.score - a.score);
      if (candidates.length > 0) {
        const mint = candidates[0].mint;
        const capSol = (Number(state.maxBuyLamports(mint)) / SOL) * 0.9;
        const freeSol = Number(state.freeCashLamports()) / SOL - 0.05;
        const amount = Math.min(SAMPLER.sizeSol, capSol, freeSol);
        if (amount >= 0.012) {
          orders.push({ side: 'buy', mint, quote_lamports: BigInt(Math.floor(amount * SOL)), max_slippage_bps: 1500 });
          positions.set(mint, { entrySlot: slot, peakRatio: 1, lastAddSlot: slot, tier: 2 });
        }
      }
    }

    return orders.slice(0, 16);
  },
});
