// src_new/api.ts
//
// REST API backed by ClickHouse materialized views.
// All queries hit pre-aggregated tables — no full scans.
//
// Endpoints:
//   GET /traders/top          — leaderboard (top N by PnL)
//   GET /traders/:addr        — single trader stats + win rate
//   GET /traders/:addr/pnl    — per-market PnL breakdown
//   GET /traders/:addr/positions — current open positions
//   GET /markets/:id          — market info + resolution status

import "dotenv/config";
import express from "express";
import { createClient } from "@clickhouse/client";

/* ------------------------------------------------ */
/* CONFIG                                           */
/* ------------------------------------------------ */

const PORT = Number(process.env.API_PORT ?? 3000);

const ch = createClient({
  url: process.env.CLICKHOUSE_URL!,
  username: process.env.CLICKHOUSE_USERNAME!,
  password: process.env.CLICKHOUSE_PASS!,
  request_timeout: 30_000,
});

const app = express();

/* ------------------------------------------------ */
/* HELPERS                                          */
/* ------------------------------------------------ */

async function query<T = any>(sql: string, params?: Record<string, unknown>): Promise<T[]> {
  const result = await ch.query({
    query: sql,
    query_params: params,
    format: "JSONEachRow",
  });
  return result.json() as Promise<T[]>;
}

function addr(raw: string): string {
  return raw.toLowerCase().trim();
}

/* ------------------------------------------------ */
/* GET /traders/top                                  */
/* ------------------------------------------------ */
// Query params:
//   limit  — number of traders (default 100, max 500)
//   sort   — 'pnl' | 'volume' | 'trades' (default 'pnl')

app.get("/traders/top", async (req, res) => {
  try {
    const limit = Math.min(Math.max(1, Number(req.query.limit) || 100), 500);
    const sortCol: Record<string, string> = {
      pnl: "pnl",
      volume: "volume",
      trades: "trade_count",
    };
    const sort = sortCol[String(req.query.sort ?? "pnl")] ?? "pnl";

    const rows = await query(`
      SELECT
        trader,
        sum(net_usdc)      AS pnl,
        sum(total_cost)    AS total_cost,
        sum(total_revenue) AS total_revenue,
        sum(trade_count)   AS trade_count,
        sum(volume)        AS volume
      FROM trader_pnl
      GROUP BY trader
      ORDER BY ${sort} DESC
      LIMIT {limit:UInt32}
    `, { limit });

    res.json(rows);
  } catch (err) {
    res.status(500).json({ error: (err as Error).message });
  }
});

/* ------------------------------------------------ */
/* GET /traders/:addr                               */
/* ------------------------------------------------ */
// Returns: pnl, volume, trade_count, win_rate, wins, losses

app.get("/traders/:addr", async (req, res) => {
  try {
    const trader = addr(req.params.addr);

    // Overall stats from trader_pnl
    const [stats] = await query(`
      SELECT
        sum(net_usdc)      AS pnl,
        sum(total_cost)    AS total_cost,
        sum(total_revenue) AS total_revenue,
        sum(trade_count)   AS trade_count,
        sum(volume)        AS volume
      FROM trader_pnl
      WHERE trader = {trader:String}
      GROUP BY trader
    `, { trader });

    if (!stats) {
      res.status(404).json({ error: "trader not found" });
      return;
    }

    // Win rate from resolved markets
    const [winRate] = await query(`
      SELECT
        countIf(net >= 0) AS wins,
        countIf(net < 0)  AS losses
      FROM (
        SELECT
          tcp.condition_id,
          sum(tcp.net_usdc) AS net
        FROM trader_condition_pnl tcp
        INNER JOIN market_resolutions mr ON tcp.condition_id = mr.condition_id
        WHERE tcp.trader = {trader:String}
        GROUP BY tcp.condition_id
      )
    `, { trader });

    const wins = Number(winRate?.wins ?? 0);
    const losses = Number(winRate?.losses ?? 0);
    const decided = wins + losses;

    res.json({
      trader,
      pnl: Number(stats.pnl),
      total_cost: Number(stats.total_cost),
      total_revenue: Number(stats.total_revenue),
      trade_count: Number(stats.trade_count),
      volume: Number(stats.volume),
      wins,
      losses,
      win_rate: decided > 0 ? wins / decided : 0,
      resolved_markets: decided,
    });
  } catch (err) {
    res.status(500).json({ error: (err as Error).message });
  }
});

/* ------------------------------------------------ */
/* GET /traders/:addr/pnl                           */
/* ------------------------------------------------ */
// Per-market PnL breakdown for a trader.
// Query params:
//   resolved — 'true' to show only resolved markets (default: all)
//   limit    — max markets (default 100)

app.get("/traders/:addr/pnl", async (req, res) => {
  try {
    const trader = addr(req.params.addr);
    const limit = Math.min(Math.max(1, Number(req.query.limit) || 100), 1000);
    const resolvedOnly = req.query.resolved === "true";

    const joinClause = resolvedOnly
      ? "INNER JOIN market_resolutions mr ON tcp.condition_id = mr.condition_id"
      : "LEFT JOIN market_resolutions mr ON tcp.condition_id = mr.condition_id";

    const rows = await query(`
      SELECT
        tcp.condition_id,
        sum(tcp.net_usdc)      AS pnl,
        sum(tcp.total_cost)    AS total_cost,
        sum(tcp.total_revenue) AS total_revenue,
        sum(tcp.trade_count)   AS trade_count,
        sum(tcp.volume)        AS volume,
        mr.condition_id IS NOT NULL AS is_resolved,
        mr.winning_outcome
      FROM trader_condition_pnl tcp
      ${joinClause}
      WHERE tcp.trader = {trader:String}
      GROUP BY tcp.condition_id, mr.condition_id, mr.winning_outcome
      ORDER BY abs(sum(tcp.net_usdc)) DESC
      LIMIT {limit:UInt32}
    `, { trader, limit });

    res.json(rows);
  } catch (err) {
    res.status(500).json({ error: (err as Error).message });
  }
});

/* ------------------------------------------------ */
/* GET /traders/:addr/positions                     */
/* ------------------------------------------------ */
// Current open positions (shares_held > 0, market not resolved).

app.get("/traders/:addr/positions", async (req, res) => {
  try {
    const trader = addr(req.params.addr);

    const rows = await query(`
      SELECT
        tpa.condition_id,
        tpa.outcome_index,
        sum(tpa.shares_held) AS shares_held,
        sum(tpa.total_cost)  AS total_cost,
        if(sum(tpa.shares_held) > 0,
           sum(tpa.total_cost) / sum(tpa.shares_held), 0) AS avg_entry_price
      FROM trader_position_agg tpa
      LEFT ANTI JOIN market_resolutions mr ON tpa.condition_id = mr.condition_id
      WHERE tpa.trader = {trader:String}
      GROUP BY tpa.condition_id, tpa.outcome_index
      HAVING sum(tpa.shares_held) > 0.000001
      ORDER BY sum(tpa.total_cost) DESC
    `, { trader });

    res.json(rows);
  } catch (err) {
    res.status(500).json({ error: (err as Error).message });
  }
});

/* ------------------------------------------------ */
/* GET /markets/:id                                 */
/* ------------------------------------------------ */

app.get("/markets/:id", async (req, res) => {
  try {
    const conditionId = req.params.id;

    const [market] = await query(`
      SELECT
        condition_id,
        question_id,
        outcome_slot_count,
        position_ids,
        timestamp AS created_at
      FROM markets
      WHERE condition_id = {cid:String}
      ORDER BY block_number DESC
      LIMIT 1
    `, { cid: conditionId });

    if (!market) {
      res.status(404).json({ error: "market not found" });
      return;
    }

    const [resolution] = await query(`
      SELECT
        payout_numerators,
        winning_outcome,
        timestamp AS resolved_at
      FROM market_resolutions
      WHERE condition_id = {cid:String}
      ORDER BY block_number DESC
      LIMIT 1
    `, { cid: conditionId });

    res.json({
      ...market,
      status: resolution ? "resolved" : "open",
      ...(resolution ?? {}),
    });
  } catch (err) {
    res.status(500).json({ error: (err as Error).message });
  }
});

/* ------------------------------------------------ */
/* START                                            */
/* ------------------------------------------------ */

app.listen(PORT, () => {
  console.log(`API listening on :${PORT}`);
});
