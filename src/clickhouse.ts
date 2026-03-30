// src_new/clickhouse.ts
//
// ClickHouse client, table DDLs (including materialized views),
// multi-table buffer, and flush logic.

import { createClient } from "@clickhouse/client";
import * as fs from "fs";
import * as path from "path";
import { log } from "./log";

/* ------------------------------------------------ */
/* CLIENT                                           */
/* ------------------------------------------------ */

export const ch = createClient({
  url: process.env.CLICKHOUSE_URL!,
  username: process.env.CLICKHOUSE_USERNAME!,
  password: process.env.CLICKHOUSE_PASS!,
  request_timeout: 60_000,
});

/* ------------------------------------------------ */
/* TYPES                                            */
/* ------------------------------------------------ */

export type TableName =
  | "raw_events" | "trades" | "markets" | "market_resolutions"
  | "redemptions" | "transfers" | "splits" | "merges"
  | "trader_ledger" | "indexer_state";

const ALL_TABLES: Exclude<TableName, "indexer_state">[] = [
  "raw_events", "trades", "markets", "market_resolutions",
  "redemptions", "transfers", "splits", "merges",
  "trader_ledger",
];

/* ------------------------------------------------ */
/* DDLs                                             */
/* ------------------------------------------------ */

export async function ensureTables(): Promise<void> {
  const baseDDLs: string[] = [
    `CREATE TABLE IF NOT EXISTS raw_events (
      block_number  UInt64,
      tx_hash       String,
      log_index     UInt32,
      contract      LowCardinality(String),
      topic0        String,
      data          String,
      timestamp     DateTime
    ) ENGINE = MergeTree()
    PARTITION BY toYYYYMM(timestamp)
    ORDER BY (block_number, tx_hash, log_index)`,

    `CREATE TABLE IF NOT EXISTS trades (
      order_hash       String,
      maker            LowCardinality(String),
      taker            LowCardinality(String),
      maker_asset_id   String,
      taker_asset_id   String,
      maker_amount     UInt256,
      taker_amount     UInt256,
      fee              UInt256,
      block_number     UInt64,
      tx_hash          String,
      log_index        UInt32,
      timestamp        DateTime
    ) ENGINE = MergeTree()
    PARTITION BY toYYYYMM(timestamp)
    ORDER BY (block_number, tx_hash, log_index)`,

    `CREATE TABLE IF NOT EXISTS markets (
      condition_id        String,
      question_id         String,
      outcome_slot_count  UInt8,
      position_ids        Array(String),
      block_number        UInt64,
      tx_hash             String,
      log_index           UInt32,
      timestamp           DateTime
    ) ENGINE = MergeTree()
    PARTITION BY toYYYYMM(timestamp)
    ORDER BY (block_number, tx_hash, log_index)`,

    `CREATE TABLE IF NOT EXISTS market_resolutions (
      condition_id        String,
      question_id         String,
      payout_numerators   Array(String),
      winning_outcome     UInt8,
      block_number        UInt64,
      tx_hash             String,
      log_index           UInt32,
      timestamp           DateTime
    ) ENGINE = MergeTree()
    PARTITION BY toYYYYMM(timestamp)
    ORDER BY (block_number, tx_hash, log_index)`,

    `CREATE TABLE IF NOT EXISTS redemptions (
      redeemer          LowCardinality(String),
      collateral_token  LowCardinality(String),
      condition_id      String,
      payout            UInt256,
      block_number      UInt64,
      tx_hash           String,
      log_index         UInt32,
      timestamp         DateTime
    ) ENGINE = MergeTree()
    PARTITION BY toYYYYMM(timestamp)
    ORDER BY (block_number, tx_hash, log_index)`,

    `CREATE TABLE IF NOT EXISTS transfers (
      operator      LowCardinality(String),
      from_addr     LowCardinality(String),
      to_addr       LowCardinality(String),
      token_id      String,
      value         UInt256,
      block_number  UInt64,
      tx_hash       String,
      log_index     UInt32,
      timestamp     DateTime
    ) ENGINE = MergeTree()
    PARTITION BY toYYYYMM(timestamp)
    ORDER BY (block_number, tx_hash, log_index)`,

    `CREATE TABLE IF NOT EXISTS splits (
      stakeholder       LowCardinality(String),
      collateral_token  LowCardinality(String),
      condition_id      String,
      partition         Array(String),
      amount            UInt256,
      block_number      UInt64,
      tx_hash           String,
      log_index         UInt32,
      timestamp         DateTime
    ) ENGINE = MergeTree()
    PARTITION BY toYYYYMM(timestamp)
    ORDER BY (block_number, tx_hash, log_index)`,

    `CREATE TABLE IF NOT EXISTS merges (
      stakeholder       LowCardinality(String),
      collateral_token  LowCardinality(String),
      condition_id      String,
      partition         Array(String),
      amount            UInt256,
      block_number      UInt64,
      tx_hash           String,
      log_index         UInt32,
      timestamp         DateTime
    ) ENGINE = MergeTree()
    PARTITION BY toYYYYMM(timestamp)
    ORDER BY (block_number, tx_hash, log_index)`,

    `CREATE TABLE IF NOT EXISTS indexer_state (
      id                    UInt8,
      last_processed_block  UInt64,
      updated_at            DateTime64(3)
    ) ENGINE = ReplacingMergeTree(updated_at)
    ORDER BY id`,

    // ── Trader ledger: one row per PnL-affecting event ──
    // event_type: 'buy' | 'sell' | 'split' | 'merge' | 'redemption'
    // shares_delta: +acquired / -disposed
    // usdc_delta:   +received / -spent (net of fees for sells)
    // volume:       absolute trade volume (gross USDC)
    `CREATE TABLE IF NOT EXISTS trader_ledger (
      trader         LowCardinality(String),
      condition_id   String,
      outcome_index  UInt8,
      event_type     LowCardinality(String),
      shares_delta   Float64,
      usdc_delta     Float64,
      volume         Float64,
      block_number   UInt64,
      tx_hash        String,
      log_index      UInt32,
      timestamp      DateTime
    ) ENGINE = MergeTree()
    PARTITION BY toYYYYMM(timestamp)
    ORDER BY (trader, condition_id, block_number, log_index)`,
  ];

  // ── MV target tables ──
  const mvTargetDDLs: string[] = [
    // Per (trader, condition_id) — used for per-market PnL, win rate
    `CREATE TABLE IF NOT EXISTS trader_condition_pnl (
      trader        LowCardinality(String),
      condition_id  String,
      net_usdc      SimpleAggregateFunction(sum, Float64),
      total_cost    SimpleAggregateFunction(sum, Float64),
      total_revenue SimpleAggregateFunction(sum, Float64),
      trade_count   SimpleAggregateFunction(sum, UInt64),
      volume        SimpleAggregateFunction(sum, Float64)
    ) ENGINE = AggregatingMergeTree()
    ORDER BY (trader, condition_id)`,

    // Per trader — used for top-100 leaderboard, total PnL
    `CREATE TABLE IF NOT EXISTS trader_pnl (
      trader        LowCardinality(String),
      net_usdc      SimpleAggregateFunction(sum, Float64),
      total_cost    SimpleAggregateFunction(sum, Float64),
      total_revenue SimpleAggregateFunction(sum, Float64),
      trade_count   SimpleAggregateFunction(sum, UInt64),
      volume        SimpleAggregateFunction(sum, Float64)
    ) ENGINE = AggregatingMergeTree()
    ORDER BY (trader)`,

    // Per (trader, condition_id, outcome_index) — share position tracking
    `CREATE TABLE IF NOT EXISTS trader_position_agg (
      trader        LowCardinality(String),
      condition_id  String,
      outcome_index UInt8,
      shares_held   SimpleAggregateFunction(sum, Float64),
      total_cost    SimpleAggregateFunction(sum, Float64)
    ) ENGINE = AggregatingMergeTree()
    ORDER BY (trader, condition_id, outcome_index)`,
  ];

  // ── Materialized views (auto-populate on INSERT to trader_ledger) ──
  const mvDDLs: string[] = [
    `CREATE MATERIALIZED VIEW IF NOT EXISTS mv_trader_condition_pnl
     TO trader_condition_pnl AS
     SELECT
       trader,
       condition_id,
       sum(usdc_delta)                                AS net_usdc,
       sumIf(-usdc_delta, usdc_delta < 0)             AS total_cost,
       sumIf(usdc_delta, usdc_delta > 0)              AS total_revenue,
       toUInt64(countIf(event_type IN ('buy', 'sell'))) AS trade_count,
       sum(volume)                                    AS volume
     FROM trader_ledger
     GROUP BY trader, condition_id`,

    `CREATE MATERIALIZED VIEW IF NOT EXISTS mv_trader_pnl
     TO trader_pnl AS
     SELECT
       trader,
       sum(usdc_delta)                                AS net_usdc,
       sumIf(-usdc_delta, usdc_delta < 0)             AS total_cost,
       sumIf(usdc_delta, usdc_delta > 0)              AS total_revenue,
       toUInt64(countIf(event_type IN ('buy', 'sell'))) AS trade_count,
       sum(volume)                                    AS volume
     FROM trader_ledger
     GROUP BY trader`,

    `CREATE MATERIALIZED VIEW IF NOT EXISTS mv_trader_position_agg
     TO trader_position_agg AS
     SELECT
       trader,
       condition_id,
       outcome_index,
       sum(shares_delta)                  AS shares_held,
       sumIf(-usdc_delta, usdc_delta < 0) AS total_cost
     FROM trader_ledger
     GROUP BY trader, condition_id, outcome_index`,
  ];

  for (const ddl of [...baseDDLs, ...mvTargetDDLs, ...mvDDLs]) {
    await ch.command({ query: ddl });
  }
}

/* ------------------------------------------------ */
/* MULTI-TABLE BUFFER + FLUSH                       */
/* ------------------------------------------------ */

const buffers = new Map<TableName, any[]>();
for (const t of ALL_TABLES) buffers.set(t, []);

const INSERT_CHUNK_SIZE = Number(process.env.INSERT_CHUNK_SIZE ?? 10_000);
const DLQ_DIR = process.env.DLQ_DIR ?? "./dlq";

// Mutex: callers queue up instead of skipping when a flush is in progress
let flushMutex: Promise<void> = Promise.resolve();

export function enqueue(table: TableName, row: any): void {
  buffers.get(table)!.push(row);
}

export function pendingCount(): number {
  let total = 0;
  for (const buf of buffers.values()) total += buf.length;
  return total;
}

function writeDLQ(table: string, batch: any[]): void {
  try {
    if (!fs.existsSync(DLQ_DIR)) fs.mkdirSync(DLQ_DIR, { recursive: true });
    const file = path.join(DLQ_DIR, `${table}_${Date.now()}.jsonl`);
    fs.writeFileSync(file, batch.map((r) => JSON.stringify(r)).join("\n"));
    log("error", `DLQ: wrote ${batch.length} rows to ${file}`);
  } catch (err) {
    log("error", "DLQ file write failed", { error: (err as Error).message });
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

async function insertChunk(table: TableName, chunk: any[], retries = 3): Promise<void> {
  for (let attempt = 1; attempt <= retries; attempt++) {
    try {
      await ch.insert({ table, values: chunk, format: "JSONEachRow" });
      return;
    } catch (err) {
      log("error", `${table} insert ${attempt}/${retries} (${chunk.length} rows)`, { error: (err as Error).message });
      if (attempt === retries) writeDLQ(table, chunk);
      else await sleep(500 * attempt);
    }
  }
}

export async function flush(lastBlock: number): Promise<void> {
  const prev = flushMutex;
  let resolve!: () => void;
  flushMutex = new Promise<void>((r) => (resolve = r));
  await prev;

  try {
    const snapshots: Array<{ table: TableName; batch: any[] }> = [];
    for (const table of ALL_TABLES) {
      const buf = buffers.get(table)!;
      if (buf.length === 0) continue;
      snapshots.push({ table, batch: buf });
      buffers.set(table, []);
    }
    if (snapshots.length === 0) return;

    const total = snapshots.reduce((s, x) => s + x.batch.length, 0);
    log("info", `Flushing ${total} CH rows across ${snapshots.length} tables`);

    await Promise.all(
      snapshots.map(async ({ table, batch }) => {
        for (let i = 0; i < batch.length; i += INSERT_CHUNK_SIZE) {
          await insertChunk(table, batch.slice(i, i + INSERT_CHUNK_SIZE));
        }
      }),
    );

    await persistCheckpoint(lastBlock);
  } finally {
    resolve();
  }
}

/* ------------------------------------------------ */
/* CHECKPOINT                                       */
/* ------------------------------------------------ */

export async function persistCheckpoint(block: number): Promise<void> {
  if (block <= 0) return;
  await ch.insert({
    table: "indexer_state",
    values: [{ id: 1, last_processed_block: block, updated_at: new Date().toISOString() }],
    format: "JSONEachRow",
  });
}

export async function getCheckpoint(startBlock: number): Promise<number> {
  try {
    const result = await ch.query({
      query: "SELECT last_processed_block FROM indexer_state WHERE id = 1 ORDER BY updated_at DESC LIMIT 1",
      format: "JSONEachRow",
    });
    const rows = (await result.json()) as Array<{ last_processed_block: number }>;
    if (rows[0]?.last_processed_block) {
      log("info", `Checkpoint: block ${rows[0].last_processed_block}`);
      return rows[0].last_processed_block;
    }
  } catch {}

  try {
    const result = await ch.query({
      query: "SELECT max(block_number) AS m FROM raw_events",
      format: "JSONEachRow",
    });
    const rows = (await result.json()) as Array<{ m: number | null }>;
    if (rows[0]?.m) {
      log("info", `Recovered from raw_events: block ${rows[0].m}`);
      return rows[0].m;
    }
  } catch {}

  return startBlock;
}
