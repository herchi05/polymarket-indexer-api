// src_new/index.ts
//
// Polymarket event indexer — entry point.
// - Backfill: HyperSync (fast historical log fetch)
// - Live:     WebSocket (real-time)
// - Storage:  ClickHouse (append-only + materialized views)

import "dotenv/config";
import { WebSocketProvider, Log } from "ethers";
import { HypersyncClient } from "@envio-dev/hypersync-client";
import type { LogField, BlockField } from "@envio-dev/hypersync-client";
import { ensureTables, flush, pendingCount, getCheckpoint, persistCheckpoint } from "./clickhouse";
import { decodeAndEnqueue, lastProcessedBlock } from "./decoder";

/* ------------------------------------------------ */
/* CONFIG                                           */
/* ------------------------------------------------ */

function required(name: string): string {
  const v = process.env[name];
  if (!v) throw new Error(`Missing env var: ${name}`);
  return v;
}

const CONFIG = {
  POLYGON_WSS: required("POLYGON_WSS"),

  CONTRACTS: [
    "0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E", // CTF_EXCHANGE
    "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045", // CONDITIONAL_TOKENS
    "0xC5d563A36AE78145C45a50134d48A1215220f80a", // NEG_RISK_CTF_EXCHANGE
  ],

  START_BLOCK: Number(process.env.START_BLOCK ?? 0),

  HYPERSYNC_API_TOKEN: process.env.HYPERSYNC_API_TOKEN ?? "",
  HYPERSYNC_STREAMS: Number(process.env.HYPERSYNC_STREAMS ?? 2),
  HYPERSYNC_RANGE_SIZE: Number(process.env.HYPERSYNC_RANGE_SIZE ?? 5_000_000),

  FLUSH_THRESHOLD: Number(process.env.FLUSH_THRESHOLD ?? 5_000),
  FLUSH_INTERVAL_MS: Number(process.env.FLUSH_INTERVAL ?? 1_000),
  MAX_LIVE_BUFFER: Number(process.env.MAX_LIVE_BUFFER ?? 100_000),
};

import { log } from "./log";

/* ------------------------------------------------ */
/* HYPERSYNC BACKFILL                               */
/* ------------------------------------------------ */

const HS_LOG_FIELDS: LogField[] = [
  "BlockNumber", "TransactionHash", "LogIndex",
  "Address", "Data", "Topic0", "Topic1", "Topic2", "Topic3",
];

const HS_BLOCK_FIELDS: BlockField[] = ["Number", "Timestamp"];

function makeHsClient(): HypersyncClient {
  return new HypersyncClient({
    url: "https://polygon.hypersync.xyz",
    apiToken: CONFIG.HYPERSYNC_API_TOKEN,
  });
}

async function streamRange(from: number, to: number, label: string): Promise<number> {
  const client = makeHsClient();
  const query = {
    fromBlock: from,
    toBlock: to + 1,
    logs: [{ address: CONFIG.CONTRACTS.map((a) => a.toLowerCase()) }],
    fieldSelection: { log: HS_LOG_FIELDS, block: HS_BLOCK_FIELDS },
  };

  const stream = await client.stream(query, {});
  let lastBlock = from;
  let lastLoggedBlock = from;
  const LOG_INTERVAL = 1_000_000;

  while (true) {
    if (shuttingDown) break;

    const res = await stream.recv();
    if (res === null) break;

    const hsLogs = res.data.logs;
    const hsBlocks = res.data.blocks;
    lastBlock = res.nextBlock - 1;

    const blockTimestamps = new Map<number, number>();
    for (const block of hsBlocks) {
      if (block.number != null && block.timestamp != null) {
        blockTimestamps.set(Number(block.number), Number(block.timestamp));
      }
    }

    for (const hsLog of hsLogs) {
      if (!hsLog.blockNumber || !hsLog.transactionHash) continue;
      const blockNum = Number(hsLog.blockNumber);
      const ts = blockTimestamps.get(blockNum) ?? 0;

      decodeAndEnqueue({
        blockNumber: blockNum,
        transactionHash: hsLog.transactionHash,
        index: Number(hsLog.logIndex ?? 0),
        address: hsLog.address ?? "",
        data: hsLog.data ?? "0x",
        topics: hsLog.topics.filter((t): t is string => t != null),
      }, ts);
    }

    if (lastBlock - lastLoggedBlock >= LOG_INTERVAL || lastBlock >= to) {
      log("info", `${label} @ ${lastBlock.toLocaleString()}`, {
        pending: pendingCount(),
        pct: (((lastBlock - from) / (to - from)) * 100).toFixed(1) + "%",
      });
      lastLoggedBlock = lastBlock;
    }

    while (pendingCount() >= CONFIG.FLUSH_THRESHOLD) {
      await flush(lastProcessedBlock);
    }
  }

  await flush(lastProcessedBlock);
  return lastBlock;
}

async function backfillHyperSync(from: number, to: number): Promise<void> {
  const rangeSize = CONFIG.HYPERSYNC_RANGE_SIZE;
  const streams = CONFIG.HYPERSYNC_STREAMS;

  const chunks: Array<{ start: number; end: number }> = [];
  for (let start = from; start <= to; start += rangeSize) {
    chunks.push({ start, end: Math.min(start + rangeSize - 1, to) });
  }

  log("info", `HyperSync backfill: ${chunks.length} chunks, ${streams} concurrent streams`, { from, to });

  for (let i = 0; i < chunks.length; i += streams) {
    if (shuttingDown) break;
    const wave = chunks.slice(i, i + streams);
    await Promise.all(
      wave.map(({ start, end }, idx) => streamRange(start, end, `HS[${i + idx}]`))
    );
    await persistCheckpoint(wave[wave.length - 1].end);
  }

  await flush(lastProcessedBlock);
  await persistCheckpoint(to);
}

/* ------------------------------------------------ */
/* WEBSOCKET LIVE LISTENER                          */
/* ------------------------------------------------ */

let ws: WebSocketProvider | null = null;
let reconnectScheduled = false;
const MAX_RECONNECT_DELAY_MS = 30_000;
let reconnectAttempts = 0;

function connectWebSocket(onReady: () => void): void {
  ws = new WebSocketProvider(CONFIG.POLYGON_WSS);

  ws.on({ address: CONFIG.CONTRACTS }, (logEntry: Log) => {
    if (shuttingDown) return;
    if (!backfillDone) {
      if (liveBuffer.length < CONFIG.MAX_LIVE_BUFFER) {
        liveBuffer.push(logEntry);
      } else if (!liveBufferCapReached) {
        liveBufferCapReached = true;
        log("warn", `Live buffer cap reached (${CONFIG.MAX_LIVE_BUFFER}), dropping until backfill done`);
      }
    } else {
      const nowSec = Math.floor(Date.now() / 1000);
      decodeAndEnqueue({
        blockNumber: logEntry.blockNumber,
        transactionHash: logEntry.transactionHash,
        index: logEntry.index,
        address: logEntry.address,
        data: logEntry.data,
        topics: [...logEntry.topics],
      }, nowSec);
    }
  });

  (ws.websocket as any).onopen = () => {
    log("info", "WebSocket connected");
    reconnectAttempts = 0;
    onReady();
  };

  (ws.websocket as any).onclose = () => {
    if (reconnectScheduled || shuttingDown) return;
    reconnectScheduled = true;
    log("warn", "WebSocket disconnected, reconnecting...");
    scheduleReconnect();
  };
}

function scheduleReconnect(): void {
  reconnectAttempts++;
  const delay = Math.min(1_000 * 2 ** (reconnectAttempts - 1), MAX_RECONNECT_DELAY_MS);
  log("info", `Reconnecting in ${delay}ms (attempt ${reconnectAttempts})`);

  setTimeout(() => {
    reconnectScheduled = false;
    if (ws) {
      ws.removeAllListeners();
      ws.destroy();
    }
    connectWebSocket(() => {});
  }, delay);
}

/* ------------------------------------------------ */
/* PERIODIC FLUSH                                   */
/* ------------------------------------------------ */

let flushTimer: ReturnType<typeof setInterval> | null = null;

function startPeriodicFlush(): void {
  if (flushTimer) return;
  flushTimer = setInterval(async () => {
    if (pendingCount() === 0) return;
    try {
      await flush(lastProcessedBlock);
    } catch (err) {
      log("error", "Periodic flush failed", { error: (err as Error).message });
    }
  }, CONFIG.FLUSH_INTERVAL_MS);
}

function stopPeriodicFlush(): void {
  if (flushTimer) { clearInterval(flushTimer); flushTimer = null; }
}

/* ------------------------------------------------ */
/* GRACEFUL SHUTDOWN                                */
/* ------------------------------------------------ */

let shuttingDown = false;

async function shutdown(signal: string): Promise<void> {
  if (shuttingDown) return;
  shuttingDown = true;
  log("info", `${signal} received, shutting down`);

  stopPeriodicFlush();

  if (pendingCount() > 0) {
    log("info", `Flushing ${pendingCount()} pending rows`);
    await flush(lastProcessedBlock);
  }

  if (ws) { ws.removeAllListeners(); ws.destroy(); }
  log("info", "Shutdown complete");
  process.exit(0);
}

process.on("SIGTERM", () => void shutdown("SIGTERM"));
process.on("SIGINT", () => void shutdown("SIGINT"));

/* ------------------------------------------------ */
/* MAIN                                             */
/* ------------------------------------------------ */

const liveBuffer: Log[] = [];
let backfillDone = false;
let liveBufferCapReached = false;

async function main(): Promise<void> {
  await ensureTables();

  const checkpoint = await getCheckpoint(CONFIG.START_BLOCK);

  const wsForHead = new WebSocketProvider(CONFIG.POLYGON_WSS);
  const head = await wsForHead.getBlockNumber();
  wsForHead.destroy();

  const startFrom = Math.max(checkpoint, CONFIG.START_BLOCK);
  log("info", `Backfill: ${startFrom} -> ${head} (${head - startFrom} blocks)`);

  connectWebSocket(() => {});

  if (startFrom < head) {
    await backfillHyperSync(startFrom, head);
  }

  // No replay phase — MVs auto-aggregate on INSERT to trader_ledger.

  backfillDone = true;
  if (liveBuffer.length > 0) {
    log("info", `Draining ${liveBuffer.length} buffered live events`);
    liveBuffer.sort((a, b) => a.blockNumber - b.blockNumber || a.index - b.index);
    const nowSec = Math.floor(Date.now() / 1000);
    for (const entry of liveBuffer) {
      if (entry.blockNumber > head) {
        decodeAndEnqueue({
          blockNumber: entry.blockNumber,
          transactionHash: entry.transactionHash,
          index: entry.index,
          address: entry.address,
          data: entry.data,
          topics: [...entry.topics],
        }, nowSec);
      }
    }
    liveBuffer.length = 0;
    await flush(lastProcessedBlock);
  }

  if (liveBufferCapReached) {
    const wsForLatest = new WebSocketProvider(CONFIG.POLYGON_WSS);
    const latest = await wsForLatest.getBlockNumber();
    wsForLatest.destroy();

    if (latest > lastProcessedBlock) {
      log("info", `Catching up dropped events: ${lastProcessedBlock} -> ${latest}`);
      await backfillHyperSync(lastProcessedBlock + 1, latest);
    }
  }

  startPeriodicFlush();
  log("info", "Live: WebSocket in steady state", { last_block: lastProcessedBlock });
}

main().catch((err) => {
  log("error", "Fatal", { error: (err as Error).message });
  process.exit(1);
});
