// src_new/decoder.ts
//
// ABI definitions, token map, USDC helpers, and event decoding.
// Turns raw logs into typed ClickHouse rows + trader_ledger entries.

import { Interface } from "ethers";
import { calculatePositionIds } from "@polymarket/ctf-utils";
import { enqueue } from "./clickhouse";

/* ------------------------------------------------ */
/* ABI                                              */
/* ------------------------------------------------ */

const abi = [
  "event TransferBatch(address indexed operator, address indexed from, address indexed to, uint256[] ids, uint256[] values)",
  "event TransferSingle(address indexed operator, address indexed from, address indexed to, uint256 id, uint256 value)",
  "event PayoutRedemption(address indexed redeemer, address indexed collateralToken, bytes32 indexed parentCollectionId, bytes32 conditionId, uint256[] indexSets, uint256 payout)",
  "event ConditionResolution(bytes32 indexed conditionId, address indexed oracle, bytes32 indexed questionId, uint256 outcomeSlotCount, uint256[] payoutNumerators)",
  "event ConditionPreparation(bytes32 indexed conditionId, address indexed oracle, bytes32 indexed questionId, uint256 outcomeSlotCount)",
  "event PositionsMerge(address indexed stakeholder, address collateralToken, bytes32 indexed parentCollectionId, bytes32 indexed conditionId, uint256[] partition, uint256 amount)",
  "event PositionSplit(address indexed stakeholder, address collateralToken, bytes32 indexed parentCollectionId, bytes32 indexed conditionId, uint256[] partition, uint256 amount)",
  "event OrderFilled(bytes32 indexed orderHash, address indexed maker, address indexed taker, uint256 makerAssetId, uint256 takerAssetId, uint256 makerAmountFilled, uint256 takerAmountFilled, uint256 fee)",
];

const iface = new Interface(abi);

/* ------------------------------------------------ */
/* USDC HELPERS                                     */
/* ------------------------------------------------ */

// USDC.e on Polygon — the collateral used by Polymarket CTF
const USDC_ADDRESS = "0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174";
const USDC_DECIMALS = 6;

function toUSDC(raw: string): number {
  const bi = BigInt(raw);
  const whole = bi / 10n ** BigInt(USDC_DECIMALS);
  const frac = bi % 10n ** BigInt(USDC_DECIMALS);
  return Number(whole) + Number(frac) / 10 ** USDC_DECIMALS;
}

/* ------------------------------------------------ */
/* TOKEN MAP                                        */
/* ------------------------------------------------ */

// ERC1155 token ID -> (conditionId, outcomeIndex, outcomeSlotCount)
const tokenMap = new Map<string, {
  conditionId: string;
  outcomeIndex: number;
  outcomeSlotCount: number;
}>();

function registerMarketTokens(conditionId: string, outcomeSlotCount: number): string[] {
  const positionIds = calculatePositionIds(conditionId, USDC_ADDRESS, outcomeSlotCount);
  for (let i = 0; i < positionIds.length; i++) {
    tokenMap.set(positionIds[i], { conditionId, outcomeIndex: i, outcomeSlotCount });
  }
  return positionIds;
}

function resolveToken(assetId: string): { conditionId: string; outcomeIndex: number; outcomeSlotCount: number } | null {
  if (assetId === "0") return null;
  return tokenMap.get(assetId) ?? null;
}

/* ------------------------------------------------ */
/* LEDGER ROW HELPER                                */
/* ------------------------------------------------ */

function ledgerRow(
  trader: string, conditionId: string, outcomeIndex: number,
  eventType: string, sharesDelta: number, usdcDelta: number, volume: number,
  blockNumber: number, txHash: string, logIndex: number, ts: string,
) {
  return {
    trader, condition_id: conditionId, outcome_index: outcomeIndex,
    event_type: eventType, shares_delta: sharesDelta, usdc_delta: usdcDelta,
    volume, block_number: blockNumber, tx_hash: txHash, log_index: logIndex,
    timestamp: ts,
  };
}

/* ------------------------------------------------ */
/* DECODE + ENQUEUE                                 */
/* ------------------------------------------------ */

function toDateTime(ts: number): string {
  return new Date(ts * 1000).toISOString().replace("T", " ").slice(0, 19);
}

export let lastProcessedBlock = 0;

export function decodeAndEnqueue(
  logEntry: { blockNumber: number; transactionHash: string; index: number; address: string; data: string; topics: string[] },
  timestamp: number,
): void {
  const txHash = logEntry.transactionHash;
  const logIndex = logEntry.index;
  const blockNumber = logEntry.blockNumber;
  const ts = toDateTime(timestamp);

  // Always store raw event
  enqueue("raw_events", {
    block_number: blockNumber, tx_hash: txHash, log_index: logIndex,
    contract: logEntry.address, topic0: logEntry.topics[0] ?? "",
    data: logEntry.data, timestamp: ts,
  });

  let parsed;
  try {
    parsed = iface.parseLog({ topics: logEntry.topics, data: logEntry.data });
  } catch {
    lastProcessedBlock = Math.max(lastProcessedBlock, blockNumber);
    return;
  }
  if (!parsed) {
    lastProcessedBlock = Math.max(lastProcessedBlock, blockNumber);
    return;
  }

  switch (parsed.name) {
    case "OrderFilled": {
      const { orderHash, maker, taker, makerAssetId, takerAssetId, makerAmountFilled, takerAmountFilled, fee } = parsed.args;
      const makerAddr = (maker as string).toLowerCase();
      const takerAddr = (taker as string).toLowerCase();
      const makerAid = makerAssetId.toString();
      const takerAid = takerAssetId.toString();
      const makerAmt = makerAmountFilled.toString();
      const takerAmt = takerAmountFilled.toString();
      const feeStr = fee.toString();

      enqueue("trades", {
        order_hash: orderHash,
        maker: makerAddr, taker: takerAddr,
        maker_asset_id: makerAid, taker_asset_id: takerAid,
        maker_amount: makerAmt, taker_amount: takerAmt,
        fee: feeStr,
        block_number: blockNumber, tx_hash: txHash, log_index: logIndex,
        timestamp: ts,
      });

      // BUY:  makerAssetId=0 (USDC), takerAssetId=tokenId
      // SELL: makerAssetId=tokenId, takerAssetId=0 (USDC)
      const isMakerSelling = makerAid !== "0" && takerAid === "0";
      const isMakerBuying = makerAid === "0" && takerAid !== "0";
      if (!isMakerSelling && !isMakerBuying) break;

      const outcomeTokenId = isMakerSelling ? makerAid : takerAid;
      const token = resolveToken(outcomeTokenId);
      if (!token) break;

      const feeAmount = toUSDC(feeStr);

      if (isMakerSelling) {
        const shareAmount = toUSDC(makerAmt);
        const grossUsdc = toUSDC(takerAmt);
        const netUsdcReceived = grossUsdc - feeAmount;

        enqueue("trader_ledger", ledgerRow(
          makerAddr, token.conditionId, token.outcomeIndex,
          "sell", -shareAmount, netUsdcReceived, grossUsdc,
          blockNumber, txHash, logIndex, ts,
        ));
        enqueue("trader_ledger", ledgerRow(
          takerAddr, token.conditionId, token.outcomeIndex,
          "buy", shareAmount, -grossUsdc, grossUsdc,
          blockNumber, txHash, logIndex, ts,
        ));
      } else {
        const grossUsdc = toUSDC(makerAmt);
        const shareAmount = toUSDC(takerAmt);
        const netUsdcReceived = grossUsdc - feeAmount;

        enqueue("trader_ledger", ledgerRow(
          makerAddr, token.conditionId, token.outcomeIndex,
          "buy", shareAmount, -grossUsdc, grossUsdc,
          blockNumber, txHash, logIndex, ts,
        ));
        enqueue("trader_ledger", ledgerRow(
          takerAddr, token.conditionId, token.outcomeIndex,
          "sell", -shareAmount, netUsdcReceived, grossUsdc,
          blockNumber, txHash, logIndex, ts,
        ));
      }
      break;
    }

    case "ConditionPreparation": {
      const { conditionId, questionId, outcomeSlotCount } = parsed.args;
      const condId = conditionId.toString();
      const slotCount = Number(outcomeSlotCount);
      const positionIds = registerMarketTokens(condId, slotCount);

      enqueue("markets", {
        condition_id: condId, question_id: questionId.toString(),
        outcome_slot_count: slotCount, position_ids: positionIds,
        block_number: blockNumber, tx_hash: txHash, log_index: logIndex,
        timestamp: ts,
      });
      break;
    }

    case "ConditionResolution": {
      const { conditionId, questionId, payoutNumerators } = parsed.args;
      const numerators = (payoutNumerators as bigint[]).map((n) => n.toString());
      let winningOutcome = 0;
      let maxPayout = 0n;
      for (let i = 0; i < payoutNumerators.length; i++) {
        if (BigInt(payoutNumerators[i]) > maxPayout) {
          maxPayout = BigInt(payoutNumerators[i]);
          winningOutcome = i;
        }
      }

      enqueue("market_resolutions", {
        condition_id: conditionId.toString(), question_id: questionId.toString(),
        payout_numerators: numerators, winning_outcome: winningOutcome,
        block_number: blockNumber, tx_hash: txHash, log_index: logIndex,
        timestamp: ts,
      });
      break;
    }

    case "PayoutRedemption": {
      const { redeemer, collateralToken, conditionId, payout } = parsed.args;
      const redeemerAddr = (redeemer as string).toLowerCase();
      const condId = conditionId.toString();
      const payoutStr = payout.toString();
      const payoutUsdc = toUSDC(payoutStr);

      enqueue("redemptions", {
        redeemer: redeemerAddr,
        collateral_token: (collateralToken as string).toLowerCase(),
        condition_id: condId, payout: payoutStr,
        block_number: blockNumber, tx_hash: txHash, log_index: logIndex,
        timestamp: ts,
      });

      if (payoutUsdc > 0) {
        enqueue("trader_ledger", ledgerRow(
          redeemerAddr, condId, 0,
          "redemption", 0, payoutUsdc, 0,
          blockNumber, txHash, logIndex, ts,
        ));
      }
      break;
    }

    case "TransferSingle": {
      const operator = (parsed.args[0] as string).toLowerCase();
      const from = (parsed.args[1] as string).toLowerCase();
      const to = (parsed.args[2] as string).toLowerCase();
      const id = parsed.args[3] as bigint;
      const value = parsed.args[4] as bigint;

      enqueue("transfers", {
        operator, from_addr: from, to_addr: to,
        token_id: id.toString(), value: value.toString(),
        block_number: blockNumber, tx_hash: txHash, log_index: logIndex,
        timestamp: ts,
      });
      break;
    }

    case "TransferBatch": {
      const operator = (parsed.args[0] as string).toLowerCase();
      const from = (parsed.args[1] as string).toLowerCase();
      const to = (parsed.args[2] as string).toLowerCase();
      const ids = parsed.args[3] as bigint[];
      const values = parsed.args[4] as bigint[];

      for (let i = 0; i < ids.length; i++) {
        enqueue("transfers", {
          operator, from_addr: from, to_addr: to,
          token_id: ids[i].toString(), value: values[i].toString(),
          block_number: blockNumber, tx_hash: txHash, log_index: logIndex,
          timestamp: ts,
        });
      }
      break;
    }

    case "PositionSplit": {
      const { stakeholder, collateralToken, conditionId, partition, amount } = parsed.args;
      const stakeAddr = (stakeholder as string).toLowerCase();
      const condId = conditionId.toString();
      const amtStr = amount.toString();
      const amtUsdc = toUSDC(amtStr);
      const partArr = (partition as bigint[]);
      const outcomeCount = partArr.length;
      const costPerOutcome = amtUsdc / outcomeCount;

      enqueue("splits", {
        stakeholder: stakeAddr,
        collateral_token: (collateralToken as string).toLowerCase(),
        condition_id: condId, partition: partArr.map((p) => p.toString()),
        amount: amtStr,
        block_number: blockNumber, tx_hash: txHash, log_index: logIndex,
        timestamp: ts,
      });

      for (let i = 0; i < outcomeCount; i++) {
        enqueue("trader_ledger", ledgerRow(
          stakeAddr, condId, i,
          "split", amtUsdc, -costPerOutcome, costPerOutcome,
          blockNumber, txHash, logIndex, ts,
        ));
      }
      break;
    }

    case "PositionsMerge": {
      const { stakeholder, collateralToken, conditionId, partition, amount } = parsed.args;
      const stakeAddr = (stakeholder as string).toLowerCase();
      const condId = conditionId.toString();
      const amtStr = amount.toString();
      const amtUsdc = toUSDC(amtStr);
      const partArr = (partition as bigint[]);
      const outcomeCount = partArr.length;
      const proceedsPerOutcome = amtUsdc / outcomeCount;

      enqueue("merges", {
        stakeholder: stakeAddr,
        collateral_token: (collateralToken as string).toLowerCase(),
        condition_id: condId, partition: partArr.map((p) => p.toString()),
        amount: amtStr,
        block_number: blockNumber, tx_hash: txHash, log_index: logIndex,
        timestamp: ts,
      });

      for (let i = 0; i < outcomeCount; i++) {
        enqueue("trader_ledger", ledgerRow(
          stakeAddr, condId, i,
          "merge", -amtUsdc, proceedsPerOutcome, proceedsPerOutcome,
          blockNumber, txHash, logIndex, ts,
        ));
      }
      break;
    }
  }

  lastProcessedBlock = Math.max(lastProcessedBlock, blockNumber);
}
