/**
 * Append Dataset Module
 * 
 * This script fetches ERC20 Transfer and Approve events from Ethereum mainnet using Subsquid's portal,
 * enriches them with token metadata via RPC, and writes the data to Parquet files in chunks.
 * 
 * Both transfers and approves use the same chunk borders based on the minimum number of blocks
 * that contain at least 1M transfers. This ensures data alignment between the two datasets.
 * 
 * Contract metadata (from RPC enricher) is saved to separate contracts.parquet files,
 * with each contract saved only once (first occurrence by block number).
 */

import { evmPortalSource, EvmQueryBuilder, commonAbis, evmDecoder, rpcEnricher } from '@subsquid/pipes/evm';
import { ParquetSchema, ParquetWriter } from 'parquets';
import * as fs from 'fs';
import { exit } from 'process';

// ============================================================================
// Configuration
// ============================================================================

/** Target block number to process up to */
const TO_BLOCK = 24440000;

/** Number of transactions to accumulate before writing to a parquet file */
const TRANSACTIONS_IN_CHUNK = 1000000;

/** Directory where parquet files will be stored */
const OUTPUT_DIR = 'data';

/** Subsquid portal endpoint for Ethereum mainnet */
const PORTAL_URL = 'https://portal.sqd.dev/datasets/ethereum-mainnet';

/** RPC URL for token metadata enrichment */
const RPC_URL = 'https://ethereum-public.nodies.app';

/** File to append new contract addresses */
const APPEND_OUTPUT_FILE = 'output_append.txt';

const TRANSFER_EVENT_SIGNATURE = '0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef';
const APPROVE_EVENT_SIGNATURE = '0x8c5be1e5ebec7d5bd14f71427d1e84f3dd0314c0f7b2291e5b200ac8c7c3b925';

// ============================================================================
// Parquet Schema Definitions
// ============================================================================

/**
 * Schema for storing ERC20 token transfer transactions.
 */
const transferSchema = new ParquetSchema({
  blockNumber: { type: 'INT64' },
  logIndex: { type: 'INT64' },
  transactionIndex: { type: 'INT64' },
  tokenAddress: { type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 20 },
  from: { type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 20, optional: true },
  to: { type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 20, optional: true },
  value: { type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 32, optional: true }
});

/**
 * Schema for storing ERC20 token approval events.
 */
const approveSchema = new ParquetSchema({
  blockNumber: { type: 'INT64' },
  logIndex: { type: 'INT64' },
  transactionIndex: { type: 'INT64' },
  tokenAddress: { type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 20 },
  owner: { type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 20, optional: true },
  spender: { type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 20, optional: true },
  value: { type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 32, optional: true }
});

/**
 * Schema for storing ERC20 contract metadata.
 * Schema matches split_contracts_to_parquet.js
 */
const contractSchema = new ParquetSchema({
  number: { type: 'UINT_64' },
  decimals: { type: 'UINT_8', optional: true },
  address: { type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 20 },
  name: { type: 'UTF8', optional: true },
  symbol: { type: 'UTF8', optional: true }
});

// ============================================================================
// Helper Functions
// ============================================================================

/**
 * Pads a number with leading zeros to reach the specified length.
 * @param num - The number to pad
 * @param places - The target length
 * @returns Padded number as a string
 */
function zeroPad(num: number, places: number): string {
  return String(num).padStart(places, '0');
}

/**
 * Determines the last processed block from existing parquet files.
 * @returns The block number to resume from (0 if no files exist)
 */
function getLastProcessedBlock(): number {
  try {
    const chunks = fs.readdirSync(OUTPUT_DIR);
    const validChunks = chunks.filter(v => /^[0-9]*-[0-9]*$/.test(v));
    
    if (validChunks.length === 0) {
      return 0;
    }
    
    const lastProcessed = Math.max(...validChunks.map(v => parseInt(v.split("-")[1])));
    return lastProcessed + 1;
  } catch (error) {
    // Directory doesn't exist yet
    return 0;
  }
}

// ============================================================================
// Main Processing Function
// ============================================================================

async function main(): Promise<void> {
  // Determine where to start processing (resume from last block)
  const lastBlock = 23341166; //getLastProcessedBlock();
  console.log(`Resuming from block ${lastBlock}`);

  const query = new EvmQueryBuilder()
  .addFields({
    block: {
      number: true, hash: true, timestamp: true
    },
    log: {
      address: true,
      topics: true,
      data: true,
      transactionHash: false,
      logIndex: true,
      transactionIndex: true,
    },
    trace: {
      type: true,
      error: true,
      createResultAddress: true,
    }
  })
  .addLog({
    request: {
      topic0: [
        TRANSFER_EVENT_SIGNATURE, // Transfer
        APPROVE_EVENT_SIGNATURE   // Approve
      ], 
    },
    range: {
      from: lastBlock,
      to:   23341166 //TO_BLOCK,
    },
  })
  .addTrace({
    request: {
      type: ["create"]
    },
    range: {
      from: lastBlock,
      to:   23341166 //TO_BLOCK,
    }
  })

  

  // Create the data source pipeline with evmDecoder and rpcEnricher
  const source = evmPortalSource({
    portal: PORTAL_URL,
    query
  });

  // Buffers to accumulate transfers and approves before writing to parquet
  const transferBuffer: any[] = [];
  const approveBuffer: any[] = [];
  
  // Buffer for contracts in current chunk
  const contractBuffer: any[] = [];

  // Process incoming data from the portal
  for await (const { data } of source as any) {
    let contractAddresses = [];
    for (const block of data.blocks) {
      for (const log of block.logs) {
        const tokenAddress = log.address.toLowerCase();
        const logIndex = log.logIndex;
        const transactionIndex = log.transactionIndex;
        const blockNumber = block.header.number;
        const data_args = log.data.substring(2).match(/.{1,64}/g)?.map((v: string) => "0x" + v);
        const args = log.topics.concat(data_args ? data_args : []);
        const signature = args[0];
        const arg1 = args[1] ? Buffer.from(args[1].substring(2 + 24) ?? '', 'hex') : null;
        const arg2 = args[2] ? Buffer.from(args[2].substring(2 + 24) ?? '', 'hex') : null;
        const arg3 = args[3] ? Buffer.from(args[3].substring(2), 'hex') : null;
        

        if (signature === TRANSFER_EVENT_SIGNATURE) {
          transferBuffer.push({
            blockNumber,
            logIndex,
            transactionIndex,
            tokenAddress: Buffer.from(tokenAddress?.substring(2) ?? '', 'hex'),
            from: arg1,
            to: arg2,
            value: arg3,
          });
        }

        if (signature === APPROVE_EVENT_SIGNATURE) {
          approveBuffer.push({
            blockNumber,
            logIndex,
            transactionIndex,
            tokenAddress: Buffer.from(tokenAddress?.substring(2) ?? '', 'hex'),
            owner: arg1,
            spender: arg2,
            value: arg3,
          });
        }
      }
      for (const trace of block.traces) {
        if (trace.type !== 'create' || trace.error !== null) {
          continue;
        }
        contractAddresses.push({
          number: block.header.number,
          address: trace.result.address
        });
      }
    }

    console.log(contractAddresses)

    // Check if we should write a chunk based on transfer count
    if (transferBuffer.length >= TRANSACTIONS_IN_CHUNK) {
      // Determine the block boundaries for this chunk
      // The chunk ends at the block number of the TRANSACTIONS_IN_CHUNK-th transfer
      const chunkEndBlock = transferBuffer[TRANSACTIONS_IN_CHUNK - 1].blockNumber;
      const chunkStartBlock = transferBuffer[0].blockNumber;
      
      // Write the chunk and keep leftovers
      await writeChunk(transferBuffer, approveBuffer, contractBuffer, chunkStartBlock, chunkEndBlock);
    }
  }

  // Write any remaining data in the buffers
  if (transferBuffer.length > 0 || approveBuffer.length > 0) {
    const chunkStartBlock = transferBuffer[0]?.blockNumber ?? 
                           (approveBuffer[0]?.blockNumber ?? 0);
    const chunkEndBlock = transferBuffer[transferBuffer.length - 1]?.blockNumber ?? 
                          (approveBuffer[approveBuffer.length - 1]?.blockNumber ?? 0);
    
    await writeChunk(transferBuffer, approveBuffer, contractBuffer, chunkStartBlock, chunkEndBlock);
  }
}

/**
 * Writes a chunk of transfers, approves, and contracts to parquet files.
 * Stops writing when the block border is reached, leaving leftovers in buffers.
 * 
 * @param transfers - Array of transfer records (may be modified by this function)
 * @param approves - Array of approval records (may be modified by this function)
 * @param contracts - Array of contract records (may be modified by this function)
 * @param firstBlock - First block number in the chunk
 * @param lastBlock - Last block number boundary for this chunk
 */
async function writeChunk(
  transfers: any[], 
  approves: any[], 
  contracts: any[],
  firstBlock: number, 
  lastBlock: number
): Promise<void> {
  if (firstBlock === 0 || lastBlock === 0) {
    return;
  }

  // Find the last index of transfers that belong in this chunk (blockNumber <= lastBlock)
  let lastTransferIndex = 0;
  for (let i = 0; i < transfers.length; i++) {
    if (transfers[i].blockNumber > lastBlock) {
      break;
    }
    lastTransferIndex = i + 1;
  }

  // Find the last index of approves that belong in this chunk (blockNumber <= lastBlock)
  let lastApproveIndex = 0;
  for (let i = 0; i < approves.length; i++) {
    if (approves[i].blockNumber > lastBlock) {
      break;
    }
    lastApproveIndex = i + 1;
  }
  
  // Find the last index of contracts that belong in this chunk (number <= lastBlock)
  let lastContractIndex = 0;
  for (let i = 0; i < contracts.length; i++) {
    if (contracts[i].number > lastBlock) {
      break;
    }
    lastContractIndex = i + 1;
  }

  // Only write if we have at least some data in this chunk
  if (lastTransferIndex > 0 || lastApproveIndex > 0 || lastContractIndex > 0) {
    // Create output directory path
    const dirPath = `${OUTPUT_DIR}/${zeroPad(firstBlock, 8)}-${zeroPad(lastBlock, 8)}`;
    fs.mkdirSync(dirPath, { recursive: true });

    // Write transfers to parquet file (if any)
    if (lastTransferIndex > 0) {
      const transfersPath = `${dirPath}/transactions.parquet`;
      const transferWriter = await ParquetWriter.openFile(transferSchema, transfersPath);
      
      for (let i = 0; i < lastTransferIndex; i++) {
        await transferWriter.appendRow(transfers[i]);
      }
      
      await transferWriter.close();
      console.log(`Wrote ${lastTransferIndex} transfers to ${transfersPath}`);
    }

    // Write approves to parquet file (if any)
    if (lastApproveIndex > 0) {
      const approvesPath = `${dirPath}/approves.parquet`;
      const approveWriter = await ParquetWriter.openFile(approveSchema, approvesPath);
      
      for (let i = 0; i < lastApproveIndex; i++) {
        await approveWriter.appendRow(approves[i]);
      }
      
      await approveWriter.close();
      console.log(`Wrote ${lastApproveIndex} approves to ${approvesPath}`);
    }
    
    // Write contracts to parquet file (if any)
    if (lastContractIndex > 0) {
      const contractsPath = `${dirPath}/contracts.parquet`;
      const contractWriter = await ParquetWriter.openFile(contractSchema, contractsPath);
      
      for (let i = 0; i < lastContractIndex; i++) {
        await contractWriter.appendRow(contracts[i]);
      }
      
      await contractWriter.close();
      console.log(`Wrote ${lastContractIndex} contracts to ${contractsPath}`);
    }
  }

  // Remove written entries from buffers, keeping leftovers for next chunk
  transfers.splice(0, lastTransferIndex);
  approves.splice(0, lastApproveIndex);
  contracts.splice(0, lastContractIndex);
}

// Execute the main function
void main();
