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
import parquet from '@dsnp/parquetjs';
import { ethers } from 'ethers';
import * as fs from 'fs';
import * as crypto from 'crypto';
import { exit } from 'process';
import { PortalClient } from '@subsquid/pipes/portal-client';
import { createDefaultLogger } from '@subsquid/pipes';

// ============================================================================
// Configuration
// ============================================================================

/** Target block number to process up to */
const TO_BLOCK = 24440000;

/** Number of transfers to accumulate before writing to a parquet file */
const TRANSFERS_IN_CHUNK = 1000000;

/** Directory where parquet files will be stored */
const OUTPUT_DIR = 'data';

/** Subsquid portal endpoint for Ethereum mainnet */
const PORTAL_URL = 'https://portal.sqd.dev/datasets/ethereum-mainnet';

/** RPC URL for token metadata enrichment */
const RPC_URL = "https://eth.meowrpc.com"; //'https://eth.llamarpc.com'; //'https://ethereum-public.nodies.app';

/** File to append new contract addresses */
const APPEND_OUTPUT_FILE = 'output_append.txt';

/** File to append seen contracts (address + block number) in JSON Lines format */
const SEEN_CONTRACTS_FILE = 'seen_contracts.json';

const TRANSFER_EVENT_SIGNATURE = '0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef';
const APPROVE_EVENT_SIGNATURE = '0x8c5be1e5ebec7d5bd14f71427d1e84f3dd0314c0f7b2291e5b200ac8c7c3b925';

// ERC20 ABI for the functions we need
const ERC20_ABI = [
  'function name() view returns (string)',
  'function symbol() view returns (string)',
  'function decimals() view returns (uint8)'
];

// Multicall3 contract ABI with tryAggregate for handling individual failures
const MULTICALL3_ABI = [
  'function tryAggregate(bool requireSuccess, (address target, bytes callData)[]) view returns ((bool success, bytes returnData)[])'
];

// Standard Multicall3 address on Ethereum mainnet
const MULTICALL3_ADDRESS = '0xcA11bde05977b3631167028862bE2a173976CA11';

// Rate limiting for RPC calls
let lastRpcCallTime = 0;
const RPC_RATE_LIMIT_MS = 200;

/**
 * Ensures minimum delay between RPC calls to avoid rate limiting
 */
async function rateLimitDelay(): Promise<void> {
  const now = Date.now();
  const timeSinceLastCall = now - lastRpcCallTime;
  if (timeSinceLastCall < RPC_RATE_LIMIT_MS) {
    await new Promise(resolve => setTimeout(resolve, RPC_RATE_LIMIT_MS - timeSinceLastCall));
  }
  lastRpcCallTime = Date.now();
}

// Parquet compression type
const PARQUET_COMPRESSION = 'GZIP';

// ============================================================================
// Parquet Schema Definitions
// ============================================================================

/**
 * Schema for storing ERC20 token transfer transfers.
 */
const transferSchema = new parquet.ParquetSchema({
  blockNumber: { type: 'INT64', compression: PARQUET_COMPRESSION },
  logIndex: { type: 'INT64', compression: PARQUET_COMPRESSION },
  transactionIndex: { type: 'INT64', compression: PARQUET_COMPRESSION },
  tokenAddress: { type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 20, compression: PARQUET_COMPRESSION },
  from: { type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 20, optional: true, compression: PARQUET_COMPRESSION },
  to: { type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 20, optional: true, compression: PARQUET_COMPRESSION },
  value: { type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 32, optional: true, compression: PARQUET_COMPRESSION }
});

/**
 * Schema for storing ERC20 token approval events.
 */
const approveSchema = new parquet.ParquetSchema({
  blockNumber: { type: 'INT64', compression: PARQUET_COMPRESSION },
  logIndex: { type: 'INT64', compression: PARQUET_COMPRESSION },
  transactionIndex: { type: 'INT64', compression: PARQUET_COMPRESSION },
  tokenAddress: { type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 20, compression: PARQUET_COMPRESSION },
  owner: { type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 20, optional: true, compression: PARQUET_COMPRESSION },
  spender: { type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 20, optional: true, compression: PARQUET_COMPRESSION },
  value: { type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 32, optional: true, compression: PARQUET_COMPRESSION }
});

/**
 * Schema for storing ERC20 contract metadata.
 * Schema matches split_contracts_to_parquet.js
 */
const contractSchema = new parquet.ParquetSchema({
  number: { type: 'UINT_64', compression: PARQUET_COMPRESSION },
  decimals: { type: 'UINT_8', optional: true, compression: PARQUET_COMPRESSION },
  address: { type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 20, compression: PARQUET_COMPRESSION },
  name: { type: 'UTF8', optional: true, compression: PARQUET_COMPRESSION },
  symbol: { type: 'UTF8', optional: true, compression: PARQUET_COMPRESSION }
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
 * Calculates SHA256 hash from all files in a directory.
 * @param dirPath - Path to the directory
 * @returns First 8 characters of the SHA256 hash of all file contents
 */
function calculateDirHash(dirPath: string): string {
  const hash = crypto.createHash('sha256');
  const files = fs.readdirSync(dirPath).sort(); // Sort for consistent ordering
  
  for (const file of files) {
    const filePath = `${dirPath}/${file}`;
    const fileContent = fs.readFileSync(filePath);
    hash.update(fileContent);
  }
  
  return hash.digest('hex').substring(0, 8);
}

/**
 * Determines the last processed block from existing parquet files.
 * @returns The block number to resume from (0 if no files exist)
 */
function getLastProcessedBlock(): number {
  try {
    const chunks = fs.readdirSync(OUTPUT_DIR);
    const validChunks = chunks.filter(v => /^[0-9]{10}-[0-9]{10}(-[0-9a-f]{8})?$/.test(v));
    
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

/**
 * Creates an ethers RPC provider
 */
let rpcProvider: ethers.JsonRpcProvider | null = null;

function getRpcProvider(): ethers.JsonRpcProvider {
  if (!rpcProvider) {
    rpcProvider = new ethers.JsonRpcProvider(RPC_URL);
  }
  return rpcProvider;
}

/**
 * Fetches ERC20 metadata for a single contract.
 * @param address - The contract address
 * @param number - The block number associated with the contract
 * @returns Contract object with address, number, name, symbol, and decimals
 */
async function fetchSingleContractMetadata(address: string, number: number): Promise<any> {
  await rateLimitDelay();
  
  const provider = getRpcProvider();
  const erc20Interface = new ethers.Interface(ERC20_ABI);
  const multicall = new ethers.Contract(MULTICALL3_ADDRESS, MULTICALL3_ABI, provider);

  let name: string | null = null;
  let symbol: string | null = null;
  let decimals: number | null = null;

  try {
    const blockTag = await provider.getBlockNumber() - 1;
    
    // Prepare calls for this single contract
    const calls = [
      { target: address, callData: erc20Interface.encodeFunctionData('name', []) },
      { target: address, callData: erc20Interface.encodeFunctionData('symbol', []) },
      { target: address, callData: erc20Interface.encodeFunctionData('decimals', []) }
    ];

    const results = await multicall.tryAggregate.staticCall(false, calls, { blockTag });

    // Decode name
    try {
      const nameResult = results[0];
      if (nameResult && nameResult.success && nameResult.returnData) {
        const decoded = erc20Interface.decodeFunctionResult('name', nameResult.returnData)[0];
        if (decoded && decoded.length > 0) name = decoded;
      }
    } catch (e) { /* name call failed, keep null */ }

    // Decode symbol
    try {
      const symbolResult = results[1];
      if (symbolResult && symbolResult.success && symbolResult.returnData) {
        const decoded = erc20Interface.decodeFunctionResult('symbol', symbolResult.returnData)[0];
        if (decoded && decoded.length > 0) symbol = decoded;
      }
    } catch (e) { /* symbol call failed, keep null */ }

    // Decode decimals
    try {
      const decimalsResult = results[2];
      if (decimalsResult && decimalsResult.success && decimalsResult.returnData) {
        decimals = Number(erc20Interface.decodeFunctionResult('decimals', decimalsResult.returnData)[0]);
      }
    } catch (e) { /* decimals call failed, keep null */ }
  } catch (error) {
    console.error(`Single contract fetch failed for ${address}:`, (error as Error).message);
  }

  return {
    address: Buffer.from(address.substring(2), 'hex'),
    number,
    name,
    symbol,
    decimals
  };
}

/**
 * Fetches ERC20 metadata for a batch of contracts using Multicall3.
 * @param batchAddresses - Array of contract addresses in this batch
 * @param addressMap - Map of address to block number
 * @returns Array of contract metadata objects
 */
async function fetchContractMetadataBatch(batchAddresses: string[], addressMap: Map<string, number>): Promise<any[]> {
  await rateLimitDelay();
  
  const provider = getRpcProvider();
  const erc20Interface = new ethers.Interface(ERC20_ABI);
  const multicall = new ethers.Contract(MULTICALL3_ADDRESS, MULTICALL3_ABI, provider);

  // Prepare calls for name, symbol, decimals for this batch
  const calls = [];
  for (const address of batchAddresses) {
    calls.push({
      target: address,
      callData: erc20Interface.encodeFunctionData('name', [])
    });
  }
  for (const address of batchAddresses) {
    calls.push({
      target: address,
      callData: erc20Interface.encodeFunctionData('symbol', [])
    });
  }
  for (const address of batchAddresses) {
    calls.push({
      target: address,
      callData: erc20Interface.encodeFunctionData('decimals', [])
    });
  }

  const results = await multicall.tryAggregate.staticCall(false, calls, { blockTag: await provider.getBlockNumber() - 1 });

  const batchMetadata: any[] = [];
  for (let i = 0; i < batchAddresses.length; i++) {
    const address = batchAddresses[i];
    const nameIdx = i;
    const symbolIdx = i + batchAddresses.length;
    const decimalsIdx = i + batchAddresses.length * 2;

    let name: string | null = null;
    let symbol: string | null = null;
    let decimals: number | null = null;

    // Decode name
    try {
      const nameResult = results[nameIdx];
      if (nameResult && nameResult.success && nameResult.returnData) {
        const decoded = erc20Interface.decodeFunctionResult('name', nameResult.returnData)[0];
        if (decoded && decoded.length > 0) name = decoded;
      }
    } catch (e) { /* name call failed, keep null */ }

    // Decode symbol
    try {
      const symbolResult = results[symbolIdx];
      if (symbolResult && symbolResult.success && symbolResult.returnData) {
        const decoded = erc20Interface.decodeFunctionResult('symbol', symbolResult.returnData)[0];
        if (decoded && decoded.length > 0) symbol = decoded;
      }
    } catch (e) { /* symbol call failed, keep null */ }

    // Decode decimals
    try {
      const decimalsResult = results[decimalsIdx];
      if (decimalsResult && decimalsResult.success && decimalsResult.returnData) {
        decimals = Number(erc20Interface.decodeFunctionResult('decimals', decimalsResult.returnData)[0]);
      }
    } catch (e) { /* decimals call failed, keep null */ }

    batchMetadata.push({
      address: Buffer.from(address.substring(2), 'hex'),
      number: addressMap.get(address)!,
      name,
      symbol,
      decimals
    });
  }

  return batchMetadata;
}

/**
 * Fetches ERC20 metadata (name, symbol, decimals) for multiple contracts using Multicall3.
 * Retries failed batches with batch size 1 (one contract at a time).
 * @param contracts - Array of contracts with address and number properties
 * @returns Array of contract objects with address, number, name, symbol, and decimals
 */
async function fetchErc20Metadata(contracts: { address: string; number: number }[]): Promise<any[]> {
  if (contracts.length === 0) {
    return [];
  }

  const BATCH_SIZE = 20; // Process in small batches to avoid RPC errors
  const allMetadata: any[] = [];

  // Get unique addresses while keeping the first occurrence of each address
  const addressMap = new Map<string, number>();
  for (const contract of contracts) {
    const addr = contract.address.toLowerCase();
    if (!addressMap.has(addr)) {
      addressMap.set(addr, contract.number);
    }
  }

  const uniqueAddresses = Array.from(addressMap.keys());

  // Process in batches
  for (let batchStart = 0; batchStart < uniqueAddresses.length; batchStart += BATCH_SIZE) {
    const batchEnd = Math.min(batchStart + BATCH_SIZE, uniqueAddresses.length);
    const batchAddresses = uniqueAddresses.slice(batchStart, batchEnd);
    
    try {
      const batchMetadata = await fetchContractMetadataBatch(batchAddresses, addressMap);
      allMetadata.push(...batchMetadata);
    } catch (error) {
      console.error(`Multicall batch ${Math.floor(batchStart / BATCH_SIZE) + 1} failed, retrying individually:`, (error as Error).message);
      
      // Retry each contract individually with batch size 1
      for (const address of batchAddresses) {
        try {
          const metadata = await fetchSingleContractMetadata(address, addressMap.get(address)!);
          allMetadata.push(metadata);
        } catch (retryError) {
          console.error(`Individual retry failed for ${address}:`, (retryError as Error).message);
          // Add contract with null metadata on individual failure too
          allMetadata.push({
            address: Buffer.from(address.substring(2), 'hex'),
            number: addressMap.get(address)!,
            name: null,
            symbol: null,
            decimals: null
          });
        }
      }
    }

    // Small delay between batches
    if (batchEnd < uniqueAddresses.length) {
      await new Promise(resolve => setTimeout(resolve, 50));
    }
  }

  return allMetadata;
}

// ============================================================================
// Main Processing Function
// ============================================================================

/**
 * Loads seenContracts from the seen_contracts.json file.
 * The JSON file has one contract (address + number) per line.
 * @returns Set of contract addresses that have already been processed
 */
function loadSeenContracts(cutoff: number): Set<string> {
  const seenContracts = new Set<string>();
  
  try {
    const fileContent = fs.readFileSync(SEEN_CONTRACTS_FILE, 'utf-8');
    const lines = fileContent.split('\n').filter(line => line.trim().length > 0);
    
    for (const line of lines) {
      try {
        const metadata = JSON.parse(line);
        if (metadata.address && metadata.number < cutoff) {
          const addr = metadata.address.toLowerCase();
          seenContracts.add(addr.startsWith('0x') ? addr : '0x' + addr);
        }
      } catch (e) {
        // Skip invalid JSON lines
      }
    }
    
    console.log(`Loaded ${seenContracts.size} seen contracts from ${SEEN_CONTRACTS_FILE}`);
  } catch (error) {
    console.log(`Could not load ${SEEN_CONTRACTS_FILE}, starting with empty seenContracts`);
  }
  
  return seenContracts;
}

async function main(): Promise<void> {

  // Determine where to start processing (resume from last block)
  const lastBlock = getLastProcessedBlock();
  console.log(`Resuming from block ${lastBlock}`);

  // Track the last block that was written (for chunk continuity)
  let lastWrittenBlock = lastBlock;

  // Load seenContracts from ERC20 metadata file
  const seenContracts = loadSeenContracts(lastBlock);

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
    // trace: {
    //   type: true,
    //   error: true,
    //   createResultAddress: true,
    // }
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
      to:   TO_BLOCK,
    },
  })
  // .addTrace({
  //   request: {
  //     type: ["create"]
  //   },
  //   range: {
  //     from: lastBlock,
  //     to:   TO_BLOCK,
  //   }
  // })

  const logger = createDefaultLogger({
    level: "trace"
  })

  
  const portalClient = new PortalClient({
    url: PORTAL_URL,
    // http: {
      // headers: {
      //   "accept-encoding": "deflate",
      // },
    //   logger: logger,
      // hooks: {
      //   onBeforeRequest: (req) => {
      //     console.log('[Portal Debug] Request:', req.method, req.url);
      //     console.log('[Portal Debug] Request headers:', Object.fromEntries(req.headers));
      //   },
        // onSuccess: (req, res) => {
        //   console.log('[Portal Debug] Response:', res.status, res.url);
        //   console.log('[Portal Debug] Response headers:', Object.fromEntries(res.headers));
        // },
        // onError: (req, error) => {
        //   console.error('[Portal Debug] Error:', error.message, req.url);
        // }
    //   }
    // },
    minBytes: 10_485_760 * 4,
    maxBytes: 10_485_760 * 16
  });


  // Create the data source pipeline with evmDecoder and rpcEnricher
  const source = evmPortalSource({
    portal: portalClient, //PORTAL_URL,
    query
  });

  // Buffers to accumulate transfers and approves before writing to parquet
  const transferBuffer: any[] = [];
  const approveBuffer: any[] = [];
  
  // Buffer for contracts in current chunk
  const contractBuffer: any[] = [];


  // Process incoming data from the portal
  for await (const { data } of source as any) {
    let contractMap = new Map<string, number>();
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
        if (!contractMap.has(tokenAddress)) {
          contractMap.set(tokenAddress, blockNumber)
        }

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
      // for (const trace of block.traces) {
      //   if (trace.type !== 'create' || trace.error !== null) {
      //     continue;
      //   }
      //   contractAddresses.push({
      //     number: block.header.number,
      //     address: trace.result.address
      //   });
      // }
    }

    for (const [address, number] of contractMap.entries()) {
      if (!seenContracts.has(address)) {
        seenContracts.add(address);
        contractAddresses.push({
          number,
          address
        })
      }
    }

    // Fetch ERC20 metadata for new contracts using RPC multicall
    if (contractAddresses.length > 0) {
      const metadata = await fetchErc20Metadata(contractAddresses);
      for (const contract of metadata) {
        contractBuffer.push(contract);
      }
    }

    // Check if we should write a chunk based on transfer count
    if (transferBuffer.length >= TRANSFERS_IN_CHUNK) {
      // Determine the block boundaries for this chunk
      // The chunk ends at the block number of the TRANSFERS_IN_CHUNK-th transfer
      const chunkEndBlock = transferBuffer[TRANSFERS_IN_CHUNK - 1].blockNumber;
      
      // First block is the last block written + 1 (or lastBlock for first chunk)
      const chunkStartBlock = lastWrittenBlock;
      
      // Write the chunk and keep leftovers
      await writeChunk(transferBuffer, approveBuffer, contractBuffer, chunkStartBlock, chunkEndBlock);
      
      // Update lastWrittenBlock for next chunk
      lastWrittenBlock = chunkEndBlock;
    }
  }

  // Write any remaining data in the buffers
  if (transferBuffer.length > 0 || approveBuffer.length > 0) {
    // First block is the last block written + 1 (or lastBlock for first chunk)
    const chunkStartBlock = lastWrittenBlock;
    const chunkEndBlock = transferBuffer[transferBuffer.length - 1]?.blockNumber ?? 
                          (approveBuffer[approveBuffer.length - 1]?.blockNumber ?? 0);
    
    await writeChunk(transferBuffer, approveBuffer, contractBuffer, chunkStartBlock, chunkEndBlock);
  }
}

/**
 * Appends contracts to the seen_contracts.json file (JSON Lines format).
 * @param contracts - Array of contract objects to append
 */
function appendSeenContracts(contracts: any[]): void {
  if (contracts.length === 0) return;
  
  const lines: string[] = [];
  for (const contract of contracts) {
    // Convert Buffer address to hex string (without 0x prefix)
    const addressHex = contract.address.toString('hex');
    const line = JSON.stringify({
      address: addressHex,
      number: contract.number
    });
    lines.push(line);
  }
  
  fs.appendFileSync(SEEN_CONTRACTS_FILE, lines.join('\n') + '\n');
  console.log(`Appended ${contracts.length} contracts to ${SEEN_CONTRACTS_FILE}`);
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
    // Create output directory path (without hash initially)
    const dirPath = `${OUTPUT_DIR}/${zeroPad(firstBlock, 10)}-${zeroPad(lastBlock, 10)}`;
    fs.mkdirSync(dirPath, { recursive: true });

    // Write transfers to parquet file (if any)
    if (lastTransferIndex > 0) {
      const transfersPath = `${dirPath}/transfers.parquet`;
      const transferWriter = await parquet.ParquetWriter.openFile(transferSchema, transfersPath);
      
      for (let i = 0; i < lastTransferIndex; i++) {
        await transferWriter.appendRow(transfers[i]);
      }
      
      await transferWriter.close();
      console.log(`Wrote ${lastTransferIndex} transfers to ${transfersPath}`);
    }

    // Write approves to parquet file (if any)
    if (lastApproveIndex > 0) {
      const approvesPath = `${dirPath}/approves.parquet`;
      const approveWriter = await parquet.ParquetWriter.openFile(approveSchema, approvesPath);
      
      for (let i = 0; i < lastApproveIndex; i++) {
        await approveWriter.appendRow(approves[i]);
      }
      
      await approveWriter.close();
      console.log(`Wrote ${lastApproveIndex} approves to ${approvesPath}`);
    }
    
    // Write contracts to parquet file (if any)
    if (lastContractIndex > 0) {
      const contractsPath = `${dirPath}/contracts.parquet`;
      const contractWriter = await parquet.ParquetWriter.openFile(contractSchema, contractsPath);
      
      const contractsToWrite = [];
      for (let i = 0; i < lastContractIndex; i++) {
        await contractWriter.appendRow(contracts[i]);
        contractsToWrite.push(contracts[i]);
      }
      
      await contractWriter.close();
      console.log(`Wrote ${lastContractIndex} contracts to ${contractsPath}`);
      
      // Append contracts to seen_contracts.json
      appendSeenContracts(contractsToWrite);
    }

    // Calculate SHA256 hash from all files in the chunk directory
    const chunkHash = calculateDirHash(dirPath);
    const newDirPath = `${OUTPUT_DIR}/${zeroPad(firstBlock, 10)}-${zeroPad(lastBlock, 10)}-${chunkHash}`;
    fs.renameSync(dirPath, newDirPath);
    console.log(`Renamed chunk directory to include hash: ${chunkHash}`);
  }

  // Remove written entries from buffers, keeping leftovers for next chunk
  transfers.splice(0, lastTransferIndex);
  approves.splice(0, lastApproveIndex);
  contracts.splice(0, lastContractIndex);
}

// Execute the main function
void main();
