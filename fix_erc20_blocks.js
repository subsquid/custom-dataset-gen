/**
 * Fix ERC20 block numbers by verifying contract creation blocks via ETH RPC
 * For addresses with multiple entries, verifies which block is the actual creation block
 */

const fs = require('fs');
const path = require('path');

// Configuration
const RPC_URL = process.env.ETHEREUM_RPC_URL || 'https://ethereum.publicnode.com';
const INPUT_FILE = path.join(__dirname, 'erc20_with_blocks.json');
const OUTPUT_FILE = path.join(__dirname, 'erc20_blocks_fixed.json');
const BATCH_DELAY = parseInt(process.env.BATCH_DELAY) || 2000;

/**
 * Fetch contract code at a specific block number via RPC
 * @param {string} address - Contract address
 * @param {number} blockNumber - Block number
 * @returns {Promise<string>} - Contract code (or null if error)
 */
async function getCodeAtBlock(address, blockNumber) {
  try {
    const response = await fetch(RPC_URL, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({
        jsonrpc: '2.0',
        method: 'eth_getCode',
        params: [address, `0x${blockNumber.toString(16)}`],
        id: 1,
      }),
    });

    if (!response.ok) {
      console.error(`HTTP error: ${response.status}`);
      return null;
    }

    const data = await response.json();
    return data.result;
  } catch (error) {
    console.error(`Error fetching code: ${error.message}`);
    return null;
  }
}

/**
 * Find the correct creation block by checking which block first has code
 * Uses binary search to be efficient
 * @param {string} address - Contract address
 * @param {number[]} blockNumbers - Array of candidate block numbers
 * @returns {Promise<number>} - The correct block number
 */
async function findCreationBlock(address, blockNumbers) {
  // Sort block numbers in ascending order
  const sorted = [...blockNumbers].sort((a, b) => a - b);
  
  // Check each block from earliest to latest to find first with code
  for (const blockNum of sorted) {
    const code = await getCodeAtBlock(address, blockNum);
    if (code && code !== '0x') {
      return blockNum;
    }
    // Small delay to avoid rate limiting
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  
  // If no block has code, return the earliest block
  // (might be a pre-Compiled contract or other edge case)
  console.warn(`  Warning: No block with code found for ${address}, using earliest block`);
  return sorted[0];
}

/**
 * Main function
 */
async function main() {
  console.log('Starting ERC20 block number verification...');
  console.log(`RPC URL: ${RPC_URL}`);
  console.log(`Input file: ${INPUT_FILE}`);
  console.log(`Output file: ${OUTPUT_FILE}`);
  console.log('');

  // Read input file
  if (!fs.existsSync(INPUT_FILE)) {
    console.error(`Input file not found: ${INPUT_FILE}`);
    process.exit(1);
  }

  const fileContent = fs.readFileSync(INPUT_FILE, 'utf-8');
  const lines = fileContent.trim().split('\n').filter(line => line.trim());
  
  const entries = lines.map(line => JSON.parse(line));
  console.log(`Loaded ${entries.length} entries from input file`);

  // Group by address
  const addressMap = new Map();
  
  for (const entry of entries) {
    const addr = entry.address.toLowerCase();
    if (!addressMap.has(addr)) {
      addressMap.set(addr, []);
    }
    addressMap.get(addr).push({
      number: entry.number,
      originalNumber: entry.number,
    });
  }

  // Find duplicates
  const duplicates = [];
  const singles = [];
  
  for (const [addr, blocks] of addressMap.entries()) {
    if (blocks.length > 1) {
      duplicates.push({ address: addr, blocks: blocks });
    } else {
      singles.push({ address: addr, number: blocks[0].number });
    }
  }

  console.log(`Found ${singles.length} unique addresses with single entry`);
  console.log(`Found ${duplicates.length} addresses with multiple entries`);
  console.log('');

  // Process duplicates to find correct block
  console.log('Verifying duplicate addresses...');
  
  const fixedDuplicates = [];
  let processed = 0;
  
  for (const dup of duplicates) {
    processed++;
    if (processed % 10 === 0) {
      console.log(`  Processed ${processed}/${duplicates.length} duplicates...`);
    }
    
    const blockNumbers = dup.blocks.map(b => b.number);
    const correctBlock = await findCreationBlock(dup.address, blockNumbers);
    
    fixedDuplicates.push({
      address: dup.address,
      number: correctBlock,
    });
    
    // Delay between addresses to avoid rate limiting
    await new Promise(resolve => setTimeout(resolve, 200));
  }

  console.log('');
  console.log('Finished verifying duplicates');

  // Combine singles and fixed duplicates
  const fixedEntries = [
    ...singles,
    ...fixedDuplicates,
  ];

  // Sort by block number (original order not important, but nice to have)
  fixedEntries.sort((a, b) => a.number - b.number);

  // Write output file - one JSON object per line (same format as input)
  const outputLines = fixedEntries.map(e => 
    JSON.stringify({ address: e.address, number: e.number })
  );
  
  fs.writeFileSync(OUTPUT_FILE, outputLines.join('\n') + '\n');

  console.log(`\nWrote ${fixedEntries.length} entries to ${OUTPUT_FILE}`);
  console.log('Done!');
}

main().catch((error) => {
  console.error('Fatal error:', error);
  process.exit(1);
});
