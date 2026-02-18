import * as fs from 'fs';
import { ParquetSchema, ParquetWriter } from 'parquets';

// Read chunks.txt and parse ranges
const chunksContent = fs.readFileSync('chunks.txt', 'utf-8');
const ranges = chunksContent
  .trim()
  .split('\n')
  .map(line => {
    const [start, end] = line.split('-').map(s => parseInt(s, 10));
    return { start, end, name: line };
  });

console.log(`Loaded ${ranges.length} ranges`);

// Create a map to hold contracts for each range
const contractsByRange = new Map();
for (const range of ranges) {
  contractsByRange.set(range.name, []);
}

// Read erc20_metadata_final.json (one JSON per line)
const metadataPath = 'erc20_metadata_final.json';
const fileContent = fs.readFileSync(metadataPath, 'utf-8');
const lines = fileContent.trim().split('\n');

console.log(`Processing ${lines.length} contracts...`);

// Parse each line and assign to appropriate range
let unmatchedCount = 0;
for (const line of lines) {
  if (!line.trim()) continue;
  
  try {
    const contract = JSON.parse(line);
    const number = contract.number;
    
    // Find the range that contains this block number
    const range = ranges.find(r => number >= r.start && number <= r.end);
    
    if (range) {
      contractsByRange.get(range.name).push(contract);
    } else {
      unmatchedCount++;
    }
  } catch (e) {
    console.error('Error parsing line:', e);
  }
}

console.log(`Contracts not matched to any range: ${unmatchedCount}`);

// Define the parquet schema
const schema = new ParquetSchema({
  number: { type: 'UINT_64' },
  decimals: { type: 'UINT_8' },
  address: { type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 20 },
  name: { type: 'UTF8' },
  symbol: { type: 'UTF8' }
});

// Write contracts to parquet files
async function writeParquetFiles() {
  let writtenCount = 0;
  
  for (const [rangeName, contracts] of contractsByRange) {
    if (contracts.length === 0) {
      console.log(`Range ${rangeName}: no contracts, skipping`);
      continue;
    }
    
    // Create directory
    const dirPath = `data_3/${rangeName}`;
    fs.mkdirSync(dirPath, { recursive: true });
    
    const filePath = `${dirPath}/contracts.parquet`;
    
    // Convert contracts to parquet format
    const parquetRecords = contracts.map(contract => ({
      number: contract.number,
      decimals: contract.decimals ?? 0,
      address: Buffer.from(contract.address.substring(2), 'hex'), // Remove '0x' and convert to buffer
      name: contract.name || '',
      symbol: contract.symbol || ''
    }));
    
    // Write to parquet file
    const writer = await ParquetWriter.openFile(schema, filePath);
    for (const record of parquetRecords) {
      await writer.appendRow(record);
    }
    await writer.close();
    
    writtenCount += contracts.length;
    console.log(`Range ${rangeName}: wrote ${contracts.length} contracts to ${filePath}`);
  }
  
  console.log(`Total contracts written: ${writtenCount}`);
}

writeParquetFiles().then(() => {
  console.log('Done!');
}).catch(err => {
  console.error('Error:', err);
  process.exit(1);
});
