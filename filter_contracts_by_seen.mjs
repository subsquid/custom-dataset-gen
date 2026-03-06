import * as fs from 'fs';
import * as path from 'path';
import { ParquetReader } from 'parquets';
import { ParquetWriter } from '@dsnp/parquetjs';

// Helper to convert Buffer address to hex string (lowercase, without 0x prefix for matching)
function addressToHex(buffer) {
  if (!buffer) return null;
  if (Buffer.isBuffer(buffer)) {
    return buffer.toString('hex').toLowerCase();
  }
  return Buffer.from(buffer).toString('hex').toLowerCase();
}

// Load seen_contracts.json (JSONL format) into a Set for fast lookup
// Key format: "address:number"
function loadSeenContracts(filePath) {
  const content = fs.readFileSync(filePath, 'utf-8');
  const lines = content.trim().split('\n');
  const seenSet = new Set();
  
  for (const line of lines) {
    if (line.trim()) {
      const record = JSON.parse(line);
      // Use lowercase address (without 0x prefix) as key
      const addr = record.address.toLowerCase();
      const key = `${addr}:${record.number}`;
      seenSet.add(key);
    }
  }
  
  return seenSet;
}

// Find all contracts.parquet files in data directory
function findContractsParquetFiles(dir) {
  const files = [];
  const entries = fs.readdirSync(dir, { withFileTypes: true });
  
  for (const entry of entries) {
    const fullPath = path.join(dir, entry.name);
    if (entry.isDirectory()) {
      const contractPath = path.join(fullPath, 'contracts.parquet');
      if (fs.existsSync(contractPath)) {
        files.push(contractPath);
      }
    }
  }
  return files;
}

// Read all records from a parquet file using @dsnp/parquetjs
async function readParquetFile(filePath) {
  try {
    const reader = await ParquetReader.openFile(filePath);
    const cursor = reader.getCursor();
    const records = [];
    
    let row;
    while ((row = await cursor.next()) !== null) {
      records.push(row);
    }
    await reader.close();
    return records;
  } catch (err) {
    console.error(`Error reading ${filePath}: ${err.message}`);
    return null;
  }
}

// Define schema for @dsnp/parquetjs
const schema = {
  number: { type: 'INT64', optional: false },
  address: { type: 'BYTE_ARRAY', optional: false },
  decimals: { type: 'INT32', optional: true },
  name: { type: 'BYTE_ARRAY', optional: true },
  symbol: { type: 'BYTE_ARRAY', optional: true }
};

// Write records to a parquet file
async function writeParquetFile(filePath, records) {
  const writer = await ParquetWriter.openFile(schema, filePath);
  
  for (const record of records) {
    await writer.appendRow(record);
  }
  
  await writer.close();
}

async function main() {
  console.log('Loading seen_contracts.json...');
  const seenContracts = loadSeenContracts('seen_contracts.json');
  console.log(`Loaded ${seenContracts.size} seen contracts`);
  
  console.log('Finding all contracts.parquet files...');
  const parquetFiles = findContractsParquetFiles('data');
  console.log(`Found ${parquetFiles.length} contracts.parquet files`);
  
  let totalKept = 0;
  let totalRemoved = 0;
  let readErrors = 0;
  let writeErrors = 0;
  
  for (const filePath of parquetFiles) {
    const records = await readParquetFile(filePath);
    if (records === null) {
      readErrors++;
      continue;
    }
    
    const filteredRecords = [];
    
    for (const record of records) {
      const addrHex = addressToHex(record.address);
      const key = `${addrHex}:${record.number}`;
      
      if (seenContracts.has(key)) {
        filteredRecords.push(record);
      } else {
        totalRemoved++;
      }
    }
    
    totalKept += filteredRecords.length;
    
    try {
      await writeParquetFile(filePath, filteredRecords);
      console.log(`  ${path.basename(path.dirname(filePath))}: ${records.length} -> ${filteredRecords.length} records (removed ${records.length - filteredRecords.length})`);
    } catch (err) {
      writeErrors++;
      console.error(`Error writing ${filePath}: ${err.message}`);
    }
  }
  
  console.log(`\nTotal records kept: ${totalKept}`);
  console.log(`Total records removed: ${totalRemoved}`);
  console.log(`Read errors: ${readErrors}`);
  console.log(`Write errors: ${writeErrors}`);
  console.log('Done!');
}

main().catch(console.error);
