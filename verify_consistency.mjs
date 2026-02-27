import * as fs from 'fs';
import * as path from 'path';
import { ParquetReader } from 'parquets';

// Get all chunk directories
function getChunkDirectories(baseDir) {
  if (!fs.existsSync(baseDir)) return [];
  const entries = fs.readdirSync(baseDir, { withFileTypes: true });
  return entries
    .filter(entry => entry.isDirectory())
    .map(entry => path.join(baseDir, entry.name))
    .sort();
}

// Check if a value is null or empty string
function isNullOrEmpty(value) {
  return value === null || value === undefined || value === '';
}

// Read metadata from JSON Lines file into a Map
function readMetadata(filePath) {
  const metadataMap = new Map(); // address -> {name, symbol, decimals}
  const fileContent = fs.readFileSync(filePath, 'utf-8');
  const lines = fileContent.trim().split('\n');
  
  for (const line of lines) {
    if (!line.trim()) continue;
    try {
      const contract = JSON.parse(line);
      if (contract.address) {
        // Normalize address to lowercase
        const normalizedAddr = contract.address.toLowerCase();
        metadataMap.set(normalizedAddr, {
          name: contract.name,
          symbol: contract.symbol,
          decimals: contract.decimals
        });
      }
    } catch (e) {
      // Skip invalid lines
    }
  }
  return metadataMap;
}

// Read data from a parquet file using cursor
async function readFromParquet(parquetPath) {
  try {
    const reader = await ParquetReader.openFile(parquetPath);
    const cursor = reader.getCursor(['address', 'name', 'symbol', 'decimals']);
    const data = new Map(); // address -> {name, symbol, decimals}
    
    let record;
    while ((record = await cursor.next()) !== null) {
      if (record.address) {
        // Convert buffer to hex string with 0x prefix
        const hex = '0x' + record.address.toString('hex');
        const normalizedAddr = hex.toLowerCase();
        
        // Handle string fields - parquet may have empty strings
        let name = record.name;
        let symbol = record.symbol;
        let decimals = record.decimals;
        
        // Convert name and symbol to string, handle empty buffer
        if (typeof name === 'string') {
          name = name.trim() || '';
        } else if (Buffer.isBuffer(name)) {
          name = name.toString('utf-8').trim() || '';
        }
        
        if (typeof symbol === 'string') {
          symbol = symbol.trim() || '';
        } else if (Buffer.isBuffer(symbol)) {
          symbol = symbol.toString('utf-8').trim() || '';
        }
        
        data.set(normalizedAddr, {
          name: name,
          symbol: symbol,
          decimals: decimals
        });
      }
    }
    
    await reader.close();
    return data;
  } catch (error) {
    console.error(`Error reading ${parquetPath}:`, error.message);
    return new Map();
  }
}

// Process all parquet files and collect data
async function collectAllParquetData(baseDirs) {
  const allData = new Map(); // address -> {name, symbol, decimals, sourceFiles: []}
  let totalFiles = 0;
  
  for (const baseDir of baseDirs) {
    console.log(`Processing ${baseDir}/...`);
    const chunkDirs = getChunkDirectories(baseDir);
    
    for (let i = 0; i < chunkDirs.length; i++) {
      const chunkDir = chunkDirs[i];
      const parquetPath = path.join(chunkDir, 'contracts.parquet');
      
      if (fs.existsSync(parquetPath)) {
        const data = await readFromParquet(parquetPath);
        
        for (const [addr, fields] of data) {
          if (!allData.has(addr)) {
            allData.set(addr, { ...fields, sourceFiles: [] });
          }
          allData.get(addr).sourceFiles.push(chunkDir);
        }
        totalFiles++;
        
        // Progress update every 100 files
        if (totalFiles % 100 === 0) {
          console.log(`  Processed ${totalFiles} parquet files, ${allData.size} unique addresses so far...`);
        }
      }
    }
    console.log(`Completed ${baseDir}: ${totalFiles} files processed\n`);
  }
  
  return allData;
}

// Normalize values for comparison
function normalizeValue(value) {
  if (value === null || value === undefined) return '';
  if (typeof value === 'string') return value.trim();
  if (typeof value === 'number') return String(value);
  return String(value);
}

// Compare two values - returns true if they match
function valuesMatch(parquetValue, metadataValue) {
  const pVal = normalizeValue(parquetValue);
  const mVal = normalizeValue(metadataValue);
  
  // Both are null/empty - match
  if (pVal === '' && mVal === '') return true;
  
  return pVal === mVal;
}

// Main verification function
async function verifyConsistency() {
  console.log('=== Starting ERC20 Metadata Consistency Verification ===\n');
  
  // Step 1: Read all metadata from erc20_metadata_final.json
  console.log('Reading metadata from erc20_metadata_final.json...');
  const metadataMap = readMetadata('erc20_metadata_final.json');
  console.log(`Found ${metadataMap.size} addresses in erc20_metadata_final.json\n`);
  
  // Step 2: Read all data from parquet files
  console.log('Reading data from parquet files...');
  const baseDirs = ['data'];
  const parquetData = await collectAllParquetData(baseDirs);
  
  console.log(`Total unique addresses in parquet files: ${parquetData.size}\n`);
  
  // Step 3: Compare fields for each address that exists in both
  console.log('=== Comparing name, symbol, and decimals between parquet and metadata ===\n');
  
  // Statistics
  const stats = {
    totalCompared: 0,
    name: { matches: 0, mismatches: 0, nullOrEmpty: 0 },
    symbol: { matches: 0, mismatches: 0, nullOrEmpty: 0 },
    decimals: { matches: 0, mismatches: 0, nullOrEmpty: 0 }
  };
  
  // Store mismatches for reporting
  const mismatches = [];
  
  // Only compare addresses that exist in both parquet and metadata
  for (const [addr, parquetFields] of parquetData) {
    if (!metadataMap.has(addr)) {
      // Address not in metadata - skip for now
      continue;
    }
    
    stats.totalCompared++;
    
    const metadataFields = metadataMap.get(addr);
    
    // Compare name
    if (isNullOrEmpty(parquetFields.name) && isNullOrEmpty(metadataFields.name)) {
      stats.name.nullOrEmpty++;
    } else if (valuesMatch(parquetFields.name, metadataFields.name)) {
      stats.name.matches++;
    } else {
      stats.name.mismatches++;
      mismatches.push({
        address: addr,
        field: 'name',
        parquetValue: parquetFields.name,
        metadataValue: metadataFields.name
      });
    }
    
    // Compare symbol
    if (isNullOrEmpty(parquetFields.symbol) && isNullOrEmpty(metadataFields.symbol)) {
      stats.symbol.nullOrEmpty++;
    } else if (valuesMatch(parquetFields.symbol, metadataFields.symbol)) {
      stats.symbol.matches++;
    } else {
      stats.symbol.mismatches++;
      mismatches.push({
        address: addr,
        field: 'symbol',
        parquetValue: parquetFields.symbol,
        metadataValue: metadataFields.symbol
      });
    }
    
    // Compare decimals
    if (isNullOrEmpty(parquetFields.decimals) && isNullOrEmpty(metadataFields.decimals)) {
      stats.decimals.nullOrEmpty++;
    } else if (valuesMatch(parquetFields.decimals, metadataFields.decimals)) {
      stats.decimals.matches++;
    } else {
      stats.decimals.mismatches++;
      mismatches.push({
        address: addr,
        field: 'decimals',
        parquetValue: parquetFields.decimals,
        metadataValue: metadataFields.decimals
      });
    }
  }
  
  // Print results
  console.log('=== RESULTS ===\n');
  console.log(`Total addresses compared (in both parquet and metadata): ${stats.totalCompared}\n`);
  
  console.log('NAME:');
  console.log(`  Matches: ${stats.name.matches}`);
  console.log(`  Mismatches: ${stats.name.mismatches}`);
  console.log(`  Both null/empty: ${stats.name.nullOrEmpty}`);
  console.log();
  
  console.log('SYMBOL:');
  console.log(`  Matches: ${stats.symbol.matches}`);
  console.log(`  Mismatches: ${stats.symbol.mismatches}`);
  console.log(`  Both null/empty: ${stats.symbol.nullOrEmpty}`);
  console.log();
  
  console.log('DECIMALS:');
  console.log(`  Matches: ${stats.decimals.matches}`);
  console.log(`  Mismatches: ${stats.decimals.mismatches}`);
  console.log(`  Both null/empty: ${stats.decimals.nullOrEmpty}`);
  console.log();
  
  // Report mismatches
  if (mismatches.length > 0) {
    console.log(`=== MISMATCHES (${mismatches.length} total) ===\n`);
    
    // Group by field
    const byField = { name: [], symbol: [], decimals: [] };
    for (const m of mismatches) {
      byField[m.field].push(m);
    }
    
    for (const field of ['name', 'symbol', 'decimals']) {
      if (byField[field].length > 0) {
        console.log(`${field.toUpperCase()} Mismatches (${byField[field].length}):`);
        // Show first 20 mismatches per field
        const toShow = byField[field].slice(0, 20);
        for (const m of toShow) {
          console.log(`  ${m.address}`);
          console.log(`    parquet:  "${m.parquetValue}"`);
          console.log(`    metadata: "${m.metadataValue}"`);
        }
        if (byField[field].length > 20) {
          console.log(`  ... and ${byField[field].length - 20} more`);
        }
        console.log();
      }
    }
  } else {
    console.log('=== NO MISMATCHES FOUND ===\n');
  }
  
  // Summary
  console.log('=== SUMMARY ===');
  console.log(`Addresses in parquet files: ${parquetData.size}`);
  console.log(`Addresses in metadata file: ${metadataMap.size}`);
  console.log(`Addresses only in parquet files: ${parquetData.size - stats.totalCompared}`);
  console.log(`Addresses only in metadata file: ${metadataMap.size - stats.totalCompared}`);
  console.log(`Addresses compared (in both): ${stats.totalCompared}`);
  console.log(`Total mismatches: ${mismatches.length}`);
}

// Run the verification
verifyConsistency().catch(error => {
  console.error('Error:', error);
  process.exit(1);
});
