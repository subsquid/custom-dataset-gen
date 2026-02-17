import { ParquetReader } from 'parquets';
import * as fs from 'fs';
import * as path from 'path';

async function getAllRanges(baseDir) {
  const entries = fs.readdirSync(baseDir, { withFileTypes: true });
  return entries
    .filter(entry => entry.isDirectory() && entry.name.includes('-'))
    .map(entry => entry.name);
}

async function extractTokenAddressesFromParquet(filePath) {
  const reader = await ParquetReader.openFile(filePath);
  const cursor = reader.getCursor();
  const addresses = new Set();
  
  let row;
  while ((row = await cursor.next())) {
    if (row.tokenAddress) {
      // Address in parquet is buffer with 0x prefix removed
      const addr = '0x' + row.tokenAddress.toString('hex');
      addresses.add(addr.toLowerCase());
    }
  }
  
  await reader.close();
  return addresses;
}

async function main() {
  console.log('Loading existing addresses from output files...');
  
  // Load addresses from output_approve.txt (40 hex chars, no 0x prefix)
  const approveContent = fs.readFileSync('output_approve.txt', 'utf8');
  const approveAddresses = new Set(
    approveContent.split('\n')
      .map(line => line.trim().toLowerCase())
      .filter(line => line.length === 40) // 40 hex chars without 0x
  );
  console.log(`Loaded ${approveAddresses.size} addresses from output_approve.txt`);
  
  // Load addresses from output_transactions.txt
  const txContent = fs.readFileSync('output_transactions.txt', 'utf8');
  const txAddresses = new Set(
    txContent.split('\n')
      .map(line => line.trim().toLowerCase())
      .filter(line => line.length === 40)
  );
  console.log(`Loaded ${txAddresses.size} addresses from output_transactions.txt`);
  
  // Combine both sets (without 0x prefix for comparison)
  const existingAddresses = new Set([...approveAddresses, ...txAddresses]);
  console.log(`Total unique addresses in output files: ${existingAddresses.size}`);
  
  // Get all ranges from data directory only
  console.log('\nScanning data directory...');
  const dataRanges = await getAllRanges('data');
  console.log(`Found ${dataRanges.length} ranges in data/`);
  
  // Extract all unique tokenAddresses
  const allTokenAddresses = new Set();
  let processed = 0;
  let errors = 0;
  
  for (const range of dataRanges) {
    const filePath = `data/${range}/transactions.parquet`;
    
    if (fs.existsSync(filePath)) {
      try {
        const addresses = await extractTokenAddressesFromParquet(filePath);
        for (const addr of addresses) {
          // Remove 0x prefix for consistency
          allTokenAddresses.add(addr.replace(/^0x/, ''));
        }
      } catch (err) {
        errors++;
        if (errors <= 5) {
          console.error(`Error reading ${filePath}:`, err.message);
        }
      }
    }
    
    processed++;
    if (processed % 10 === 0) {
      console.log(`Processed ${processed}/${dataRanges.length} ranges, found ${allTokenAddresses.size} unique addresses so far`);
    }
  }
  
  console.log(`\nTotal unique tokenAddresses in parquet files: ${allTokenAddresses.size}`);
  console.log(`Total errors: ${errors}`);
  
  // Filter out addresses that are already in output files
  const missingAddresses = [];
  for (const addr of allTokenAddresses) {
    if (!existingAddresses.has(addr)) {
      missingAddresses.push(addr);
    }
  }
  
  console.log(`Addresses NOT in output files: ${missingAddresses.length}`);
  
  // Sort for consistent output
  missingAddresses.sort();
  
  // Write to output_read_missed.txt (without 0x prefix to match output files format)
  fs.writeFileSync('output_read_missed.txt', missingAddresses.join('\n') + '\n');
  console.log('\nWritten to output_read_missed.txt');
  
  // Show first few
  console.log('\nFirst 10 missing addresses:');
  for (let i = 0; i < Math.min(10, missingAddresses.length); i++) {
    console.log(`  ${missingAddresses[i]}`);
  }
}

main().catch(console.error);
