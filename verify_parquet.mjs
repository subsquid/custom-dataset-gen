import { ParquetReader } from 'parquets';
import * as fs from 'fs';

async function verifyParquetFile(filePath) {
  try {
    const reader = await ParquetReader.openFile(filePath);
    const rowCount = reader.getRowCount();
    const schema = reader.getSchema();
    
    console.log(`\n=== Verifying ${filePath} ===`);
    console.log(`Total rows: ${rowCount}`);
    console.log(`Schema fields: ${Object.keys(schema.fields).join(', ')}`);
    
    // Read a few rows using getCursor
    const cursor = reader.getCursor();
    
    let count = 0;
    let records = [];
    let row;
    while ((row = await cursor.next()) && count < 5) {
      records.push(row);
      count++;
    }
    
    console.log(`First ${count} records:`);
    for (const record of records) {
      console.log(`  Block: ${record.blockNumber}, LogIndex: ${record.logIndex}, Token: ${record.tokenAddress.toString('hex').slice(0,8)}..., From: ${record.from.toString('hex').slice(0,8)}..., To: ${record.to.toString('hex').slice(0,8)}..., Value: ${record.value.toString('hex').slice(0,16)}...`);
    }
    
    await reader.close();
    return true;
  } catch (err) {
    console.error(`Error reading ${filePath}:`, err.message);
    return false;
  }
}

async function main() {
  // Get all directories from bad_ranges.txt
  const ranges = fs.readFileSync('bad_ranges.txt', 'utf8')
    .split('\n')
    .map(line => line.trim())
    .filter(line => line && line.includes('-'));
  
  console.log(`Verifying ${ranges.length} parquet files...`);
  
  let success = 0;
  let failed = 0;
  
  for (const range of ranges) {
    const filePath = `data/${range}/transactions.parquet`;
    if (fs.existsSync(filePath)) {
      const ok = await verifyParquetFile(filePath);
      if (ok) success++;
      else failed++;
    } else {
      console.log(`\n=== File not found: ${filePath} ===`);
      failed++;
    }
  }
  
  console.log(`\n=== Summary ===`);
  console.log(`Success: ${success}`);
  console.log(`Failed: ${failed}`);
}

main().catch(console.error);
