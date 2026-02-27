import { ParquetReader } from 'parquets';
import fs from 'fs';
import path from 'path';

const DATA_DIR = './data';
const OUTPUT_FILE = './seen_contracts.json';

function bufferToHex(buffer) {
  return buffer.toString('hex');
}

async function readContractsFromParquet(filePath) {
  const contracts = [];
  try {
    const reader = await ParquetReader.openFile(filePath);
    const cursor = reader.getCursor();
    let row;
    while ((row = await cursor.next()) !== null) {
      if (row.address && row.number !== undefined) {
        contracts.push({
          address: bufferToHex(row.address).toLowerCase(),
          number: row.number
        });
      }
    }
    await reader.close();
  } catch (error) {
    console.error(`Error reading ${filePath}:`, error.message);
  }
  return contracts;
}

async function main() {
  // Get all subdirectories in data/
  const subdirs = fs.readdirSync(DATA_DIR, { withFileTypes: true })
    .filter(dirent => dirent.isDirectory())
    .map(dirent => dirent.name);

  console.log(`Found ${subdirs.length} subdirectories in ${DATA_DIR}`);

  // Map to store unique addresses (first occurrence wins)
  const seenContracts = new Map();
  let totalProcessed = 0;

  for (const subdir of subdirs) {
    const parquetPath = path.join(DATA_DIR, subdir, 'contracts.parquet');
    
    if (fs.existsSync(parquetPath)) {
      const contracts = await readContractsFromParquet(parquetPath);
      
      for (const contract of contracts) {
        // Only add if address hasn't been seen before
        if (!seenContracts.has(contract.address)) {
          seenContracts.set(contract.address, contract.number);
        }
      }
      
      totalProcessed += contracts.length;
      console.log(`Processed ${subdir}: ${contracts.length} contracts (total unique: ${seenContracts.size})`);
    }
  }

  // Convert Map to array for writing
  const output = [];
  for (const [address, number] of seenContracts) {
    output.push({ address, number });
  }

  // Sort by number for consistent output (optional, but nice)
  output.sort((a, b) => a.number - b.number);

  // Write to JSON file - one object per line
  const writeStream = fs.createWriteStream(OUTPUT_FILE);
  for (const contract of output) {
    writeStream.write(JSON.stringify(contract) + '\n');
  }
  writeStream.end();

  await new Promise((resolve) => writeStream.on('finish', resolve));

  console.log(`\nDone!`);
  console.log(`Total contracts processed: ${totalProcessed}`);
  console.log(`Unique contracts written: ${output.length}`);
  console.log(`Output file: ${OUTPUT_FILE}`);
}

main().catch(console.error);
