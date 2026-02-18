const fs = require('fs');
const readline = require('readline');
const path = require('path');

// File paths
const FILTER_FILE = 'contracts_by_msgs.txt';
const MAP_FILES = ['../map_contracts/map_contracts.json', '../map_contracts/map_contracts_pt2.json'];
const OUTPUT_FILE = 'erc20_with_blocks.json';

async function main() {
  console.log('Loading filter addresses from', FILTER_FILE);
  
  // Load filter addresses into a Set for O(1) lookup
  // Each line in txt file has address without 0x prefix
  const filterAddresses = new Set();
  
  const filterStream = fs.createReadStream(FILTER_FILE, { encoding: 'utf8' });
  const filterRl = readline.createInterface({
    input: filterStream,
    crlfDelay: Infinity
  });
  
  for await (const line of filterRl) {
    const trimmed = line.trim();
    if (trimmed) {
      // Store addresses in lowercase for case-insensitive comparison
      filterAddresses.add(trimmed.toLowerCase());
    }
  }
  
  console.log(`Loaded ${filterAddresses.size} filter addresses`);
  
  // Create write stream for output
  const writeStream = fs.createWriteStream(OUTPUT_FILE, { encoding: 'utf8' });
  
  let totalMatched = 0;
  let totalProcessed = 0;
  
  // Process each map file
  for (const mapFile of MAP_FILES) {
    const mapFilePath = path.join('.', mapFile);
    
    if (!fs.existsSync(mapFilePath)) {
      console.log(`Skipping ${mapFile} - file not found`);
      continue;
    }
    
    console.log(`Processing ${mapFile}...`);
    
    const fileStream = fs.createReadStream(mapFilePath, { encoding: 'utf8' });
    const rl = readline.createInterface({
      input: fileStream,
      crlfDelay: Infinity
    });
    
    let fileMatched = 0;
    let fileProcessed = 0;
    let bytesProcessed = 0;
    const fileSize = fs.statSync(mapFilePath).size;
    
    for await (const line of rl) {
      fileProcessed++;
      totalProcessed++;
      bytesProcessed += Buffer.byteLength(line, 'utf8') + 1; // +1 for newline
      
      if (fileProcessed % 1000000 === 0) {
        const progress = ((bytesProcessed / fileSize) * 100).toFixed(1);
        console.log(`  ${mapFile}: ${fileProcessed.toLocaleString()} lines processed, ${progress}% complete`);
      }
      
      const trimmed = line.trim();
      if (!trimmed) continue;
      
      try {
        const obj = JSON.parse(trimmed);
        // Address in map file has 0x prefix, remove it for comparison
        const addressWithoutPrefix = obj.address ? obj.address.substring(2).toLowerCase() : null;
        
        if (addressWithoutPrefix && filterAddresses.has(addressWithoutPrefix)) {
          // Write matching entry to output
          writeStream.write(JSON.stringify({
            address: obj.address,
            number: obj.number
          }) + '\n');
          
          fileMatched++;
          totalMatched++;
        }
      } catch (e) {
        // Skip invalid JSON lines
      }
    }
    
    console.log(`  ${mapFile}: matched ${fileMatched.toLocaleString()} entries out of ${fileProcessed.toLocaleString()}`);
  }
  
  // Close write stream
  writeStream.end();
  
  // Wait for write stream to finish
  await new Promise((resolve) => writeStream.on('finish', resolve));
  
  console.log(`\nTotal: matched ${totalMatched.toLocaleString()} entries out of ${totalProcessed.toLocaleString()}`);
  console.log(`Output written to ${OUTPUT_FILE}`);
}

main().catch(console.error);
