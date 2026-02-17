import { spawn } from 'child_process';
import * as fs from 'fs';

async function main() {
  const rangesFile = 'bad_ranges.txt';
  const ranges = fs.readFileSync(rangesFile, 'utf8')
    .split('\n')
    .map(line => line.trim())
    .filter(line => line && line.includes('-'));
  
  console.log(`Found ${ranges.length} ranges to process`);
  
  let success = 0;
  let failed = 0;
  
  for (const range of ranges) {
    const [fromBlock, toBlock] = range.split('-').map(n => parseInt(n, 10));
    
    if (isNaN(fromBlock) || isNaN(toBlock)) {
      console.error(`Invalid range: ${range}`);
      failed++;
      continue;
    }
    
    console.log(`\n=== Processing range: ${fromBlock}-${toBlock} ===`);
    
    try {
      await new Promise((resolve, reject) => {
        const proc = spawn('node', ['transfers_parquet_chunk.mjs', String(fromBlock), String(toBlock)], {
          cwd: process.cwd(),
          stdio: 'inherit'
        });
        
        proc.on('close', (code) => {
          if (code === 0) {
            resolve();
          } else {
            reject(new Error(`Process exited with code ${code}`));
          }
        });
        
        proc.on('error', reject);
      });
      
      console.log(`✓ Completed range ${fromBlock}-${toBlock}`);
      success++;
    } catch (err) {
      console.error(`✗ Failed range ${fromBlock}-${toBlock}:`, err.message);
      failed++;
    }
  }
  
  console.log(`\n=== Summary ===`);
  console.log(`Success: ${success}`);
  console.log(`Failed: ${failed}`);
}

main().catch(console.error);
