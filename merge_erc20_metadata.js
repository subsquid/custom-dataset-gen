/**
 * Merge erc20_metadata_dirty.json with erc20_blocks_fixed.json
 * Keep all data from dirty file, but replace blockNumber with correct one from fixed file
 * Handles malformed lines and deduplicates by address
 */

const fs = require('fs');
const readline = require('readline');

const DIRTY_FILE = 'erc20_metadata.json';
const FIXED_FILE = 'erc20_blocks_fixed.json';
const OUTPUT_FILE = 'erc20_metadata_final.json';

/**
 * Fix unescaped control characters in JSON string values
 */
function sanitizeJSONString(str) {
  return str.replace(/[\x00-\x1F\x7F]/g, (char) => {
    return '\\u' + char.charCodeAt(0).toString(16).padStart(4, '0');
  });
}

/**
 * Try to fix malformed JSON by sanitizing strings with control characters
 */
function tryParseJSON(line) {
  try {
    return { data: JSON.parse(line), fixed: false };
  } catch (e) {
    const sanitized = sanitizeJSONString(line);
    try {
      return { data: JSON.parse(sanitized), fixed: true };
    } catch (e2) {
      throw e;
    }
  }
}

async function main() {
  console.log('Loading fixed blocks...');
  
  const fixedBlocks = new Map();
  
  const fixedStream = fs.createReadStream(FIXED_FILE, { encoding: 'utf-8' });
  const fixedRl = readline.createInterface({
    input: fixedStream,
    crlfDelay: Infinity
  });
  
  let fixedCount = 0;
  for await (const line of fixedRl) {
    if (!line.trim()) continue;
    try {
      const data = JSON.parse(line);
      fixedBlocks.set(data.address.toLowerCase(), data.number);
      fixedCount++;
    } catch (e) {
      console.error('Error parsing fixed line:', e.message);
    }
  }
  
  console.log(`Loaded ${fixedCount} fixed block numbers`);
  console.log('');
  
  console.log('Processing dirty file...');
  
  const dirtyStream = fs.createReadStream(DIRTY_FILE, { encoding: 'utf-8' });
  const dirtyRl = readline.createInterface({
    input: dirtyStream,
    crlfDelay: Infinity
  });
  
  // Store unique entries by address (first occurrence wins)
  const uniqueEntries = new Map();
  
  let processedCount = 0;
  let sanitizedCount = 0;
  let pendingLine = null;
  
  for await (const rawLine of dirtyRl) {
    if (!rawLine.trim()) continue;
    
    let line = rawLine;
    
    if (pendingLine) {
      line = pendingLine + '\n' + rawLine;
      pendingLine = null;
    }
    
    try {
      const result = tryParseJSON(line);
      const addr = result.data.address.toLowerCase();
      
      // Only store if address not seen before (deduplication)
      if (!uniqueEntries.has(addr)) {
        // Apply fixed block number if available
        if (fixedBlocks.has(addr)) {
          result.data.number = fixedBlocks.get(addr);
        }
        uniqueEntries.set(addr, result.data);
      }
      processedCount++;
      if (result.fixed) sanitizedCount++;
    } catch (e) {
      if (e.message.includes('Unterminated string')) {
        pendingLine = line;
        continue;
      }
      
      if (e.message.includes('Unexpected non-whitespace character after JSON')) {
        const match = line.match(/^(\{".+\})([\{].*)$/);
        if (match) {
          try {
            const firstResult = tryParseJSON(match[1]);
            const firstAddr = firstResult.data.address.toLowerCase();
            if (!uniqueEntries.has(firstAddr)) {
              if (fixedBlocks.has(firstAddr)) {
                firstResult.data.number = fixedBlocks.get(firstAddr);
              }
              uniqueEntries.set(firstAddr, firstResult.data);
              processedCount++;
              if (firstResult.fixed) sanitizedCount++;
            }
            
            try {
              const secondResult = tryParseJSON(match[2]);
              const secondAddr = secondResult.data.address.toLowerCase();
              if (!uniqueEntries.has(secondAddr)) {
                if (fixedBlocks.has(secondAddr)) {
                  secondResult.data.number = fixedBlocks.get(secondAddr);
                }
                uniqueEntries.set(secondAddr, secondResult.data);
                processedCount++;
                if (secondResult.fixed) sanitizedCount++;
              }
            } catch (e2) {
              pendingLine = match[2];
            }
          } catch (e1) {
            console.log(`Parse error: ${e.message}`);
          }
        }
      }
    }
    
    if (processedCount % 100000 === 0) {
      console.log(`  Processed ${processedCount} entries...`);
    }
  }
  
  if (pendingLine) {
    try {
      const result = tryParseJSON(pendingLine);
      const addr = result.data.address.toLowerCase();
      if (!uniqueEntries.has(addr)) {
        if (fixedBlocks.has(addr)) {
          result.data.number = fixedBlocks.get(addr);
        }
        uniqueEntries.set(addr, result.data);
        processedCount++;
        if (result.fixed) sanitizedCount++;
      }
    } catch (e) {
      console.log(`Final pending line error: ${e.message}`);
    }
  }
  
  console.log(`  Processed ${processedCount} entries, ${uniqueEntries.size} unique`);
  
  // Write unique entries to output file
  console.log('Writing unique entries to output file...');
  
  const writeStream = fs.createWriteStream(OUTPUT_FILE);
  let writtenCount = 0;
  
  for (const [addr, data] of uniqueEntries) {
    writeStream.write(JSON.stringify(data) + '\n');
    writtenCount++;
  }
  
  writeStream.end();
  
  console.log('');
  console.log('========== SUMMARY ==========');
  console.log(`Total raw entries processed: ${processedCount}`);
  console.log(`Unique entries (deduplicated): ${writtenCount}`);
  console.log(`Duplicates removed: ${processedCount - writtenCount}`);
  console.log(`Lines sanitized: ${sanitizedCount}`);
  console.log(`Output written to: ${OUTPUT_FILE}`);
}

main().catch((error) => {
  console.error('Fatal error:', error);
  process.exit(1);
});
