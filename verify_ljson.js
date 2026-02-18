#!/usr/bin/env node

import { readdirSync, statSync, readFileSync, writeFileSync } from 'fs';
import { join, basename } from 'path';
import { pipeline } from 'stream/promises';
import { createReadStream, createWriteStream } from 'fs';
import { createInterface } from 'readline';

const DATA_DIR = './data';
const REPORT_FILE = './ljson_verification_report.json';

/**
 * Recursively find all .ljson files in a directory
 */
function findLjsonFiles(dir) {
  const files = [];
  const entries = readdirSync(dir, { withFileTypes: true });
  
  for (const entry of entries) {
    const fullPath = join(dir, entry.name);
    if (entry.isDirectory()) {
      files.push(...findLjsonFiles(fullPath));
    } else if (entry.isFile() && entry.name.endsWith('.ljson')) {
      files.push(fullPath);
    }
  }
  
  return files;
}

/**
 * Verify a single ljson file by parsing each line as JSON
 */
async function verifyLjsonFile(filePath) {
  const result = {
    file: filePath,
    totalLines: 0,
    validLines: 0,
    invalidLines: 0,
    firstError: null,
    fileSize: 0,
    errors: []
  };
  
  try {
    const stats = statSync(filePath);
    result.fileSize = stats.size;
  } catch (e) {
    result.errors.push(`Failed to get file stats: ${e.message}`);
    return result;
  }
  
  try {
    const rl = createInterface({
      input: createReadStream(filePath, { encoding: 'utf8', highWaterMark: 64 * 1024 }),
      crlfDelay: Infinity
    });
    
    let lineNumber = 0;
    
    for await (const line of rl) {
      lineNumber++;
      result.totalLines++;
      
      // Skip empty lines (common in ljson files)
      const trimmedLine = line.trim();
      if (!trimmedLine) {
        result.validLines++;
        continue;
      }
      
      try {
        JSON.parse(trimmedLine);
        result.validLines++;
      } catch (e) {
        result.invalidLines++;
        if (!result.firstError) {
          result.firstError = {
            lineNumber,
            error: e.message,
            preview: trimmedLine.substring(0, 200)
          };
        }
        // Only keep first few errors to avoid memory issues
        if (result.errors.length < 5) {
          result.errors.push({
            lineNumber,
            error: e.message,
            preview: trimmedLine.substring(0, 200)
          });
        }
      }
    }
    
  } catch (e) {
    result.errors.push(`Failed to read file: ${e.message}`);
  }
  
  return result;
}

/**
 * Main verification function
 */
async function main() {
  console.log('Starting ljson file verification...\n');
  
  // Find all ljson files
  const ljsonFiles = findLjsonFiles(DATA_DIR);
  console.log(`Found ${ljsonFiles.length} ljson files in ${DATA_DIR}`);
  
  const report = {
    timestamp: new Date().toISOString(),
    totalFiles: ljsonFiles.length,
    summary: {
      totalLines: 0,
      totalValidLines: 0,
      totalInvalidLines: 0,
      filesWithErrors: 0,
      fullyValidFiles: 0
    },
    files: []
  };
  
  // Verify each file
  for (const filePath of ljsonFiles) {
    const fileName = basename(filePath);
    console.log(`Verifying: ${fileName}...`);
    
    const result = await verifyLjsonFile(filePath);
    report.files.push(result);
    
    // Update summary
    report.summary.totalLines += result.totalLines;
    report.summary.totalValidLines += result.validLines;
    report.summary.totalInvalidLines += result.invalidLines;
    
    if (result.invalidLines > 0) {
      report.summary.filesWithErrors++;
      console.log(`  -> ${result.totalLines} lines, ${result.invalidLines} INVALID`);
    } else {
      report.summary.fullyValidFiles++;
      console.log(`  -> ${result.totalLines} lines, ALL VALID`);
    }
  }
  
  // Calculate percentages
  if (report.summary.totalLines > 0) {
    report.summary.validPercentage = 
      ((report.summary.totalValidLines / report.summary.totalLines) * 100).toFixed(2);
    report.summary.invalidPercentage = 
      ((report.summary.totalInvalidLines / report.summary.totalLines) * 100).toFixed(2);
  }
  
  // Write report to file
  writeFileSync(REPORT_FILE, JSON.stringify(report, null, 2));
  console.log(`\nReport saved to: ${REPORT_FILE}`);
  
  // Print summary
  console.log('\n=== VERIFICATION SUMMARY ===');
  console.log(`Total files: ${report.summary.totalFiles}`);
  console.log(`Fully valid files: ${report.summary.fullyValidFiles}`);
  console.log(`Files with errors: ${report.summary.filesWithErrors}`);
  console.log(`Total lines: ${report.summary.totalLines.toLocaleString()}`);
  console.log(`Valid lines: ${report.summary.totalValidLines.toLocaleString()}`);
  console.log(`Invalid lines: ${report.summary.totalInvalidLines.toLocaleString()}`);
  console.log(`Valid percentage: ${report.summary.validPercentage || 0}%`);
  
  // List files with errors
  const filesWithErrors = report.files.filter(f => f.invalidLines > 0);
  if (filesWithErrors.length > 0) {
    console.log('\n=== FILES WITH ERRORS ===');
    for (const f of filesWithErrors) {
      console.log(`  ${basename(f.file)}: ${f.invalidLines} invalid lines`);
    }
  }
}

main().catch(console.error);
