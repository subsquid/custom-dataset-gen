import * as fs from 'fs';
import * as path from 'path';
import { ParquetReader } from 'parquets';

// Examine the schema of a contracts.parquet file
async function examineSchema(parquetPath) {
  console.log(`Examining: ${parquetPath}`);
  const reader = await ParquetReader.openFile(parquetPath);
  const schema = reader.getSchema();
  console.log('Schema fields:', schema.fields);
  
  // Get a few rows to see the data
  const cursor = reader.getCursor();
  const rows = [];
  for (let i = 0; i < 5; i++) {
    const row = await cursor.next();
    if (row) rows.push(row);
  }
  console.log('Sample rows:', JSON.stringify(rows, null, 2));
  await reader.close();
}

const contractsPath = 'data/0004620614-0004633679-d2f183d7/contracts.parquet';
examineSchema(contractsPath);
