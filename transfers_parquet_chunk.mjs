import { evmPortalSource, EvmQueryBuilder } from '@subsquid/pipes/evm'
import { ParquetSchema, ParquetWriter } from 'parquets';
import * as fs from 'fs'

async function main() {
  // Get block range from command line arguments
  const args = process.argv.slice(2);
  if (args.length < 2) {
    console.error("Usage: node transfers_parquet_chunk.js <from_block> <to_block>");
    process.exit(1);
  }
  
  const from_block = parseInt(args[0]);
  const to_block = parseInt(args[1]);
  
  if (isNaN(from_block) || isNaN(to_block)) {
    console.error("Invalid block numbers provided");
    process.exit(1);
  }
  
  console.log(`Fetching transfers from block ${from_block} to ${to_block}`);
  
  const zeroPad = (num, places) => String(num).padStart(places, '0')
  const rangeDir = `${zeroPad(from_block, 8)}-${zeroPad(to_block, 8)}`;
  const outputPath = `data/${rangeDir}`;
  
  // // Clean up existing directory if it exists
  if (fs.existsSync(outputPath)) {
    console.log(`Cleaning up existing directory: ${outputPath}`);
    fs.rmSync(outputPath, { recursive: true, force: true });
  }

  const queryBuilderWithUsdcTransfers = new EvmQueryBuilder()
    .addFields({
      block: {
        number: true, hash: true, timestamp: true
      },
      log: {
        address: true,
        topics: true,
        data: true,
        transactionHash: false,
        logIndex: true,
        transactionIndex: true,
      },
    })
    .addLog({
      request: {
        topic0: ['0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef'], // Transfer
      },
      range: {
        from: from_block,
        to:   to_block,
      },
    })

  const source = evmPortalSource({
    portal: 'https://portal.sqd.dev/datasets/ethereum-mainnet',
    query: queryBuilderWithUsdcTransfers,
  })

  let schema = new ParquetSchema({
    blockNumber: { type: 'INT64' },
    logIndex: { type: 'INT64'},
    transactionIndex: { type: 'INT64'},
    tokenAddress: {type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 20},
    from: {type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 20, optional: true},
    to: {type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 20, optional: true},
    value: {type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 32, optional: true}
    
  });

  let buffer = []
  let totalLogs = 0;

  // Create output directory
  fs.mkdirSync(outputPath, { recursive: true });

  for await (const { data } of source) {
    let logs = data.blocks.map(block => 
      block.logs.map(log => {
        //console.log(log)
        let data_args = log.data.substring(2).match(/.{1,64}/g)?.map(v => "0x" + v);
        let args = log.topics.concat(data_args ? data_args : []);
          return {
            blockNumber: block.header.number,
            logIndex: log.logIndex,
            transactionIndex: log.transactionIndex,
            tokenAddress: Buffer.from(log.address.substring(2), 'hex'),
            from: args[1] ? Buffer.from(args[1].substring(2 + 24), 'hex') : null,
            to: args[2] ? Buffer.from(args[2].substring(2 + 24), 'hex') : null,
            value: args[3] ? Buffer.from(args[3].substring(2), 'hex') : null,
          }
      })
    ).flat()
    
    if (logs.length > 0) {
      buffer.push(...logs)
      totalLogs += logs.length
      console.log(`Processed ${logs.length} logs, total: ${totalLogs}`)
    }
  }
  
  console.log(`Total logs collected: ${totalLogs}`);
  
  if (buffer.length > 0) {

    // Write all data to a single parquet file
    let writer = await ParquetWriter.openFile(schema, outputPath + "/transactions.parquet", {
      rowGroupSize: 512,
      pageSize: 64 * 1024,
      useDataPageV2: true
    });
    for (let i = 0; i < buffer.length; i++) {
      await writer.appendRow(buffer[i])
    }
    await writer.close()
    // let writer = fs.createWriteStream(outputPath + "/transactions.ljson")
    // for (let i = 0; i < buffer.length; i++) {
    //   writer.write(JSON.stringify(buffer[i]) + "\n");
    // }
    // writer.close()

    console.log(`Written ${buffer.length} transactions to ${outputPath}/transactions.parquet`);
  } else {
    console.log("No transactions found in the specified range");
  }
}

main().catch(console.error)
