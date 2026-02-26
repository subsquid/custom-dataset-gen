import { createTransformer } from '@subsquid/pipes';
import { commonAbis, evmDecoder, evmPortalSource, EvmQueryBuilder, createEvmDecoder, Factory, factory, EvmPortalData } from '@subsquid/pipes/evm'
import { ParquetSchema, ParquetWriter, ParquetReader } from 'parquets';
import * as fs from 'fs'

let start_blocks = [24264425,24266776,24269142,24271527,24273571,24275637,24277790,24279964,24282120,24284396,24286617,24289027,24291357,24293703,24295593,24297910,24300245,24302681,24305101,24307340,24309941,24312260,24314333,24316329,24318316,24320233,24322065,24323958,24325973,24328143,24330238,24332297,24334350,24336490,24338696,24340563,24342760,24344760,24346805,24348752,24351016,24352959,24354918,24357203,24359333,24361377,24363405,24365443,24367254,24369322,24371688,24373737,24376066,24377961,24379888,24381534,24383372,24385529,24387602,24389629,24391881,24394347,24396425,24398368,24400434,24402938,24404519,24406469,24408397,24410137,24411474,24413129,24415206,24417300,24419201,24421042,24423089,24425213,24427098,24429089,24431491,24433543,24435854,24437931];



async function main() {
  const to_block = 24440000;

  let chunks = fs.readdirSync("data_2")
  let last_processed = Math.max(...chunks.filter(v => /^[0-9]*-[0-9]*$/.test(v)).map(v => parseInt(v.split("-")[1])).concat([0]))
  let last_block = last_processed ? last_processed + 1 : 0;
  console.log("Continue from " + last_block)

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
      topic0: ['0x8c5be1e5ebec7d5bd14f71427d1e84f3dd0314c0f7b2291e5b200ac8c7c3b925'], // Approve
    },
    range: {
      from: last_block,
      to:   to_block,
    },
  })

  const transformer = createTransformer({
    transform: async (data: EvmPortalData<any>) => {
      let s = data.blocks.length;
      return {
        block_number: data.blocks[s-1].header.number,
        addresses: data.blocks.map(b => b.logs.map(l => l.address))
      }
    },
  });
  const source = evmPortalSource({
    portal: 'https://portal.sqd.dev/datasets/ethereum-mainnet',
    query: queryBuilderWithUsdcTransfers,
  })

  let schema = new ParquetSchema({
    blockNumber: { type: 'INT64' },
    logIndex: { type: 'INT64'},
    transactionIndex: { type: 'INT64'},
    tokenAddress: {type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 20},
    owner: {type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 20, optional: true},
    spender: {type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 20, optional: true},
    value: {type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 32, optional: true}
    
  });

  
  let buffer = []
  //const TRANSACTIONS_IN_CHUNK = 1000000;
  let start_block = 0;
  let ctr = 0
  let stop_block = start_blocks[ctr];

  for await (const { data } of source) {
    let logs = data.blocks.map(block => 
      block.logs.map(log => {
        let data_args = log.data.substring(2).match(/.{1,64}/g)?.map(v => "0x" + v);
        let args = log.topics.concat(data_args ? data_args : []);
        if (args.length === 4)
          return {
            blockNumber: block.header.number,
            logIndex: log.logIndex,
            transactionIndex: log.transactionIndex,
            tokenAddress: Buffer.from(log.address.substring(2), 'hex'),
            owner: Buffer.from(args[1].substring(2 + 24), 'hex'),
            spender: Buffer.from(args[2].substring(2 + 24), 'hex'),
            value: Buffer.from(args[3].substring(2), 'hex'),
          }
      })
    ).flat()
    buffer.push(...logs)
    if ((buffer[buffer.length-1]?.blockNumber || 0) >= stop_block) {
      while ((buffer[0]?.blockNumber || 0) > stop_block) {
        ctr += 1;
        start_block = stop_block;
        stop_block = start_blocks[ctr];
      }
      let firstBlock = buffer[0]?.blockNumber;
      let lastBlock = stop_block - 1;
      if (firstBlock === undefined || lastBlock === undefined) {
        continue
      }
      let lastLog = 0;
      for (; lastLog < buffer.length; lastLog++) {
        let blockNumber = buffer[lastLog]?.blockNumber;
        if (blockNumber === undefined || blockNumber > lastBlock) {
          break
        }
      }
      const zeroPad = (num: number, places: number) => String(num).padStart(places, '0')
      let path = `data_2/${zeroPad(firstBlock, 8)}-${zeroPad(lastBlock, 8)}`;
      fs.mkdirSync(path)
      let writer = await ParquetWriter.openFile(schema, path + "/approves.parquet");
      for (let i = 0; i < lastLog; i++) {
        await writer.appendRow(buffer[i])
      }
      await writer.close()
      buffer.splice(0, lastLog)
      ctr += 1;
      start_block = stop_block;
      stop_block = start_blocks[ctr];
      if (stop_block === undefined) {
        break;
      }
    }
  }
}

void main()
