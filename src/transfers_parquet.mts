import { createTransformer } from '@subsquid/pipes';
import { commonAbis, evmDecoder, evmPortalSource, EvmQueryBuilder, createEvmDecoder, Factory, factory, EvmPortalData } from '@subsquid/pipes/evm'
import { ParquetSchema, ParquetWriter, ParquetReader } from 'parquets';
import * as fs from 'fs'

async function main() {
  const to_block = 24440000;
  // const filePath = 'stats.json';
  // let acc = new Set()
  // let map = new Map<string, number>();

  let chunks = fs.readdirSync("data")
  let last_processed = Math.max(...chunks.filter(v => /^[0-9]*-[0-9]*$/.test(v)).map(v => parseInt(v.split("-")[1])))
  let last_block = last_processed ? last_processed + 1 : 0;
  console.log("Continue from " + last_block)
  // try {
  //   const fileContent = fs.readFileSync(filePath, 'utf8');
  //   const data = JSON.parse(fileContent);
  //   //acc = new Set(data.contracts);
  //   map = new Map<string, number>(data.contracts);
  //   last_block = data.last_block;
  // } catch (err) {
  //   console.error('Error reading or parsing file:', err);
  // }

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
      from: last_block,
      to:   to_block,
    },
  })

  const transformer = createTransformer({
    transform: async (data: EvmPortalData<any>) => {
      let s = data.blocks.length;
      return {
        block_number: data.blocks[s-1].header.number,
        //addresses: new Set(data.blocks.map(b => b.logs.map(l => l.address)))
        addresses: data.blocks.map(b => b.logs.map(l => l.address))
      }
    },
  });
  const source = evmPortalSource({
    portal: 'https://portal.sqd.dev/datasets/ethereum-mainnet',
    query: queryBuilderWithUsdcTransfers,
  })//.pipe(transformer)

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
  const TRANSACTIONS_IN_CHUNK = 1000000;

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
            from: Buffer.from(args[1].substring(2 + 24), 'hex'),
            to: Buffer.from(args[2].substring(2 + 24), 'hex'),
            value: Buffer.from(args[3].substring(2), 'hex'),
          }
      })
    ).flat()
    buffer.push(...logs)
    if (buffer.length >= TRANSACTIONS_IN_CHUNK) {
      let firstBlock = buffer[0]?.blockNumber;
      let lastBlock = buffer[TRANSACTIONS_IN_CHUNK - 1]?.blockNumber;
      if (firstBlock === undefined || lastBlock === undefined) {
        continue
      }
      let lastLog = TRANSACTIONS_IN_CHUNK - 1;
      for (; lastLog < buffer.length; lastLog++) {
        let blockNumber = buffer[lastLog]?.blockNumber;
        if (blockNumber === undefined || blockNumber > lastBlock) {
          break
        }
      }
      const zeroPad = (num: number, places: number) => String(num).padStart(places, '0')
      let path = `data/${zeroPad(firstBlock, 8)}-${zeroPad(lastBlock, 8)}`;
      fs.mkdirSync(path)
      let writer = await ParquetWriter.openFile(schema, path + "/transactions.parquet");
      for (let i = 0; i < lastLog; i++) {
        await writer.appendRow(buffer[i])
      }
      await writer.close()
      buffer.splice(0, lastLog)
    }
    // console.log(logs.length)
    // for (let i = 0; i < logs.length; i++) {
    //   await writer.appendRow(logs[i])
    // }
    // await logs.map(async row => {
    //   await writer.appendRow(row);
    // });
    
    // break
    // last_block = data.block_number
    // data.addresses.flat().map(addr => {
    //   let ctr = map.get(addr)
    //   map.set(addr, ctr ? ctr + 1 : 1)
    // })
    //acc = new Set([...data.addresses, ...acc].flat())
    //let dl = acc.size
    //console.log(dl)
  }
  
  // const entriesArray = Array.from(map.entries());
  // entriesArray.sort((a, b) => {
  //   return b[1] - a[1];
  // });

  // console.log(entriesArray)

// const fileStream = fs.createWriteStream(filePath);
// // let data = [...acc];

// fileStream.write(`{\n"last_block":${last_block},\n`);

// fileStream.write('"contracts": [\n'); // Start of JSON array

// for (let i = 0; i < entriesArray.length; i++) {
//   fileStream.write(JSON.stringify(entriesArray[i])); // Write the string element with quotes
//   if (i < entriesArray.length - 1) {
//     fileStream.write(',\n'); // Add a comma if it's not the last element
//   } else {
//     fileStream.write('\n');
//   }
// }

// fileStream.write(']\n}\n'); // End of JSON array

// fileStream.end();


}

void main()
