import { createTransformer } from '@subsquid/pipes';
import { commonAbis, evmDecoder, evmPortalSource, EvmQueryBuilder, createEvmDecoder, Factory, factory, EvmPortalData, 
  rpcEnricher 
} from '@subsquid/pipes/evm'
import { ParquetSchema, ParquetWriter, ParquetReader } from 'parquets';
import * as fs from 'fs'
import * as p from '@subsquid/evm-codec'
import { viewFun } from '@subsquid/evm-abi'


const erc20Functions = {
  // Immutable - token addresses never change
  name: viewFun('0x06fdde03', 'name()', {}, p.string),
  bad: viewFun('0x8badf00d', 'bad()', {}, p.string),
  // token1: viewFun('0xd21220a7', 'token1()', {}, p.address),
  // // Mutable - reserves change every block
  // getReserves: viewFun(
  //   '0x0902f1ac',
  //   'getReserves()',
  //   {},
  //   p.struct({
  //     reserve0: p.uint112,
  //     reserve1: p.uint112,
  //     blockTimestampLast: p.uint32,
  //   }),
  // ),
}

async function main() {
  const to_block = 23338886;
  // const filePath = 'stats.json';
  // let acc = new Set()
  // let map = new Map<string, number>();

  // let chunks = fs.readdirSync("data")
  // let last_processed = Math.max(...chunks.filter(v => /^[0-9]*-[0-9]*$/.test(v)).map(v => parseInt(v.split("-")[1])))
  // let last_block = last_processed ? last_processed + 1 : 0;
  // console.log("Continue from " + last_block)
  let last_block = to_block;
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
    //query: queryBuilderWithUsdcTransfers,
  })//.pipe(transformer)
    .pipe(
      evmDecoder({
        // Use 'latest' for live data, or a recent range for historical
        range: {
          from: last_block,
          to:   to_block,
        },
        // events: {
        //   swaps: events.Swap,
        // },
          events: {
            // Use the AbiEvent instance directly for convenience if you need all the emitted events
            // approvals: commonAbis.erc20.events.Approval,
            // Or filter by any of the indexed parameters defined in the contract
            transfers: commonAbis.erc20.events.Transfer
          }
      }),
    )
   .pipe(
     rpcEnricher({
       rpcUrls: ['https://rpc.mevblocker.io'],//['https://eth.llamarpc.com'],
       addressField: 'contract',  // Use the token address we just fetched
      //  batchSize: 50,
       methods: [
        commonAbis.erc20.functions.name,
        commonAbis.erc20.functions.symbol,
        commonAbis.erc20.functions.decimals,
        // commonAbis.erc20.functions.totalSupply,
        // commonAbis.erc20.functions.allowance,
        //erc20Functions.bad
        //erc20Functions.name,
        //  erc20.functions.symbol,
        //  erc20.functions.decimals,
       ] as const,
     }),
   )
  let schema = new ParquetSchema({
    blockNumber: { type: 'INT64' },
    logIndex: { type: 'INT64'},
    transactionIndex: { type: 'INT64'},
    tokenAddress: {type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 20},
    from: {type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 20},
    to: {type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 20},
    value: {type: 'FIXED_LEN_BYTE_ARRAY', typeLength: 32}
    
  });

  
  let buffer = []
  const TRANSACTIONS_IN_CHUNK = 1000000;

  for await (const { data } of source) {
    console.log(data.transfers[0])
    // let logs = data.blocks.map(block => 
    //   block.logs.map(log => {
    //     let data_args = log.data.substring(2).match(/.{1,64}/g)?.map(v => "0x" + v);
    //     let args = log.topics.concat(data_args ? data_args : []);
    //     if (args.length === 4)
    //       return {
    //         blockNumber: block.header.number,
    //         logIndex: log.logIndex,
    //         transactionIndex: log.transactionIndex,
    //         tokenAddress: Buffer.from(log.address.substring(2), 'hex'),
    //         from: Buffer.from(args[1].substring(2 + 24), 'hex'),
    //         to: Buffer.from(args[2].substring(2 + 24), 'hex'),
    //         value: Buffer.from(args[3].substring(2), 'hex'),
    //       }
    //   })
    // ).flat()
    // buffer.push(...logs)
    // console.log(buffer)
    break
    // if (buffer.length >= TRANSACTIONS_IN_CHUNK) {
    //   let firstBlock = buffer[0]?.blockNumber;
    //   let lastBlock = buffer[TRANSACTIONS_IN_CHUNK - 1]?.blockNumber;
    //   if (firstBlock === undefined || lastBlock === undefined) {
    //     continue
    //   }
    //   let lastLog = TRANSACTIONS_IN_CHUNK - 1;
    //   for (; lastLog < buffer.length; lastLog++) {
    //     let blockNumber = buffer[lastLog]?.blockNumber;
    //     if (blockNumber === undefined || blockNumber > lastBlock) {
    //       break
    //     }
    //   }
    //   const zeroPad = (num: number, places: number) => String(num).padStart(places, '0')
    //   let path = `data/${zeroPad(firstBlock, 8)}-${zeroPad(lastBlock, 8)}`;
    //   fs.mkdirSync(path)
    //   let writer = await ParquetWriter.openFile(schema, path + "/transactions.parquet");
    //   for (let i = 0; i < lastLog; i++) {
    //     await writer.appendRow(buffer[i])
    //   }
    //   await writer.close()
    //   buffer.splice(0, lastLog)
    // }
  }
}

void main()
