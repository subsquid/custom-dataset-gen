import { createTransformer } from '@subsquid/pipes';
import { commonAbis, evmDecoder, evmPortalSource, EvmQueryBuilder, createEvmDecoder, Factory, factory, EvmPortalData } from '@subsquid/pipes/evm'
import * as fs from 'fs'

async function main() {
  const to_block = 24440000;
  // const filePath = 'contracts.json';
  const filePath = 'map_contracts_pt2.json';
  let acc = new Set()
  let last_block = 23931155;

  // try {
  //   const fileContent = fs.readFileSync(filePath, 'utf8');
  //   const data = JSON.parse(fileContent);
  //   acc = new Set(data.contracts);
  //   last_block = data.last_block;
  //   // console.log('Data read successfully:', data);
  // } catch (err) {
  //   console.error('Error reading or parsing file:', err);
  // }

const queryBuilderWithUsdcTransfers = new EvmQueryBuilder()
  .addFields({
    block: {
      number: true, hash: false, timestamp: false
    },
    // log: {
    //   address: true,
    //   topics: false,
    //   data: false,
    //   transactionHash: false,
    //   logIndex: false,
    //   transactionIndex: false,
    // },
    trace: {
      type: true,
      //createValue: true,
      createInit: false,
      //createResultCode: true,
      createResultAddress: true,
    },
  }).addTrace({
    request: {
      // to: ["0x", ""]
      type: ["create"]
    },
    range: {
      from: last_block,
      to: to_block
    }
  })
  // .addLog({
  //   request: {
  //     //address: ['0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48'], // USDC
  //     topic0: ['0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef'], // Transfer
  //   },
  //   range: {
  //     //from: 20000000,
  //     from: last_block,
  //     to:   to_block,
  //     //to: 20000000,
  //   },
  // })

  // const stream = evmPortalSource({
  //   portal: 'https://portal.sqd.dev/datasets/ethereum-mainnet',
  // }).pipe(
  //   evmDecoder({
  //     //profiler: { id: 'erc20-transfers' },
  //     range: { from: '24,348,000' },
  //     events: {
  //       transfers: commonAbis.erc20.events.Transfer,
  //     },
  //   }),
  // )

// console.log(queryBuilderWithUsdcTransfers.getRequests()[0].request.transactions)
  const transformer = createTransformer({
    transform: async (data: EvmPortalData<any>) => {
      return data.blocks.map(
        b => b.traces.map(
          t => Object.entries(t).filter(v => v[0] === 'result').map(v => Object.entries(v[1] ? v[1] : [])).flat().concat([["number", b.header.number]])
        ) //.concat([["number", b.header.number]])
      ).flat().map(Object.fromEntries) //.map(v => {code: v})
      // let s = data.blocks.length;
      // return {
      //   block_number: data.blocks[s-1].header.number,
      //   addresses: new Set(data.blocks.map(b => b.logs.map(l => l.address)))
      // }
    },
  });
  const source = evmPortalSource({
    portal: 'https://portal.sqd.dev/datasets/ethereum-mainnet',
    query: queryBuilderWithUsdcTransfers,
  }).pipe(transformer)
  // .pipe(
  // evmDecoder({
  //   //contracts: ['0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48'], // USDC
  //   contracts: [],
  //   events: {
  //     transfer: commonAbis.erc20.events.Transfer
  //   },
  //   range: { from: 20_000_000, to: 20_000_000 }
  //  })
  // )

  const fileStream = fs.createWriteStream(filePath);

  for await (const { data } of source) {
    //console.log(data)
    data.filter(contract => contract.address !== undefined).map(contract => fileStream.write(JSON.stringify(contract) + "\n"))
    // data.map(tx => {
    //   let dataObj = Object.fromEntries(Object.entries(tx).map(v => [v[0], v[1] ? Object.fromEntries(Object.entries(v[1])) : {}]))
    //   //fileStream.write(JSON.stringify({
    //   console.log(JSON.stringify({
    //   address: dataObj["result"]["address"],
    // }) + "\n")})
    //console.log(data.blocks[1].traces)
    // data.map(tx => fileStream.write(JSON.stringify(tx) + "\n"))
    //console.log(data.blocks.map((v) => v.transactions).flat())
    //console.log(`parsed ${data.transfers.length} transfers`)
    //acc.push(...data)
    // last_block = data.block_number
    // acc = new Set([...data.addresses, ...acc].flat())
    // let dl = acc.size
    // console.log(dl)
  }
  fileStream.end();


  // try {
  //   fs.writeFileSync(filePath, JSON.stringify({
  //     contracts: new Array(...acc),
  //     last_block,
  //   }, null, 2));
  //   console.log('File written successfully!');
  // } catch (err) {
  //   console.error('Error writing file:', err);
  // }

// const fileStream = fs.createWriteStream(filePath);
// let data = [...acc];

// fileStream.write(`{\n"last_block":${last_block},\n`);

// fileStream.write('"contracts": [\n'); // Start of JSON array

// for (let i = 0; i < data.length; i++) {
//   fileStream.write(`"${data[i]}"`); // Write the string element with quotes
//   if (i < data.length - 1) {
//     fileStream.write(',\n'); // Add a comma if it's not the last element
//   } else {
//     fileStream.write('\n');
//   }
// }

// fileStream.write(']\n}\n'); // End of JSON array

// fileStream.end();


}

void main()
