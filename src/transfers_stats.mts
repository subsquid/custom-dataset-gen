import { createTransformer } from '@subsquid/pipes';
import { commonAbis, evmDecoder, evmPortalSource, EvmQueryBuilder, createEvmDecoder, Factory, factory, EvmPortalData } from '@subsquid/pipes/evm'
import * as fs from 'fs'

async function main() {
  const to_block = 24386000;
  const filePath = 'stats.json';
  let acc = new Set()
  let map = new Map<string, number>();
  let last_block = 0;

  try {
    const fileContent = fs.readFileSync(filePath, 'utf8');
    const data = JSON.parse(fileContent);
    //acc = new Set(data.contracts);
    map = new Map<string, number>(data.contracts);
    last_block = data.last_block;
  } catch (err) {
    console.error('Error reading or parsing file:', err);
  }

const queryBuilderWithUsdcTransfers = new EvmQueryBuilder()
  .addFields({
    block: {
      number: true, hash: true, timestamp: true
    },
    log: {
      address: true,
      topics: false,
      data: false,
      transactionHash: false,
      logIndex: false,
      transactionIndex: false,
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
  }).pipe(transformer)

  for await (const { data } of source) {
    last_block = data.block_number
    data.addresses.flat().map(addr => {
      let ctr = map.get(addr)
      map.set(addr, ctr ? ctr + 1 : 1)
    })
    //acc = new Set([...data.addresses, ...acc].flat())
    //let dl = acc.size
    //console.log(dl)
  }

  const entriesArray = Array.from(map.entries());
  entriesArray.sort((a, b) => {
    return b[1] - a[1];
  });

  console.log(entriesArray)

const fileStream = fs.createWriteStream(filePath);
// let data = [...acc];

fileStream.write(`{\n"last_block":${last_block},\n`);

fileStream.write('"contracts": [\n'); // Start of JSON array

for (let i = 0; i < entriesArray.length; i++) {
  fileStream.write(JSON.stringify(entriesArray[i])); // Write the string element with quotes
  if (i < entriesArray.length - 1) {
    fileStream.write(',\n'); // Add a comma if it's not the last element
  } else {
    fileStream.write('\n');
  }
}

fileStream.write(']\n}\n'); // End of JSON array

fileStream.end();


}

void main()
