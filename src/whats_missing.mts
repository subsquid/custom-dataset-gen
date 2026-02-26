import { createTransformer } from '@subsquid/pipes';
import { commonAbis, evmDecoder, evmPortalSource, EvmQueryBuilder, createEvmDecoder, Factory, factory, EvmPortalData } from '@subsquid/pipes/evm'
import * as fs from 'fs'
import * as readline from 'readline';

async function main() {
  const filePath = 'stats.json';
  let map = new Map<string, number>();

  try {
    const fileContent = fs.readFileSync(filePath, 'utf8');
    const data = JSON.parse(fileContent);
    //acc = new Set(data.contracts);
    map = new Map<string, number>(data.contracts);
  } catch (err) {
    console.error('Error reading or parsing file:', err);
  }

    const fileStream = fs.createReadStream("erc20_contracts_full.json");

    const rl = readline.createInterface({
      input: fileStream,
      crlfDelay: Infinity // Recognize all instances of CR LF ('\r\n') as single line breaks.
    });

    for await (const line of rl) {
      try {
        const jsonObject = JSON.parse(line);
        // console.log(jsonObject.input)

        const contractAddress = jsonObject.address;
        map.delete(contractAddress)

      } catch (error) {
        console.error('Error parsing JSON from line:', error);
      }
    //   break
    }

    rl.close();


    const entriesArray = Array.from(map.entries());
    entriesArray.sort((a, b) => {
      return b[1] - a[1];
    });

    console.log(entriesArray)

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
