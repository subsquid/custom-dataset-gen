import * as fs from 'fs'
import * as readline from 'readline';
import pkg from 'js-sha3';
const { keccak256 } = pkg;
import RLP from 'rlp';

async function main() {
  const filePath = 'data.json';
  let acc = new Set()
  let last_block = 0;

  try {
    const fileContent = fs.readFileSync(filePath, 'utf8');
    const data = JSON.parse(fileContent);
    acc = new Set(data.contracts);
    last_block = data.last_block;
    // console.log('Data read successfully:', data);
  } catch (err) {
    console.error('Error reading or parsing file:', err);
  }

  try {
    const fileStream = fs.createReadStream("from_traces_3805300_3999999.json");

    const rl = readline.createInterface({
      input: fileStream,
      crlfDelay: Infinity // Recognize all instances of CR LF ('\r\n') as single line breaks.
    });

    for await (const line of rl) {
      try {
        const jsonObject = JSON.parse(line);
        // console.log(jsonObject.input)

        const contractAddress = jsonObject.address;

        let res = acc.has(contractAddress)
        if (res) {
        // console.log(res)
            console.log(JSON.stringify({
                address: contractAddress,
                bytecode: jsonObject.init
            }))
            // console.log('Parsed JSON object:', jsonObject.hash);
        }
      } catch (error) {
        console.error('Error parsing JSON from line:', error);
      }
    //   break
    }

    rl.close();
  } catch (err) {
    console.error('Error reading file:', err);
  }

}

void main()
