import * as fs from 'fs'
import * as readline from 'readline';
import pkg from 'js-sha3';
const { keccak256 } = pkg;
import RLP from 'rlp';

/**
 * Calculates the Ethereum contract address based on the sender address, nonce, and bytecode.
 *
 * @param senderAddress The address of the account deploying the contract.
 * @param nonce The nonce of the deployment transaction.
 * @param bytecode The compiled bytecode of the contract.
 * @returns The calculated contract address.
 */
function calculateContractAddress(senderAddress: string, nonce: number): string {
  // Validate inputs (basic checks)
  if (!/^(0x)?[0-9a-fA-F]{40}$/.test(senderAddress)) {
    throw new Error("Invalid sender address format.  Must be a 40-character hex string (with or without 0x prefix).");
  }
  if (typeof nonce !== 'number' || !Number.isInteger(nonce) || nonce < 0) {
    throw new Error("Invalid nonce. Must be a non-negative integer.");
  }

  // Encode data using RLP
  const rlpEncoded = RLP.encode([senderAddress, nonce]);

  // Calculate the Keccak-256 hash
  const hash = keccak256(rlpEncoded);

  // Extract the contract address (last 20 bytes)
  const contractAddress = '0x' + hash.substring(24);

  return contractAddress;
}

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
    const fileStream = fs.createReadStream("contracts_pt1.json");

    const rl = readline.createInterface({
      input: fileStream,
      crlfDelay: Infinity // Recognize all instances of CR LF ('\r\n') as single line breaks.
    });

    for await (const line of rl) {
      try {
        const jsonObject = JSON.parse(line);
        // console.log(jsonObject.input)

        const contractAddress = calculateContractAddress(jsonObject.from, jsonObject.nonce);

        let res = acc.has(contractAddress)
        if (res) {
        // console.log(res)
            console.log(JSON.stringify({
                address: contractAddress,
                bytecode: jsonObject.input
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