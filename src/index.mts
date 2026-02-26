import { ethers } from "ethers";
import { whatsabi } from "@shazow/whatsabi";
import * as fs from 'fs'
import * as readline from 'readline';

// Works with any provider (or client) library like Ethers.js, Viem, or Web3.js!
// const provider = ethers.getDefaultProvider("wss://ethereum-rpc.publicnode.com");
// const address = "0xdac17f958d2ee523a2206206994597c13d831ec7"; // Or your fav contract address
//console.log("ready")
// Quick-start:
// const code = await provider.getCode(address);
//console.log(code);

function getString(string_data: string, len: number): string | null {
    if ((len > 32) || (len < 0)) return null;
    const should_be_zeroes = string_data.slice(len * 2)
    if (should_be_zeroes !== "0".repeat(should_be_zeroes.length)) {
        return null
    }
    let str = Buffer.from(string_data, "hex").toString().replace(/\0*$/, "");
    // if (str.length != len) {
    //     return null;
    // }
    return str;
}

async function main() {
    let signatures = ['0x06fdde03', '0x95d89b41', '0x313ce567', '0x18160ddd', '0x70a08231', '0xa9059cbb', '0xdd62ed3e', '0x095ea7b3', '0x23b872dd']
try {
    const fileStream = fs.createReadStream("filter_pt3.json");

    const rl = readline.createInterface({
      input: fileStream,
      crlfDelay: Infinity // Recognize all instances of CR LF ('\r\n') as single line breaks.
    });

    for await (const line of rl) {
      try {
        const jsonObject = JSON.parse(line);
        // console.log(jsonObject.input)

        const selectors = whatsabi.selectorsFromBytecode(jsonObject.bytecode);
        let union_set = new Set([signatures, selectors].flat())
        if (union_set.size == selectors.length) {
          console.log(JSON.stringify(jsonObject))
          continue

            let probably_calldata = jsonObject.bytecode.substring(jsonObject.bytecode.length - 256); // last two stings
            let args = probably_calldata.match(/.{1,64}/g);
            
            let description = getString(args[1], parseInt(args[0],16))
            let ticker = getString(args[3], parseInt(args[2], 16))
            // if (description === null || ticker === null) {
            //     continue
            // }
            // let description = "a"
            // let ticker = "b"
            console.log(jsonObject.address, `"${description}"`, ticker)
            // if ((ticker === null && description !== null) || (ticker !== null && description === null)) {
            //     console.log(jsonObject.address)
            //     console.log(args)
            //     console.log(description, ticker)
            //     break
            // }
            // break
        }
      } catch (error) {
        console.error('Error parsing JSON from line:', error);
      }
      
    }

    rl.close();
  } catch (err) {
    console.error('Error reading file:', err);
  }
}

void main()

// const abi = whatsabi.abiFromBytecode(code);
// console.log(abi);


//const result = await whatsabi.autoload(address, { provider });
//console.log(result.abi);
