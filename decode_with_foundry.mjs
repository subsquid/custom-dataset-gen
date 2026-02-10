//const { Web3 } = await import("web3");
import Web3 from "web3"
import * as fs from 'fs'
import * as readline from 'readline';

async function getMetadata(w3, from, contractBytecode) {
  const contractABI = JSON.parse(`[
    {"constant":true,"inputs":[],"name":"symbol","outputs":[{"name":"","type":"string"}],"payable":false,"stateMutability":"view","type":"function"},
    {"constant":true,"inputs":[],"name":"name","outputs":[{"name":"","type":"string"}],"payable":false,"stateMutability":"view","type":"function"}
  ]`);

  const contract = new w3.eth.Contract(contractABI)
  let newContractInstance = await contract.deploy({
    data: contractBytecode,
  }).send({
    from, // Use your default account
    gas: 2000000,
  });
  let tokenMetadata = await Promise.all([
    newContractInstance.methods.name().call(),
    newContractInstance.methods.symbol().call()
  ]);
  return tokenMetadata
}


async function processBatch(w3, contracts, accounts) {
  let acc = []
  while (contracts.length > 0) {
    let mini_batch = contracts.splice(0, accounts.length)
    let futures = mini_batch.map((contract, idx) => getMetadata(w3, accounts[idx], contract.bytecode));
    let results = await Promise.allSettled(futures)
    results.map((v, idx) => v.address = mini_batch[idx].address)
    //console.log(results)
    
    acc.push(...results.filter(v => v.status === 'fulfilled').map(v => [v.address].concat(v.value)))
    break
  }
  return acc;
}

async function main() {
  // Connect to Anvil
  const w3 = new Web3(new Web3.providers.HttpProvider('http://127.0.0.1:8545'));

  // Check connection
  try {
    const accounts = await w3.eth.getAccounts();
    // console.log('Connected to Anvil!');
    // console.log(accounts)
  } catch (error) {
    console.error('Not connected to Anvil. Check Anvil is running and the provider URL is correct.');
    return;
  }

  let keys = [
    "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80",
    "0x59c6995e998f97a5a0044966f0945389dc9e86dae88c7a8412f4603b6b78690d",
    "0x5de4111afa1a4b94908f83103eb1f1706367c2e68ca870fc3fb9a804cdab365a",
    "0x7c852118294e51e653712a81e05800f419141751be58f605c371e15141b007a6",
    "0x47e179ec197488593b187f80a00eb0da91f1b9d0b13f8733639f19c30a34926a",
    "0x8b3a350cf5c34c9194ca85829a2df0ec3153be0318b5e2d3348e872092edffba",
    "0x92db14e403b83dfe3df233f83dfa3a0d7096f21ca9b0d6d6b8d88b2b4ec1564e",
    "0x4bbbf85ce3377467afe5d46f804f221813b2bb87f24d81f60f1fcdbf7cbf4356",
    "0xdbda1821b80551c9d65939329250298aa3472ba22feea921c0cf5d620ea67b97",
    "0x2a871d0798f97d79848a013d4936a73bf4cc922c825d33c1cf7073dff6d409c6"
  ]
  keys.map(key => w3.eth.accounts.wallet.add(key));

  let addrs = await w3.eth.getAccounts();

  // console.log(addrs)

  try {
    const fileStream = fs.createReadStream("erc20_contracts_pt3.json");

    const rl = readline.createInterface({
      input: fileStream,
      crlfDelay: Infinity // Recognize all instances of CR LF ('\r\n') as single line breaks.
    });

    let bc = [];
    let ctr = 0;

    for await (const line of rl) {
      if (ctr < (46757 + 76956)) {
        ctr += 1;
        continue
      }
      try {
        const jsonObject = JSON.parse(line);

        const contractBytecode = jsonObject.bytecode;
        // // console.log(contractBytecode)
        // try {
        //   let tokenMetadata = await getMetadata(w3, addrs[0], contractBytecode)
        //   console.log(tokenMetadata)
        //   // break
        // } catch (error) {

        // }

        bc.push(jsonObject)
        if (bc.length >= addrs.length) {
          let res = await processBatch(w3, bc, addrs)
          // console.log(res)
          res.map(v => console.log(JSON.stringify({
            address: v[0],
            name: v[1],
            symbol: v[2]
          })))
          bc = []
        }
    
      } catch (error) {
        console.error('Error parsing JSON from line:', error);
      }
      // break
    }
    rl.close();

    // let futures = bc.map((bytecode, idx) => getMetadata(w3, addrs[idx], bytecode));
    // let results = await Promise.allSettled(futures)
    // console.log(results)
  } catch (err) {
    console.error('Error reading file:', err);
  }
}

main();
