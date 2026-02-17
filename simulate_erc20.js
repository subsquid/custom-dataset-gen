import Web3 from "web3"
import * as fs from 'fs'
import * as readline from 'readline';
import { spawn } from 'child_process';
import { ethers } from 'ethers';

let anvilProcess = null;

async function startAnvil() {
  return new Promise((resolve, reject) => {
    console.log('Starting anvil...');
    anvilProcess = spawn('anvil', ['--host', '127.0.0.1', '--port', '8545', '--chain-id', '1'], {
      stdio: ['ignore', 'pipe', 'pipe']
    });

    let started = false;
    
    anvilProcess.stdout.on('data', (data) => {
      const output = data.toString();
      if (output.includes('Listening on') && !started) {
        started = true;
        console.log('Anvil started successfully');
        resolve();
      }
    });

    anvilProcess.stderr.on('data', (data) => {
      const output = data.toString();
      if (output.includes('Listening on') && !started) {
        started = true;
        console.log('Anvil started successfully');
        resolve();
      }
    });

    anvilProcess.on('error', (err) => {
      console.error('Failed to start anvil:', err);
      reject(err);
    });

    setTimeout(() => {
      if (!started) {
        console.log('Anvil may have started (timeout)');
        resolve();
      }
    }, 10000);
  });
}

async function tryDeployWithEthers(provider, bytecode) {
  try {
    // Get the wallet
    const wallet = ethers.HDNodeWallet.fromPhrase("test test test test test test test test test test test junk");
    const signer = wallet.connect(provider);
    
    // Try to deploy - this will only work if we have creation bytecode
    const factory = new ethers.ContractFactory([], bytecode, signer);
    const contract = await factory.deploy({
      gasLimit: 3000000
    });
    return contract;
  } catch (e) {
    console.log(`  ethers deploy failed: ${e.message}`);
    return null;
  }
}

async function getMetadataViaCall(w3, address, blockNumber) {
  try {
    // Try calling with explicit gas
    const contract = new w3.eth.Contract([
      {"constant":true,"inputs":[],"name":"name","outputs":[{"name":"","type":"string"}],"payable":false,"stateMutability":"view","type":"function"},
      {"constant":true,"inputs":[],"name":"symbol","outputs":[{"name":"","type":"string"}],"payable":false,"stateMutability":"view","type":"function"},
      {"constant":true,"inputs":[],"name":"decimals","outputs":[{"name":"","type":"uint8"}],"payable":false,"stateMutability":"view","type":"function"}
    ], address);

    let name = null, symbol = null, decimals = null;
    
    try {
      name = await contract.methods.name().call({ from: (await w3.eth.getAccounts())[0], gas: 3000000 });
    } catch(e) {}
    
    try {
      symbol = await contract.methods.symbol().call({ from: (await w3.eth.getAccounts())[0], gas: 3000000 });
    } catch(e) {}
    
    try {
      decimals = await contract.methods.decimals().call({ from: (await w3.eth.getAccounts())[0], gas: 3000000 });
      decimals = decimals !== null ? parseInt(decimals.toString()) : null;
    } catch(e) {}

    return {
      address: address,
      number: blockNumber,
      name: name,
      symbol: symbol,
      decimals: decimals
    };
  } catch (error) {
    return {
      address: address,
      number: blockNumber,
      name: null,
      symbol: null,
      decimals: null
    };
  }
}

async function main() {
  await startAnvil();
  await new Promise(resolve => setTimeout(resolve, 2000));

  const w3 = new Web3(new Web3.providers.HttpProvider('http://127.0.0.1:8545'));
  const provider = new ethers.JsonRpcProvider('http://127.0.0.1:8545');

  try {
    const accounts = await w3.eth.getAccounts();
    console.log('Connected to Anvil!');
    console.log('Using account:', accounts[0]);
  } catch (error) {
    console.error('Not connected to Anvil.');
    if (anvilProcess) anvilProcess.kill();
    return;
  }

  // Import the wallet
  const privateKey = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
  const wallet = new ethers.Wallet(privateKey, provider);

  const results = [];
  let lineCount = 0;

  try {
    const fileStream = fs.createReadStream("erc20_need_to_simulate.json");
    const rl = readline.createInterface({
      input: fileStream,
      crlfDelay: Infinity
    });

    for await (const line of rl) {
      try {
        const jsonObject = JSON.parse(line);
        lineCount++;
        
        const originalAddress = jsonObject.address;
        const blockNumber = jsonObject.number;
        const contractCode = jsonObject.code;

        console.log(`\nProcessing ${lineCount}: ${originalAddress} (block ${blockNumber})`);
        console.log(`  Code length: ${contractCode.length} chars`);
        
        // Try anvil_setCode first (this sets runtime code)
        try {
          // @ts-ignore
          await provider.send('anvil_setCode', [originalAddress, contractCode]);
          console.log(`  anvil_setCode succeeded`);
        } catch(e) {
          console.log(`  anvil_setCode failed: ${e.message}`);
        }
        
        // Wait a bit
        await new Promise(resolve => setTimeout(resolve, 300));
        
        // Try to get metadata
        const metadata = await getMetadataViaCall(w3, originalAddress, blockNumber);
        
        console.log(`  Result: name=${metadata.name}, symbol=${metadata.symbol}, decimals=${metadata.decimals}`);
        results.push(metadata);
        
      } catch (error) {
        console.error('Error:', error.message);
      }
    }
    rl.close();

    console.log(`\n\nProcessed ${lineCount} contracts`);

  } catch (err) {
    console.error('Error reading file:', err);
  }

  const outputPath = 'erc20_simulated.json';
  const writeStream = fs.createWriteStream(outputPath);
  
  for (const result of results) {
    writeStream.write(JSON.stringify(result) + '\n');
  }
  writeStream.end();

  console.log(`Results written to ${outputPath}`);

  if (anvilProcess) {
    console.log('Stopping anvil...');
    anvilProcess.kill();
  }
}

main().catch(console.error);
