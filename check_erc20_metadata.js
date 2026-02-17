const fs = require('fs');
const { whatsabi } = require('@shazow/whatsabi');

// Load contracts from file
const contracts = JSON.parse(fs.readFileSync('./erc20_for_local_deploy.json', 'utf8'));

console.log(`Loaded ${contracts.length} contracts`);

const erc20NeedToSimulate = [];
const erc20NoMetadata = [];

// ERC20 standard function signatures
const ERC20_NAME_SELECTOR = '0x06fdde03';    // name()
const ERC20_SYMBOL_SELECTOR = '0x95d89b41';  // symbol()
const ERC20_DECIMALS_SELECTOR = '0x313ce567'; // decimals()

for (const contract of contracts) {
  const { address, number, code } = contract;
  
  try {
    // Get ABI from bytecode using whatsabi
    const abi = whatsabi.abiFromBytecode(code);
    
    // Check if the ABI contains any of name, symbol, or decimals functions
    const hasName = abi.some(item => item.type === 'function' && item.selector === ERC20_NAME_SELECTOR);
    const hasSymbol = abi.some(item => item.type === 'function' && item.selector === ERC20_SYMBOL_SELECTOR);
    const hasDecimals = abi.some(item => item.type === 'function' && item.selector === ERC20_DECIMALS_SELECTOR);
    
    // If contract has ANY of the metadata functions, we need to simulate
    if (hasName || hasSymbol || hasDecimals) {
      erc20NeedToSimulate.push(contract);
      const present = []
      if (hasName) present.push('name');
      if (hasSymbol) present.push('symbol');
      if (hasDecimals) present.push('decimals');
      console.log(`✓ ${address} has: ${present.join(', ')}`);
    } else {
      erc20NoMetadata.push(contract);
      console.log(`✗ ${address} missing: name, symbol, decimals`);
    }
  } catch (error) {
    console.error(`Error processing ${address}:`, error.message);
    erc20NoMetadata.push(contract);
  }
}

console.log(`\nSummary:`);
console.log(`- Contracts with at least one metadata function (need to simulate): ${erc20NeedToSimulate.length}`);
console.log(`- Contracts without any metadata: ${erc20NoMetadata.length}`);

// Save to output files as JSON Lines (one contract per line)
const needToSimulateStream = fs.createWriteStream('./erc20_need_to_simulate.json');
for (const contract of erc20NeedToSimulate) {
  needToSimulateStream.write(JSON.stringify(contract) + '\n');
}
needToSimulateStream.end();

const noMetadataStream = fs.createWriteStream('./erc20_no_metadata.json');
for (const contract of erc20NoMetadata) {
  noMetadataStream.write(JSON.stringify(contract) + '\n');
}
noMetadataStream.end();

console.log(`\nSaved to erc20_need_to_simulate.json and erc20_no_metadata.json`);
