#!/usr/bin/env python3
import pyarrow.parquet as pq
import os
import sys

def get_all_ranges(base_dir):
    """Get all range directories from the base directory."""
    ranges = []
    for entry in os.listdir(base_dir):
        full_path = os.path.join(base_dir, entry)
        if os.path.isdir(full_path) and '-' in entry:
            ranges.append(entry)
    return ranges

def extract_token_addresses(parquet_path):
    """Extract unique token addresses from a parquet file by reading row groups."""
    addresses = set()
    corrupted_rgs = []
    try:
        pf = pq.ParquetFile(parquet_path)
        num_row_groups = pf.metadata.num_row_groups
        
        for i in range(num_row_groups):
            try:
                table = pf.read_row_group(i, columns=['tokenAddress'])
                df = table.to_pandas()
                for addr in df['tokenAddress']:
                    if addr is not None:
                        addr_hex = '0x' + addr.hex()
                        addresses.add(addr_hex.lower())
            except Exception as e:
                # Log corrupted row group to stderr
                print(f"ERROR: {parquet_path} - Row group {i}: {str(e)}", file=sys.stderr)
                corrupted_rgs.append(i)
    except Exception as e:
        print(f"Error opening {parquet_path}: {e}", file=sys.stderr)
    
    return addresses, corrupted_rgs

def load_existing_addresses(file_path):
    """Load addresses from output files (40 hex chars without 0x prefix)."""
    addresses = set()
    if os.path.exists(file_path):
        with open(file_path, 'r') as f:
            for line in f:
                addr = line.strip().lower()
                if len(addr) == 40:  # 40 hex chars without 0x
                    addresses.add(addr)
    return addresses

def main():
    print('Loading existing addresses from output files...', file=sys.stderr)
    
    # Load addresses from output files
    approve_addresses = load_existing_addresses('output_approve.txt')
    print(f"Loaded {len(approve_addresses)} addresses from output_approve.txt", file=sys.stderr)
    
    tx_addresses = load_existing_addresses('output_transactions.txt')
    print(f"Loaded {len(tx_addresses)} addresses from output_transactions.txt", file=sys.stderr)
    
    # Combine both sets
    existing_addresses = approve_addresses | tx_addresses
    print(f"Total unique addresses in output files: {len(existing_addresses)}", file=sys.stderr)
    
    # Get all ranges from data directory
    print('\nScanning data directory...', file=sys.stderr)
    data_ranges = get_all_ranges('data')
    print(f"Found {len(data_ranges)} ranges in data/", file=sys.stderr)
    
    # Extract all unique token addresses
    all_token_addresses = set()
    processed = 0
    
    for range_dir in data_ranges:
        parquet_path = os.path.join('data', range_dir, 'transactions.parquet')
        
        if os.path.exists(parquet_path):
            addresses, corrupted = extract_token_addresses(parquet_path)
            for addr in addresses:
                # Remove 0x prefix for consistency
                addr_no_prefix = addr.replace('0x', '')
                all_token_addresses.add(addr_no_prefix)
        
        processed += 1
        if processed % 5 == 0:
            print(f"Processed {processed}/{len(data_ranges)} ranges, found {len(all_token_addresses)} unique addresses so far", file=sys.stderr)
    
    print(f"\nTotal unique tokenAddresses in parquet files: {len(all_token_addresses)}", file=sys.stderr)
    
    # Filter out addresses that are already in output files
    missing_addresses = []
    for addr in all_token_addresses:
        if addr not in existing_addresses:
            missing_addresses.append(addr)
    
    print(f"Addresses NOT in output files: {len(missing_addresses)}", file=sys.stderr)
    
    # Sort for consistent output
    missing_addresses.sort()
    
    # Write to output_read_missed.txt (without 0x prefix to match output files format)
    with open('output_read_missed.txt', 'w') as f:
        f.write('\n'.join(missing_addresses) + '\n')
    print('\nWritten to output_read_missed.txt', file=sys.stderr)
    
    # Show first few
    print('\nFirst 10 missing addresses:', file=sys.stderr)
    for i, addr in enumerate(missing_addresses[:10]):
        print(f"  {addr}", file=sys.stderr)

if __name__ == '__main__':
    main()
