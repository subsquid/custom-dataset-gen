#!/usr/bin/env python3
"""
Verify that all addresses and numbers from data/*.parquet are in seen_contracts.json
"""

import json
import glob
import pyarrow.parquet as pq

def load_seen_contracts():
    """Load seen_contracts.json (JSONL format) into a set for fast lookup."""
    seen = set()
    print("Loading seen_contracts.json...")
    with open('seen_contracts.json', 'r') as f:
        for line in f:
            obj = json.loads(line.strip())
            addr = obj['address'].lower()
            number = obj['number']
            seen.add((addr, number))
    print(f"Loaded {len(seen)} address+number pairs from seen_contracts.json")
    return seen

def verify_parquet_contracts():
    """Verify all contracts in parquet files are in seen_contracts.json."""
    seen = load_seen_contracts()
    
    pattern = 'data/*/contracts.parquet'
    files = glob.glob(pattern)
    
    print(f"\nChecking {len(files)} parquet files...")
    
    total_checked = 0
    missing = []
    
    for i, filepath in enumerate(files):
        if (i + 1) % 500 == 0:
            print(f"Progress: {i + 1}/{len(files)}")
        
        try:
            table = pq.read_table(filepath)
            df = table.to_pandas()
            
            for _, row in df.iterrows():
                addr = row['address'].hex() if isinstance(row['address'], bytes) else row['address']
                addr = addr.lower()
                number = row['number']
                
                total_checked += 1
                
                if (addr, number) not in seen:
                    missing.append((addr, number, filepath))
                    
        except Exception as e:
            print(f"Error reading {filepath}: {e}")
    
    print(f"\n=== Results ===")
    print(f"Total contracts checked: {total_checked}")
    print(f"Missing from seen_contracts.json: {len(missing)}")
    
    if missing:
        print("\nFirst 10 missing entries:")
        for addr, number, filepath in missing[:10]:
            print(f"  {addr} (number: {number}) in {filepath}")
    
    return len(missing) == 0

if __name__ == '__main__':
    verify_parquet_contracts()
