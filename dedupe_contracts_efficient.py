#!/usr/bin/env python3
"""
Memory-efficient deduplication of contracts.parquet files.
Process in smaller batches to avoid memory issues.
"""

import os
import glob
import pyarrow.parquet as pq
import pyarrow as pa
import logging
from collections import defaultdict

# Set up logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

def process_single_file_efficient(filepath, addresses_to_remove):
    """Remove specific addresses from a single file efficiently."""
    try:
        table = pq.read_table(filepath)
        df = table.to_pandas()
        
        if len(df) == 0:
            return 0
        
        # Convert address to hex
        addresses = df['address'].apply(lambda x: x.hex() if isinstance(x, bytes) else x)
        
        # Find rows to keep (not in addresses_to_remove)
        mask = ~addresses.isin(addresses_to_remove)
        
        if mask.all():
            return 0  # Nothing to remove
        
        original_count = len(df)
        df_filtered = df[mask].copy()
        new_count = len(df_filtered)
        removed = original_count - new_count
        
        if removed > 0:
            new_table = pa.Table.from_pandas(df_filtered, schema=table.schema)
            temp_filepath = filepath + '.tmp'
            pq.write_table(new_table, temp_filepath, compression='snappy')
            os.replace(temp_filepath, filepath)
        
        return removed
        
    except Exception as e:
        logger.error(f"Error processing {filepath}: {e}")
        return 0

def main():
    pattern = 'data/*/contracts.parquet'
    files = glob.glob(pattern)
    
    logger.info(f"Found {len(files)} contracts.parquet files")
    
    # First pass: find which addresses have duplicates and track their lowest number entry
    # Use a dictionary to track: address -> (filepath, number)
    address_best = {}  # address -> (filepath, number)
    
    logger.info("First pass: Finding duplicates...")
    
    for i, filepath in enumerate(files):
        if (i + 1) % 500 == 0:
            logger.info(f"Progress: {i + 1}/{len(files)}")
        
        try:
            table = pq.read_table(filepath)
            df = table.to_pandas()
            
            for _, row in df.iterrows():
                addr = row['address'].hex() if isinstance(row['address'], bytes) else row['address']
                number = row['number']
                
                if addr not in address_best or number < address_best[addr][1]:
                    address_best[addr] = (filepath, number)
                    
        except Exception as e:
            logger.error(f"Error reading {filepath}: {e}")
    
    # Now find all non-best entries for each address
    logger.info("Finding duplicates to remove...")
    
    # Build a map of filepath -> set of addresses to remove
    removals_by_file = defaultdict(set)
    
    # Second pass: find all entries that are NOT the best for each address
    for i, filepath in enumerate(files):
        if (i + 1) % 500 == 0:
            logger.info(f"Progress: {i + 1}/{len(files)}")
        
        try:
            table = pq.read_table(filepath)
            df = table.to_pandas()
            
            for _, row in df.iterrows():
                addr = row['address'].hex() if isinstance(row['address'], bytes) else row['address']
                number = row['number']
                
                # If this is NOT the best entry for this address, mark for removal
                best_file, best_number = address_best[addr]
                if filepath != best_file or number != best_number:
                    removals_by_file[filepath].add(addr)
                    
        except Exception as e:
            logger.error(f"Error reading {filepath}: {e}")
    
    # Now remove the duplicates
    logger.info(f"Removing duplicates from {len(removals_by_file)} files...")
    
    total_removed = 0
    for filepath, addresses in removals_by_file.items():
        removed = process_single_file_efficient(filepath, addresses)
        total_removed += removed
        if removed > 0:
            logger.info(f"{filepath}: removed {removed} duplicates")
    
    logger.info(f"Done! Total duplicates removed: {total_removed}")

if __name__ == '__main__':
    main()
