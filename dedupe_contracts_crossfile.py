#!/usr/bin/env python3
"""
Deduplicate contracts.parquet files across ALL chunks in data/[chunk]/ directories.
For each address that appears in multiple files, keep only the one with the lowest number (block).
"""

import os
import glob
import pyarrow.parquet as pq
import pyarrow as pa
import pandas as pd
import logging
from collections import defaultdict

# Set up logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

def load_all_contracts():
    """Load all contracts from all parquet files and track which file each address is in."""
    pattern = 'data/*/contracts.parquet'
    files = glob.glob(pattern)
    
    logger.info(f"Found {len(files)} contracts.parquet files")
    
    # address -> list of (filepath, number, row_index)
    address_entries = defaultdict(list)
    
    for filepath in files:
        try:
            table = pq.read_table(filepath)
            df = table.to_pandas()
            
            # Convert address bytes to hex string
            df['address_hex'] = df['address'].apply(lambda x: x.hex() if isinstance(x, bytes) else x)
            
            for idx, row in df.iterrows():
                address_entries[row['address_hex']].append({
                    'filepath': filepath,
                    'number': row['number'],
                    'idx': idx
                })
                
        except Exception as e:
            logger.error(f"Error reading {filepath}: {e}")
    
    return address_entries

def find_duplicates_across_files():
    """Find addresses that appear in multiple files."""
    address_entries = load_all_contracts()
    
    # Find addresses that appear in multiple files
    duplicates = {addr: entries for addr, entries in address_entries.items() if len(entries) > 1}
    
    logger.info(f"Found {len(duplicates)} addresses with duplicates across files")
    
    return duplicates, address_entries

def process_duplicates(duplicates):
    """Process duplicates: keep the one with lowest number, remove others."""
    total_removed = 0
    
    # For each address with duplicates, determine which entry to keep
    for address, entries in duplicates.items():
        # Sort by number (ascending) - keep the one with lowest number
        entries_sorted = sorted(entries, key=lambda x: x['number'])
        
        # Keep the first one (lowest number), mark others for removal
        keep_entry = entries_sorted[0]
        remove_entries = entries_sorted[1:]
        
        # Group remove_entries by filepath
        removals_by_file = defaultdict(list)
        for entry in remove_entries:
            removals_by_file[entry['filepath']].append(entry['idx'])
        
        # Process each file that has entries to remove
        for filepath, indices_to_remove in removals_by_file.items():
            try:
                # Read the file
                table = pq.read_table(filepath)
                df = table.to_pandas()
                
                original_count = len(df)
                
                # Convert address to hex for filtering
                df['address_hex'] = df['address'].apply(lambda x: x.hex() if isinstance(x, bytes) else x)
                
                # Remove the duplicate entries (keep those that are NOT in indices_to_remove)
                # We need to map back from original indices
                df_filtered = df[~df.index.isin(indices_to_remove)].copy()
                df_filtered = df_filtered.drop(columns=['address_hex'])
                
                new_count = len(df_filtered)
                removed_count = original_count - new_count
                
                if removed_count > 0:
                    # Write back
                    new_table = pa.Table.from_pandas(df_filtered, schema=table.schema)
                    temp_filepath = filepath + '.tmp'
                    pq.write_table(new_table, temp_filepath, compression='snappy')
                    os.replace(temp_filepath, filepath)
                    
                    logger.info(f"{filepath}: removed {removed_count} duplicate(s) for address {address[:20]}...")
                    total_removed += removed_count
                    
            except Exception as e:
                logger.error(f"Error processing {filepath}: {e}")
    
    return total_removed

def main():
    logger.info("Starting cross-file deduplication...")
    
    # Find duplicates across files
    duplicates, address_entries = find_duplicates_across_files()
    
    if not duplicates:
        logger.info("No duplicates found across files!")
        return
    
    # Process and remove duplicates
    total_removed = process_duplicates(duplicates)
    
    logger.info(f"Done! Total duplicate entries removed: {total_removed}")

if __name__ == '__main__':
    main()
