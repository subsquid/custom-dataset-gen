#!/usr/bin/env python3
"""
Deduplicate contracts.parquet files in data/[chunk]/ directories.
For each address, keep the row with the lowest number.
"""

import os
import glob
import pyarrow.parquet as pq
import pyarrow as pa
import logging

# Set up logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

def deduplicate_parquet_file(filepath):
    """Deduplicate a single parquet file by address, keeping lowest number."""
    try:
        # Read the parquet file
        table = pq.read_table(filepath)
        df = table.to_pandas()
        
        original_count = len(df)
        
        if original_count == 0:
            logger.info(f"{filepath}: Empty file, skipping")
            return 0
        
        # Convert address to hex string for grouping (it's stored as bytes)
        # The address column is fixed_size_binary[20]
        df['address_hex'] = df['address'].apply(lambda x: x.hex() if isinstance(x, bytes) else x)
        
        # Group by address and keep the row with the minimum number
        # For ties, keep the first occurrence
        idx = df.groupby('address_hex')['number'].idxmin()
        df_deduped = df.loc[idx].copy()
        
        # Drop the helper column
        df_deduped = df_deduped.drop(columns=['address_hex'])
        
        # Convert address back to bytes if needed
        # The original is fixed_size_binary[20], we need to ensure it stays that way
        
        deduped_count = len(df_deduped)
        duplicates_removed = original_count - deduped_count
        
        if duplicates_removed > 0:
            # Write back to parquet
            # Get the original schema
            schema = table.schema
            
            # Convert back to pyarrow table
            new_table = pa.Table.from_pandas(df_deduped, schema=schema)
            
            # Write to a temp file first, then replace
            temp_filepath = filepath + '.tmp'
            pq.write_table(new_table, temp_filepath, compression='snappy')
            
            # Replace original with temp
            os.replace(temp_filepath, filepath)
            
            logger.info(f"{filepath}: {original_count} -> {deduped_count} (removed {duplicates_removed})")
        else:
            logger.info(f"{filepath}: No duplicates found ({original_count} rows)")
        
        return duplicates_removed
        
    except Exception as e:
        logger.error(f"Error processing {filepath}: {e}")
        raise

def main():
    # Find all contracts.parquet files in data/*/ directories
    pattern = 'data/*/contracts.parquet'
    files = glob.glob(pattern)
    
    logger.info(f"Found {len(files)} contracts.parquet files to process")
    
    total_duplicates_removed = 0
    
    for i, filepath in enumerate(files):
        if (i + 1) % 100 == 0:
            logger.info(f"Progress: {i + 1}/{len(files)} files processed")
        
        try:
            duplicates = deduplicate_parquet_file(filepath)
            total_duplicates_removed += duplicates
        except Exception as e:
            logger.error(f"Failed to process {filepath}: {e}")
            # Continue with other files
    
    logger.info(f"Done! Total duplicates removed: {total_duplicates_removed}")

if __name__ == '__main__':
    main()
