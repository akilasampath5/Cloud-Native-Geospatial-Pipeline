#!/usr/bin/env python3
"""
Command-line interface for the Cloud-Native Geospatial Pipeline.

Usage:
    python pipeline_cli.py --config config.yaml
    python pipeline_cli.py --source gs://bucket/data --target my-output-bucket
"""

import argparse
import logging
import sys
from pathlib import Path

from src.pipeline import GeospatialPipeline
from src.utils import setup_logging, check_gcs_credentials


def parse_args():
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(
        description='Cloud-Native Geospatial Pipeline for processing climate data'
    )
    
    parser.add_argument(
        '--config',
        type=str,
        default='config.yaml',
        help='Path to configuration YAML file (default: config.yaml)'
    )
    
    parser.add_argument(
        '--source',
        type=str,
        help='Source data URL (overrides config)'
    )
    
    parser.add_argument(
        '--target',
        type=str,
        help='Target GCS bucket name (overrides config)'
    )
    
    parser.add_argument(
        '--credentials',
        type=str,
        help='Path to GCP service account credentials JSON'
    )
    
    parser.add_argument(
        '--start-date',
        type=str,
        help='Start date for temporal filtering (YYYY-MM-DD)'
    )
    
    parser.add_argument(
        '--end-date',
        type=str,
        help='End date for temporal filtering (YYYY-MM-DD)'
    )
    
    parser.add_argument(
        '--variables',
        type=str,
        nargs='+',
        help='Variables to process (space-separated)'
    )
    
    parser.add_argument(
        '--dry-run',
        action='store_true',
        help='Run in dry-run mode (no data will be saved)'
    )
    
    parser.add_argument(
        '--validate',
        action='store_true',
        help='Validate output after processing'
    )
    
    parser.add_argument(
        '--use-dask',
        action='store_true',
        default=True,
        help='Use Dask for parallel processing (default: True)'
    )
    
    parser.add_argument(
        '--verbose',
        '-v',
        action='store_true',
        help='Enable verbose logging'
    )
    
    return parser.parse_args()


def main():
    """Main entry point for CLI."""
    args = parse_args()
    
    # Check for config file
    if not Path(args.config).exists():
        print(f"Error: Configuration file not found: {args.config}")
        sys.exit(1)
    
    # Check GCS credentials
    if not check_gcs_credentials() and not args.credentials:
        print("Warning: No GCS credentials found. Set GOOGLE_APPLICATION_CREDENTIALS")
        print("or provide --credentials flag")
    
    try:
        # Determine source and target
        import yaml
        with open(args.config, 'r') as f:
            config = yaml.safe_load(f)
        
        source_url = args.source or config.get('source', {}).get('url')
        target_bucket = args.target or config.get('storage', {}).get('gcs_bucket')
        
        if not source_url:
            print("Error: No source URL specified (use --source or config.yaml)")
            sys.exit(1)
        
        if not target_bucket:
            print("Error: No target bucket specified (use --target or config.yaml)")
            sys.exit(1)
        
        # Setup logging
        log_level = 'DEBUG' if args.verbose else config.get('logging', {}).get('level', 'INFO')
        setup_logging({'level': log_level, 'format': 'text'})
        
        logger = logging.getLogger(__name__)
        logger.info("="*60)
        logger.info("Cloud-Native Geospatial Pipeline")
        logger.info("="*60)
        logger.info(f"Source: {source_url}")
        logger.info(f"Target: {target_bucket}")
        logger.info(f"Config: {args.config}")
        
        # Initialize pipeline
        pipeline = GeospatialPipeline(
            source_url=source_url,
            target_bucket=target_bucket,
            config_path=args.config,
            credentials_path=args.credentials
        )
        
        # Update config with CLI arguments if provided
        if args.start_date or args.end_date:
            time_range = {}
            if args.start_date:
                time_range['start'] = args.start_date
            if args.end_date:
                time_range['end'] = args.end_date
            pipeline.config['source']['time_range'] = time_range
            logger.info(f"Time range filter: {time_range}")
        
        if args.variables:
            pipeline.config['source']['variables'] = args.variables
            logger.info(f"Variable filter: {args.variables}")
        
        # Dry run mode
        if args.dry_run:
            logger.info("DRY RUN MODE - No data will be saved")
            pipeline.config['debug'] = {'dry_run': True}
        
        # Execute pipeline
        logger.info("Starting pipeline execution...")
        results = pipeline.execute(use_dask=args.use_dask)
        
        # Print results
        logger.info("="*60)
        logger.info("Pipeline Execution Summary")
        logger.info("="*60)
        logger.info(f"Status: {results['status']}")
        logger.info(f"Duration: {results.get('duration', 0):.2f} seconds")
        logger.info(f"Records processed: {results.get('records_processed', 0)}")
        
        if 'output_path' in results:
            logger.info(f"Output: gs://{target_bucket}/{results['output_path']}")
        
        # Validate output if requested
        if args.validate and 'output_path' in results:
            logger.info("Validating output...")
            is_valid = pipeline.validate_output(results['output_path'])
            logger.info(f"Validation: {'PASSED' if is_valid else 'FAILED'}")
        
        logger.info("="*60)
        logger.info("Pipeline completed successfully!")
        
        return 0
    
    except KeyboardInterrupt:
        logger.warning("Pipeline interrupted by user")
        return 130
    
    except Exception as e:
        logger.error(f"Pipeline failed with error: {e}", exc_info=True)
        return 1


if __name__ == "__main__":
    sys.exit(main())
