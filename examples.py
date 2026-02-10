#!/usr/bin/env python3
"""
Example script demonstrating how to use the Cloud-Native Geospatial Pipeline.

This script shows various use cases and features of the pipeline.
"""

import logging
from datetime import datetime
import xarray as xr

from src.pipeline import GeospatialPipeline
from src.utils import setup_logging


def example_basic_usage():
    """Example: Basic pipeline usage."""
    print("\n" + "="*60)
    print("Example 1: Basic Pipeline Usage")
    print("="*60)
    
    pipeline = GeospatialPipeline(
        source_url="gs://gcp-public-data-arco-era5/ar/1959-2022-full_37-1h-0p25deg-chunk-1.zarr-v2",
        target_bucket="my-climate-bucket",
        config_path="config.yaml"
    )
    
    # Execute pipeline
    results = pipeline.execute()
    
    print(f"Processing completed in {results['duration']:.2f} seconds")
    print(f"Output saved to: {results['output_path']}")


def example_with_custom_transformation():
    """Example: Pipeline with custom data transformation."""
    print("\n" + "="*60)
    print("Example 2: Custom Transformation")
    print("="*60)
    
    pipeline = GeospatialPipeline(
        source_url="gs://gcp-public-data-arco-era5/ar/1959-2022-full_37-1h-0p25deg-chunk-1.zarr-v2",
        target_bucket="my-climate-bucket",
        config_path="config.yaml"
    )
    
    # Define custom transformation
    def compute_monthly_climatology(ds: xr.Dataset) -> xr.Dataset:
        """Calculate monthly climatological means."""
        monthly = ds.groupby('time.month').mean('time')
        return monthly
    
    # Add to pipeline
    pipeline.add_transformation(compute_monthly_climatology)
    
    # Execute
    results = pipeline.execute()
    print(f"Processed with custom transformation: {results['output_path']}")


def example_process_subset():
    """Example: Process only a spatial/temporal subset."""
    print("\n" + "="*60)
    print("Example 3: Process Data Subset")
    print("="*60)
    
    # Configure subset in config
    import yaml
    with open('config.yaml', 'r') as f:
        config = yaml.safe_load(f)
    
    # Update config for subset
    config['source']['time_range'] = {
        'start': '2020-01-01',
        'end': '2023-12-31'
    }
    config['source']['bounds'] = {
        'lat_min': 25,
        'lat_max': 50,
        'lon_min': -125,
        'lon_max': -65
    }
    config['source']['variables'] = ['temperature', 'precipitation']
    
    # Save temporary config
    with open('config_subset.yaml', 'w') as f:
        yaml.dump(config, f)
    
    pipeline = GeospatialPipeline(
        source_url="gs://gcp-public-data-arco-era5/ar/1959-2022-full_37-1h-0p25deg-chunk-1.zarr-v2",
        target_bucket="my-climate-bucket",
        config_path="config_subset.yaml"
    )
    
    results = pipeline.execute()
    print(f"Processed subset: {results['records_processed']} timesteps")


def example_read_processed_data():
    """Example: Read and analyze processed data."""
    print("\n" + "="*60)
    print("Example 4: Read Processed Data")
    print("="*60)
    
    # Open processed Zarr store
    ds = xr.open_zarr(
        "gs://my-climate-bucket/processed/climate-data",
        storage_options={'project': 'my-gcp-project'}
    )
    
    print(f"Dataset dimensions: {dict(ds.dims)}")
    print(f"Variables: {list(ds.data_vars)}")
    
    # Compute statistics
    if 'temperature' in ds.data_vars:
        mean_temp = float(ds['temperature'].mean())
        print(f"Mean temperature: {mean_temp:.2f}")


def example_multiple_sources():
    """Example: Process multiple data sources sequentially."""
    print("\n" + "="*60)
    print("Example 5: Multiple Data Sources")
    print("="*60)
    
    sources = [
        "gs://noaa-data/sst/2020.zarr",
        "gs://noaa-data/sst/2021.zarr",
        "gs://noaa-data/sst/2022.zarr",
    ]
    
    for i, source in enumerate(sources):
        print(f"\nProcessing source {i+1}/{len(sources)}: {source}")
        
        pipeline = GeospatialPipeline(
            source_url=source,
            target_bucket="my-climate-bucket",
            config_path="config.yaml"
        )
        
        # Modify output path to avoid overwriting
        year = source.split('/')[-1].replace('.zarr', '')
        pipeline.config['storage']['output_path'] = f"processed/sst-{year}"
        
        results = pipeline.execute()
        print(f"  → Saved to: {results['output_path']}")


def example_with_error_handling():
    """Example: Proper error handling."""
    print("\n" + "="*60)
    print("Example 6: Error Handling")
    print("="*60)
    
    try:
        pipeline = GeospatialPipeline(
            source_url="gs://invalid-bucket/data.zarr",
            target_bucket="my-climate-bucket",
            config_path="config.yaml"
        )
        
        results = pipeline.execute()
        
    except FileNotFoundError as e:
        print(f"Data source not found: {e}")
    except PermissionError as e:
        print(f"Permission denied: {e}")
    except Exception as e:
        print(f"Pipeline error: {e}")
        # Could implement retry logic, notifications, etc.


def example_performance_optimization():
    """Example: Optimize for large datasets."""
    print("\n" + "="*60)
    print("Example 7: Performance Optimization")
    print("="*60)
    
    import yaml
    
    # Load and optimize config
    with open('config.yaml', 'r') as f:
        config = yaml.safe_load(f)
    
    # Optimize Dask settings for large dataset
    config['dask']['n_workers'] = 8
    config['dask']['memory_limit'] = '8GB'
    config['dask']['threads_per_worker'] = 4
    
    # Optimize chunking
    config['processing']['chunk_size'] = {
        'time': 100,
        'lat': 360,
        'lon': 720
    }
    
    # Use high compression
    config['processing']['compression'] = 'zstd'
    config['processing']['compression_level'] = 9
    
    # Save optimized config
    with open('config_optimized.yaml', 'w') as f:
        yaml.dump(config, f)
    
    pipeline = GeospatialPipeline(
        source_url="gs://large-dataset/climate.zarr",
        target_bucket="my-climate-bucket",
        config_path="config_optimized.yaml"
    )
    
    # Execute with performance monitoring
    from src.utils import estimate_processing_time
    
    estimate = estimate_processing_time(data_size_gb=500, workers=8)
    print(f"Estimated processing time: {estimate['estimated_hours']:.1f} hours")
    
    results = pipeline.execute(use_dask=True)
    print(f"Actual time: {results['duration']/3600:.2f} hours")


def main():
    """Run all examples."""
    # Setup logging
    setup_logging({
        'level': 'INFO',
        'format': 'text'
    })
    
    print("Cloud-Native Geospatial Pipeline - Examples")
    print("=" * 60)
    print("Note: These examples require valid GCP credentials and data sources")
    print("=" * 60)
    
    # Uncomment examples to run them
    # example_basic_usage()
    # example_with_custom_transformation()
    # example_process_subset()
    # example_read_processed_data()
    # example_multiple_sources()
    # example_with_error_handling()
    # example_performance_optimization()
    
    print("\n" + "="*60)
    print("Examples completed!")
    print("="*60)


if __name__ == "__main__":
    main()
