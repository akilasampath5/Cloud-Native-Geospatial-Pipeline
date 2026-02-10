"""
Main pipeline orchestration for cloud-native geospatial data processing.

This module coordinates data ingestion, transformation, and storage operations
for large-scale climate datasets on Google Cloud Platform.
"""

import logging
import time
from pathlib import Path
from typing import Optional, Dict, Any, List, Callable

import yaml
import xarray as xr
import dask
from dask.distributed import Client, LocalCluster
from google.cloud import storage

from .ingest import DataIngestion
from .transform import DataTransformer
from .storage import CloudStorage
from .utils import setup_logging, measure_performance, validate_config


logger = logging.getLogger(__name__)


class GeospatialPipeline:
    """
    Main pipeline class for processing geospatial climate data.
    
    Orchestrates the complete workflow from data ingestion through processing
    to cloud storage, with support for parallel execution and monitoring.
    
    Example:
        >>> pipeline = GeospatialPipeline(
        ...     source_url="gs://public-data/climate.zarr",
        ...     target_bucket="my-bucket",
        ...     config_path="config.yaml"
        ... )
        >>> pipeline.execute()
    """
    
    def __init__(
        self,
        source_url: str,
        target_bucket: str,
        config_path: str = "config.yaml",
        credentials_path: Optional[str] = None
    ):
        """
        Initialize the geospatial pipeline.
        
        Args:
            source_url: URL to source data (GCS, HTTP, or local path)
            target_bucket: GCS bucket name for output
            config_path: Path to YAML configuration file
            credentials_path: Path to GCP service account credentials
        """
        self.source_url = source_url
        self.target_bucket = target_bucket
        self.config_path = config_path
        self.credentials_path = credentials_path
        
        # Load configuration
        self.config = self._load_config()
        validate_config(self.config)
        
        # Setup logging
        setup_logging(self.config.get('logging', {}))
        
        # Initialize components
        self.ingestion = DataIngestion(self.config)
        self.transformer = DataTransformer(self.config)
        self.storage = CloudStorage(
            bucket_name=target_bucket,
            credentials_path=credentials_path,
            config=self.config
        )
        
        # Dask client for parallel processing
        self.dask_client: Optional[Client] = None
        
        # Transformation functions
        self.custom_transforms: List[Callable] = []
        
        # Pipeline metadata
        self.metadata = {
            'start_time': None,
            'end_time': None,
            'records_processed': 0,
            'status': 'initialized'
        }
        
        logger.info(f"Pipeline initialized - Source: {source_url}, Target: {target_bucket}")
    
    def _load_config(self) -> Dict[str, Any]:
        """Load configuration from YAML file."""
        try:
            with open(self.config_path, 'r') as f:
                config = yaml.safe_load(f)
            logger.info(f"Configuration loaded from {self.config_path}")
            return config
        except Exception as e:
            logger.error(f"Failed to load configuration: {e}")
            raise
    
    def setup_dask(self, distributed: bool = False) -> None:
        """
        Initialize Dask client for parallel processing.
        
        Args:
            distributed: If True, use distributed scheduler. Otherwise use local.
        """
        dask_config = self.config.get('dask', {})
        
        try:
            if distributed and dask_config.get('distributed', {}).get('address'):
                # Connect to existing distributed cluster
                address = dask_config['distributed']['address']
                self.dask_client = Client(address)
                logger.info(f"Connected to distributed Dask cluster at {address}")
            else:
                # Create local cluster
                cluster = LocalCluster(
                    n_workers=dask_config.get('n_workers', 4),
                    threads_per_worker=dask_config.get('threads_per_worker', 2),
                    memory_limit=dask_config.get('memory_limit', '4GB')
                )
                self.dask_client = Client(cluster)
                logger.info(f"Local Dask cluster created: {self.dask_client.dashboard_link}")
        
        except Exception as e:
            logger.error(f"Failed to setup Dask: {e}")
            raise
    
    def add_transformation(self, transform_func: Callable) -> None:
        """
        Add a custom transformation function to the pipeline.
        
        Args:
            transform_func: Function that takes xarray.Dataset and returns xarray.Dataset
        """
        self.custom_transforms.append(transform_func)
        logger.info(f"Added custom transformation: {transform_func.__name__}")
    
    @measure_performance
    def ingest_data(self) -> xr.Dataset:
        """
        Ingest data from source URL.
        
        Returns:
            xarray.Dataset containing ingested data
        """
        logger.info(f"Starting data ingestion from {self.source_url}")
        
        try:
            dataset = self.ingestion.load_data(
                source_url=self.source_url,
                variables=self.config.get('source', {}).get('variables'),
                time_range=self.config.get('source', {}).get('time_range'),
                bounds=self.config.get('source', {}).get('bounds')
            )
            
            logger.info(f"Data ingested successfully - Shape: {dataset.dims}")
            return dataset
        
        except Exception as e:
            logger.error(f"Data ingestion failed: {e}")
            raise
    
    @measure_performance
    def process_data(self, dataset: xr.Dataset) -> xr.Dataset:
        """
        Apply transformations to the dataset.
        
        Args:
            dataset: Input xarray.Dataset
            
        Returns:
            Transformed xarray.Dataset
        """
        logger.info("Starting data processing")
        
        try:
            # Apply built-in transformations
            processed = self.transformer.transform(dataset)
            
            # Apply custom transformations
            for transform_func in self.custom_transforms:
                logger.info(f"Applying custom transformation: {transform_func.__name__}")
                processed = transform_func(processed)
            
            logger.info("Data processing completed")
            return processed
        
        except Exception as e:
            logger.error(f"Data processing failed: {e}")
            raise
    
    @measure_performance
    def save_data(self, dataset: xr.Dataset) -> str:
        """
        Save processed data to Google Cloud Storage.
        
        Args:
            dataset: Processed xarray.Dataset
            
        Returns:
            GCS path where data was saved
        """
        logger.info("Starting data save to GCS")
        
        try:
            output_path = self.storage.save_to_zarr(
                dataset=dataset,
                path=self.config.get('storage', {}).get('output_path', 'processed/data')
            )
            
            logger.info(f"Data saved successfully to {output_path}")
            return output_path
        
        except Exception as e:
            logger.error(f"Data save failed: {e}")
            raise
    
    def execute(self, use_dask: bool = True) -> Dict[str, Any]:
        """
        Execute the complete pipeline workflow.
        
        Args:
            use_dask: Whether to use Dask for parallel processing
            
        Returns:
            Dictionary containing pipeline execution metadata
        """
        self.metadata['start_time'] = time.time()
        self.metadata['status'] = 'running'
        
        try:
            logger.info("="*60)
            logger.info("Starting Geospatial Pipeline Execution")
            logger.info("="*60)
            
            # Setup Dask if requested
            if use_dask:
                self.setup_dask()
            
            # Execute pipeline stages
            dataset = self.ingest_data()
            processed = self.process_data(dataset)
            output_path = self.save_data(processed)
            
            # Update metadata
            self.metadata['end_time'] = time.time()
            self.metadata['duration'] = self.metadata['end_time'] - self.metadata['start_time']
            self.metadata['output_path'] = output_path
            self.metadata['status'] = 'completed'
            self.metadata['records_processed'] = processed.dims.get('time', 0)
            
            logger.info("="*60)
            logger.info("Pipeline Execution Completed Successfully")
            logger.info(f"Duration: {self.metadata['duration']:.2f} seconds")
            logger.info(f"Output: {output_path}")
            logger.info("="*60)
            
            return self.metadata
        
        except Exception as e:
            self.metadata['status'] = 'failed'
            self.metadata['error'] = str(e)
            logger.error(f"Pipeline execution failed: {e}")
            raise
        
        finally:
            # Cleanup Dask client
            if self.dask_client:
                self.dask_client.close()
    
    def get_status(self) -> Dict[str, Any]:
        """
        Get current pipeline status and metadata.
        
        Returns:
            Dictionary containing pipeline status information
        """
        return self.metadata
    
    def validate_output(self, output_path: str) -> bool:
        """
        Validate that output data was saved correctly.
        
        Args:
            output_path: GCS path to validate
            
        Returns:
            True if validation passes
        """
        try:
            # Attempt to open saved data
            ds = xr.open_zarr(
                f"gs://{self.target_bucket}/{output_path}",
                storage_options={'project': self.config.get('storage', {}).get('gcs_project')}
            )
            
            # Basic validation checks
            assert len(ds.dims) > 0, "Dataset has no dimensions"
            assert len(ds.data_vars) > 0, "Dataset has no variables"
            
            logger.info("Output validation passed")
            return True
        
        except Exception as e:
            logger.error(f"Output validation failed: {e}")
            return False


if __name__ == "__main__":
    # Example usage
    pipeline = GeospatialPipeline(
        source_url="gs://gcp-public-data-arco-era5/ar/1959-2022-full_37-1h-0p25deg-chunk-1.zarr-v2",
        target_bucket="your-climate-bucket",
        config_path="config.yaml"
    )
    
    # Add custom transformation
    def compute_monthly_mean(ds):
        return ds.resample(time='1M').mean()
    
    pipeline.add_transformation(compute_monthly_mean)
    
    # Execute pipeline
    results = pipeline.execute()
    print(f"Pipeline completed in {results['duration']:.2f} seconds")
