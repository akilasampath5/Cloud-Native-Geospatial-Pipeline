"""
Data ingestion module for loading climate data from various sources.

Supports loading from Google Cloud Storage, HTTP endpoints, and local files.
Handles NetCDF, Zarr, and GRIB formats.
"""

import logging
from typing import Optional, Dict, Any, List, Tuple
from datetime import datetime

import xarray as xr
import fsspec
from google.cloud import storage

logger = logging.getLogger(__name__)


class DataIngestion:
    """
    Handles data ingestion from multiple sources and formats.
    
    Supports:
    - Google Cloud Storage (gs://)
    - HTTP/HTTPS endpoints
    - Local filesystem
    - NetCDF, Zarr, and GRIB formats
    """
    
    def __init__(self, config: Dict[str, Any]):
        """
        Initialize data ingestion.
        
        Args:
            config: Configuration dictionary
        """
        self.config = config
        self.source_config = config.get('source', {})
        self.storage_config = config.get('storage', {})
        
    def load_data(
        self,
        source_url: str,
        variables: Optional[List[str]] = None,
        time_range: Optional[Dict[str, str]] = None,
        bounds: Optional[Dict[str, float]] = None,
        chunks: Optional[Dict[str, int]] = None
    ) -> xr.Dataset:
        """
        Load data from source URL with optional filtering.
        
        Args:
            source_url: Path or URL to data source
            variables: List of variables to load (None = all)
            time_range: Dict with 'start' and 'end' dates
            bounds: Spatial bounds dict with lat/lon min/max
            chunks: Chunk sizes for Dask arrays
            
        Returns:
            xarray.Dataset containing loaded data
        """
        logger.info(f"Loading data from: {source_url}")
        
        # Determine data format
        data_format = self._detect_format(source_url)
        logger.info(f"Detected format: {data_format}")
        
        # Load based on format
        if data_format == 'zarr':
            dataset = self._load_zarr(source_url, chunks)
        elif data_format == 'netcdf':
            dataset = self._load_netcdf(source_url, chunks)
        elif data_format == 'grib':
            dataset = self._load_grib(source_url)
        else:
            raise ValueError(f"Unsupported data format: {data_format}")
        
        # Apply filters
        dataset = self._apply_filters(dataset, variables, time_range, bounds)
        
        logger.info(f"Loaded dataset with dimensions: {dict(dataset.dims)}")
        logger.info(f"Variables: {list(dataset.data_vars)}")
        
        return dataset
    
    def _detect_format(self, source_url: str) -> str:
        """Detect data format from URL/path."""
        url_lower = source_url.lower()
        
        if '.zarr' in url_lower or url_lower.endswith('/'):
            return 'zarr'
        elif '.nc' in url_lower or '.nc4' in url_lower:
            return 'netcdf'
        elif '.grib' in url_lower or '.grb' in url_lower:
            return 'grib'
        else:
            # Default to format from config
            return self.source_config.get('format', 'netcdf')
    
    def _load_zarr(self, source_url: str, chunks: Optional[Dict] = None) -> xr.Dataset:
        """
        Load Zarr format data.
        
        Args:
            source_url: GCS path or URL to Zarr store
            chunks: Chunk sizes for Dask
            
        Returns:
            xarray.Dataset
        """
        try:
            # Setup storage options for GCS
            storage_options = {}
            if source_url.startswith('gs://'):
                project = self.storage_config.get('gcs_project')
                if project:
                    storage_options['project'] = project
            
            # Load with xarray
            dataset = xr.open_zarr(
                source_url,
                chunks=chunks or 'auto',
                storage_options=storage_options,
                consolidated=True
            )
            
            logger.info(f"Loaded Zarr dataset from {source_url}")
            return dataset
        
        except Exception as e:
            logger.error(f"Failed to load Zarr data: {e}")
            raise
    
    def _load_netcdf(self, source_url: str, chunks: Optional[Dict] = None) -> xr.Dataset:
        """
        Load NetCDF format data.
        
        Args:
            source_url: Path or URL to NetCDF file
            chunks: Chunk sizes for Dask
            
        Returns:
            xarray.Dataset
        """
        try:
            # Use fsspec for flexible file access
            if source_url.startswith(('http://', 'https://', 'gs://')):
                # Remote file
                with fsspec.open(source_url, 'rb') as f:
                    dataset = xr.open_dataset(
                        f,
                        chunks=chunks or 'auto',
                        engine='h5netcdf'
                    )
            else:
                # Local file
                dataset = xr.open_dataset(
                    source_url,
                    chunks=chunks or 'auto'
                )
            
            logger.info(f"Loaded NetCDF dataset from {source_url}")
            return dataset
        
        except Exception as e:
            logger.error(f"Failed to load NetCDF data: {e}")
            raise
    
    def _load_grib(self, source_url: str) -> xr.Dataset:
        """
        Load GRIB format data.
        
        Args:
            source_url: Path or URL to GRIB file
            
        Returns:
            xarray.Dataset
        """
        try:
            dataset = xr.open_dataset(
                source_url,
                engine='cfgrib',
                backend_kwargs={'indexpath': ''}
            )
            
            logger.info(f"Loaded GRIB dataset from {source_url}")
            return dataset
        
        except Exception as e:
            logger.error(f"Failed to load GRIB data: {e}")
            raise
    
    def _apply_filters(
        self,
        dataset: xr.Dataset,
        variables: Optional[List[str]],
        time_range: Optional[Dict[str, str]],
        bounds: Optional[Dict[str, float]]
    ) -> xr.Dataset:
        """
        Apply variable, temporal, and spatial filters to dataset.
        
        Args:
            dataset: Input dataset
            variables: Variables to keep
            time_range: Temporal bounds
            bounds: Spatial bounds
            
        Returns:
            Filtered dataset
        """
        # Filter variables
        if variables:
            available_vars = list(dataset.data_vars)
            valid_vars = [v for v in variables if v in available_vars]
            
            if not valid_vars:
                logger.warning(f"None of requested variables {variables} found in dataset")
            else:
                dataset = dataset[valid_vars]
                logger.info(f"Filtered to variables: {valid_vars}")
        
        # Filter time range
        if time_range and 'time' in dataset.dims:
            start = time_range.get('start')
            end = time_range.get('end')
            
            if start or end:
                dataset = dataset.sel(time=slice(start, end))
                logger.info(f"Filtered time range: {start} to {end}")
        
        # Filter spatial bounds
        if bounds:
            if 'lat' in dataset.dims and 'latitude' in bounds:
                dataset = dataset.sel(
                    lat=slice(bounds.get('lat_min'), bounds.get('lat_max'))
                )
            
            if 'lon' in dataset.dims and 'longitude' in bounds:
                dataset = dataset.sel(
                    lon=slice(bounds.get('lon_min'), bounds.get('lon_max'))
                )
            
            logger.info(f"Applied spatial bounds: {bounds}")
        
        return dataset
    
    def list_available_files(self, bucket_name: str, prefix: str = "") -> List[str]:
        """
        List available files in a GCS bucket.
        
        Args:
            bucket_name: GCS bucket name
            prefix: Optional prefix to filter files
            
        Returns:
            List of file paths
        """
        try:
            client = storage.Client()
            bucket = client.bucket(bucket_name)
            blobs = bucket.list_blobs(prefix=prefix)
            
            files = [blob.name for blob in blobs]
            logger.info(f"Found {len(files)} files in gs://{bucket_name}/{prefix}")
            
            return files
        
        except Exception as e:
            logger.error(f"Failed to list files: {e}")
            return []
    
    def validate_data_quality(self, dataset: xr.Dataset) -> Dict[str, Any]:
        """
        Perform basic data quality checks.
        
        Args:
            dataset: Dataset to validate
            
        Returns:
            Dictionary with validation results
        """
        results = {
            'valid': True,
            'issues': [],
            'statistics': {}
        }
        
        # Check for missing values
        for var in dataset.data_vars:
            nan_count = dataset[var].isnull().sum().compute()
            total = dataset[var].size
            nan_pct = (nan_count / total * 100) if total > 0 else 0
            
            results['statistics'][var] = {
                'nan_count': int(nan_count),
                'nan_percentage': float(nan_pct)
            }
            
            if nan_pct > 50:
                results['valid'] = False
                results['issues'].append(
                    f"Variable {var} has {nan_pct:.1f}% missing values"
                )
        
        # Check coordinate validity
        if 'lat' in dataset.coords:
            lat_min, lat_max = float(dataset.lat.min()), float(dataset.lat.max())
            if lat_min < -90 or lat_max > 90:
                results['valid'] = False
                results['issues'].append(f"Invalid latitude range: [{lat_min}, {lat_max}]")
        
        if 'lon' in dataset.coords:
            lon_min, lon_max = float(dataset.lon.min()), float(dataset.lon.max())
            if lon_min < -180 or lon_max > 360:
                results['valid'] = False
                results['issues'].append(f"Invalid longitude range: [{lon_min}, {lon_max}]")
        
        if results['issues']:
            logger.warning(f"Data quality issues found: {results['issues']}")
        else:
            logger.info("Data quality validation passed")
        
        return results
