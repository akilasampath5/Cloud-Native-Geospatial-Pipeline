"""
Data transformation module for climate data processing.

Provides common transformations for climate and geospatial data including
anomaly calculations, spatial/temporal aggregations, and resampling.
"""

import logging
from typing import Dict, Any, Optional
import numpy as np
import xarray as xr

logger = logging.getLogger(__name__)


class DataTransformer:
    """
    Handles data transformations on xarray Datasets.
    
    Provides methods for:
    - Computing climatologies and anomalies
    - Spatial and temporal aggregations
    - Resampling and interpolation
    - Unit conversions
    """
    
    def __init__(self, config: Dict[str, Any]):
        """
        Initialize transformer with configuration.
        
        Args:
            config: Configuration dictionary
        """
        self.config = config
        self.processing_config = config.get('processing', {})
        self.transformations = self.processing_config.get('transformations', [])
    
    def transform(self, dataset: xr.Dataset) -> xr.Dataset:
        """
        Apply configured transformations to dataset.
        
        Args:
            dataset: Input xarray.Dataset
            
        Returns:
            Transformed xarray.Dataset
        """
        logger.info("Starting data transformations")
        
        result = dataset.copy()
        
        # Apply each configured transformation
        for transform_name in self.transformations:
            if hasattr(self, transform_name):
                logger.info(f"Applying transformation: {transform_name}")
                transform_func = getattr(self, transform_name)
                result = transform_func(result)
            else:
                logger.warning(f"Unknown transformation: {transform_name}")
        
        # Apply quality checks if configured
        if self.processing_config.get('quality_checks', {}).get('remove_nan'):
            result = self.remove_invalid_data(result)
        
        return result
    
    def compute_anomalies(self, dataset: xr.Dataset) -> xr.Dataset:
        """
        Calculate anomalies from climatological mean.
        
        Computes monthly climatology and subtracts from original values
        to get anomalies.
        
        Args:
            dataset: Input dataset with time dimension
            
        Returns:
            Dataset with anomaly values
        """
        logger.info("Computing climatological anomalies")
        
        if 'time' not in dataset.dims:
            logger.warning("No time dimension found, skipping anomaly calculation")
            return dataset
        
        result = dataset.copy()
        
        # Calculate climatology for each variable
        for var in dataset.data_vars:
            # Monthly climatology
            climatology = dataset[var].groupby('time.month').mean('time')
            
            # Subtract climatology to get anomalies
            anomalies = dataset[var].groupby('time.month') - climatology
            
            # Store anomalies
            result[f"{var}_anomaly"] = anomalies
            result[f"{var}_anomaly"].attrs.update({
                'long_name': f'{var} anomaly from climatological mean',
                'units': dataset[var].attrs.get('units', 'unknown')
            })
        
        logger.info("Anomaly calculation completed")
        return result
    
    def spatial_aggregation(self, dataset: xr.Dataset, method: str = 'mean') -> xr.Dataset:
        """
        Aggregate data spatially.
        
        Args:
            dataset: Input dataset
            method: Aggregation method ('mean', 'sum', 'max', 'min')
            
        Returns:
            Spatially aggregated dataset
        """
        logger.info(f"Applying spatial aggregation: {method}")
        
        result = dataset.copy()
        
        # Check if spatial dimensions exist
        spatial_dims = [dim for dim in ['lat', 'lon', 'latitude', 'longitude'] 
                       if dim in dataset.dims]
        
        if not spatial_dims:
            logger.warning("No spatial dimensions found")
            return dataset
        
        # Apply aggregation
        for var in dataset.data_vars:
            if method == 'mean':
                aggregated = dataset[var].mean(dim=spatial_dims)
            elif method == 'sum':
                aggregated = dataset[var].sum(dim=spatial_dims)
            elif method == 'max':
                aggregated = dataset[var].max(dim=spatial_dims)
            elif method == 'min':
                aggregated = dataset[var].min(dim=spatial_dims)
            else:
                logger.warning(f"Unknown aggregation method: {method}")
                continue
            
            result[f"{var}_spatial_{method}"] = aggregated
            result[f"{var}_spatial_{method}"].attrs.update({
                'long_name': f'{var} spatial {method}',
                'aggregation_dims': ', '.join(spatial_dims)
            })
        
        return result
    
    def temporal_resampling(
        self, 
        dataset: xr.Dataset, 
        frequency: str = '1M',
        method: str = 'mean'
    ) -> xr.Dataset:
        """
        Resample data temporally.
        
        Args:
            dataset: Input dataset with time dimension
            frequency: Target frequency ('1D', '1W', '1M', '1Y', etc.)
            method: Resampling method ('mean', 'sum', 'max', 'min')
            
        Returns:
            Temporally resampled dataset
        """
        logger.info(f"Resampling to {frequency} using {method}")
        
        if 'time' not in dataset.dims:
            logger.warning("No time dimension found")
            return dataset
        
        # Create resampler
        resampler = dataset.resample(time=frequency)
        
        # Apply method
        if method == 'mean':
            result = resampler.mean()
        elif method == 'sum':
            result = resampler.sum()
        elif method == 'max':
            result = resampler.max()
        elif method == 'min':
            result = resampler.min()
        else:
            logger.warning(f"Unknown resampling method: {method}")
            return dataset
        
        # Update attributes
        for var in result.data_vars:
            result[var].attrs.update({
                'resampling_frequency': frequency,
                'resampling_method': method
            })
        
        logger.info(f"Resampled from {len(dataset.time)} to {len(result.time)} timesteps")
        return result
    
    def compute_rolling_statistics(
        self,
        dataset: xr.Dataset,
        window: int = 30,
        statistic: str = 'mean'
    ) -> xr.Dataset:
        """
        Compute rolling statistics along time dimension.
        
        Args:
            dataset: Input dataset
            window: Window size in timesteps
            statistic: Statistic to compute ('mean', 'std', 'max', 'min')
            
        Returns:
            Dataset with rolling statistics
        """
        logger.info(f"Computing {window}-day rolling {statistic}")
        
        if 'time' not in dataset.dims:
            logger.warning("No time dimension found")
            return dataset
        
        result = dataset.copy()
        
        for var in dataset.data_vars:
            roller = dataset[var].rolling(time=window, center=True)
            
            if statistic == 'mean':
                rolled = roller.mean()
            elif statistic == 'std':
                rolled = roller.std()
            elif statistic == 'max':
                rolled = roller.max()
            elif statistic == 'min':
                rolled = roller.min()
            else:
                logger.warning(f"Unknown statistic: {statistic}")
                continue
            
            result[f"{var}_rolling_{statistic}"] = rolled
            result[f"{var}_rolling_{statistic}"].attrs.update({
                'long_name': f'{window}-timestep rolling {statistic} of {var}',
                'window_size': window
            })
        
        return result
    
    def normalize_coordinates(self, dataset: xr.Dataset) -> xr.Dataset:
        """
        Normalize coordinate names and ranges.
        
        Standardizes:
        - latitude/lat to lat
        - longitude/lon to lon
        - Longitude range to [-180, 180]
        
        Args:
            dataset: Input dataset
            
        Returns:
            Dataset with normalized coordinates
        """
        logger.info("Normalizing coordinates")
        
        result = dataset.copy()
        
        # Standardize coordinate names
        coord_mapping = {}
        if 'latitude' in result.coords and 'lat' not in result.coords:
            coord_mapping['latitude'] = 'lat'
        if 'longitude' in result.coords and 'lon' not in result.coords:
            coord_mapping['longitude'] = 'lon'
        
        if coord_mapping:
            result = result.rename(coord_mapping)
            logger.info(f"Renamed coordinates: {coord_mapping}")
        
        # Normalize longitude to [-180, 180]
        if 'lon' in result.coords:
            lon_values = result.lon.values
            if lon_values.max() > 180:
                result['lon'] = ((result.lon + 180) % 360) - 180
                result = result.sortby('lon')
                logger.info("Normalized longitude to [-180, 180] range")
        
        return result
    
    def remove_invalid_data(self, dataset: xr.Dataset) -> xr.Dataset:
        """
        Remove or flag invalid data points.
        
        Args:
            dataset: Input dataset
            
        Returns:
            Cleaned dataset
        """
        logger.info("Removing invalid data")
        
        result = dataset.copy()
        
        for var in dataset.data_vars:
            # Get valid range if specified in attributes
            valid_min = result[var].attrs.get('valid_min', -np.inf)
            valid_max = result[var].attrs.get('valid_max', np.inf)
            
            # Mask invalid values
            result[var] = result[var].where(
                (result[var] >= valid_min) & (result[var] <= valid_max)
            )
            
            # Count removed values
            invalid_count = result[var].isnull().sum().compute()
            if invalid_count > 0:
                logger.info(f"Removed {invalid_count} invalid values from {var}")
        
        return result
    
    def rechunk_for_cloud(self, dataset: xr.Dataset) -> xr.Dataset:
        """
        Rechunk dataset for optimal cloud storage performance.
        
        Uses configuration to determine optimal chunk sizes.
        
        Args:
            dataset: Input dataset
            
        Returns:
            Rechunked dataset
        """
        chunk_config = self.processing_config.get('chunk_size', {})
        
        if not chunk_config:
            logger.info("No chunking configuration found, using defaults")
            return dataset
        
        logger.info(f"Rechunking dataset with: {chunk_config}")
        
        # Build chunk dictionary for available dimensions
        chunks = {}
        for dim, size in chunk_config.items():
            if dim in dataset.dims:
                chunks[dim] = size
        
        if not chunks:
            logger.warning("None of configured chunk dimensions found in dataset")
            return dataset
        
        # Rechunk
        result = dataset.chunk(chunks)
        
        logger.info(f"Rechunked to: {result.chunks}")
        return result
    
    def add_metadata(self, dataset: xr.Dataset) -> xr.Dataset:
        """
        Add or update metadata attributes.
        
        Args:
            dataset: Input dataset
            
        Returns:
            Dataset with updated metadata
        """
        zarr_config = self.config.get('zarr', {})
        attrs = zarr_config.get('attrs', {})
        
        if attrs:
            dataset.attrs.update(attrs)
            logger.info(f"Added metadata attributes: {list(attrs.keys())}")
        
        return dataset
