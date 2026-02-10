"""
Test suite for GeospatialPipeline
"""

import pytest
import numpy as np
import xarray as xr
from datetime import datetime
from pathlib import Path
import tempfile

from src.pipeline import GeospatialPipeline
from src.ingest import DataIngestion
from src.transform import DataTransformer
from src.storage import CloudStorage


@pytest.fixture
def sample_dataset():
    """Create a sample xarray Dataset for testing."""
    np.random.seed(42)
    
    times = np.arange(100)
    lats = np.linspace(-90, 90, 180)
    lons = np.linspace(-180, 180, 360)
    
    data = np.random.randn(100, 180, 360)
    
    ds = xr.Dataset(
        {
            'temperature': (['time', 'lat', 'lon'], data),
            'precipitation': (['time', 'lat', 'lon'], data * 0.5),
        },
        coords={
            'time': times,
            'lat': lats,
            'lon': lons,
        }
    )
    
    return ds


@pytest.fixture
def test_config():
    """Create test configuration."""
    return {
        'source': {
            'url': 'test://data',
            'format': 'zarr'
        },
        'storage': {
            'gcs_project': 'test-project',
            'gcs_bucket': 'test-bucket',
            'output_path': 'test/output'
        },
        'processing': {
            'chunk_size': {'time': 10, 'lat': 90, 'lon': 180},
            'compression': 'zstd',
            'compression_level': 3,
            'transformations': ['compute_anomalies']
        },
        'dask': {
            'n_workers': 2,
            'threads_per_worker': 1,
            'memory_limit': '2GB'
        },
        'logging': {
            'level': 'WARNING',
            'format': 'text'
        }
    }


class TestDataTransformer:
    """Test data transformation functions."""
    
    def test_compute_anomalies(self, sample_dataset, test_config):
        """Test anomaly calculation."""
        transformer = DataTransformer(test_config)
        result = transformer.compute_anomalies(sample_dataset)
        
        # Check that anomaly variables were created
        assert 'temperature_anomaly' in result.data_vars
        assert 'precipitation_anomaly' in result.data_vars
        
        # Check that anomalies have correct shape
        assert result['temperature_anomaly'].shape == sample_dataset['temperature'].shape
    
    def test_spatial_aggregation(self, sample_dataset, test_config):
        """Test spatial aggregation."""
        transformer = DataTransformer(test_config)
        result = transformer.spatial_aggregation(sample_dataset, method='mean')
        
        # Check that aggregated variables were created
        assert 'temperature_spatial_mean' in result.data_vars
        
        # Check that spatial dimensions were reduced
        assert 'lat' not in result['temperature_spatial_mean'].dims
        assert 'lon' not in result['temperature_spatial_mean'].dims
    
    def test_temporal_resampling(self, sample_dataset, test_config):
        """Test temporal resampling."""
        transformer = DataTransformer(test_config)
        
        # Convert time to datetime for resampling
        sample_dataset['time'] = xr.cftime_range(
            start='2000-01-01',
            periods=100,
            freq='D'
        )
        
        result = transformer.temporal_resampling(
            sample_dataset, 
            frequency='1W',
            method='mean'
        )
        
        # Check that time dimension was resampled
        assert len(result.time) < len(sample_dataset.time)
    
    def test_normalize_coordinates(self, test_config):
        """Test coordinate normalization."""
        # Create dataset with non-standard coordinate names
        ds = xr.Dataset(
            {
                'temp': (['time', 'latitude', 'longitude'], np.random.randn(10, 5, 5))
            },
            coords={
                'time': np.arange(10),
                'latitude': np.linspace(-90, 90, 5),
                'longitude': np.linspace(0, 360, 5)
            }
        )
        
        transformer = DataTransformer(test_config)
        result = transformer.normalize_coordinates(ds)
        
        # Check coordinate renaming
        assert 'lat' in result.coords
        assert 'lon' in result.coords
        assert 'latitude' not in result.coords
        assert 'longitude' not in result.coords
        
        # Check longitude normalization
        assert result.lon.min() >= -180
        assert result.lon.max() <= 180
    
    def test_remove_invalid_data(self, sample_dataset, test_config):
        """Test invalid data removal."""
        # Add some invalid values
        ds = sample_dataset.copy()
        ds['temperature'].values[0, 0, 0] = np.nan
        ds['temperature'].values[1, 1, 1] = np.inf
        
        transformer = DataTransformer(test_config)
        result = transformer.remove_invalid_data(ds)
        
        # Check that invalid values were masked
        assert np.isnan(result['temperature'].values[0, 0, 0])


class TestDataIngestion:
    """Test data ingestion functionality."""
    
    def test_detect_format(self, test_config):
        """Test format detection from URL."""
        ingestion = DataIngestion(test_config)
        
        assert ingestion._detect_format('data.zarr') == 'zarr'
        assert ingestion._detect_format('data.nc') == 'netcdf'
        assert ingestion._detect_format('data.grib') == 'grib'
    
    def test_apply_filters_variables(self, sample_dataset, test_config):
        """Test variable filtering."""
        ingestion = DataIngestion(test_config)
        
        result = ingestion._apply_filters(
            sample_dataset,
            variables=['temperature'],
            time_range=None,
            bounds=None
        )
        
        # Only temperature should remain
        assert 'temperature' in result.data_vars
        assert 'precipitation' not in result.data_vars
    
    def test_apply_filters_spatial(self, sample_dataset, test_config):
        """Test spatial filtering."""
        ingestion = DataIngestion(test_config)
        
        bounds = {
            'lat_min': -45,
            'lat_max': 45,
            'lon_min': -90,
            'lon_max': 90
        }
        
        result = ingestion._apply_filters(
            sample_dataset,
            variables=None,
            time_range=None,
            bounds=bounds
        )
        
        # Check that spatial bounds were applied
        assert result.lat.min() >= -45
        assert result.lat.max() <= 45
        assert result.lon.min() >= -90
        assert result.lon.max() <= 90
    
    def test_validate_data_quality(self, sample_dataset, test_config):
        """Test data quality validation."""
        ingestion = DataIngestion(test_config)
        
        # Add valid_min and valid_max attributes
        sample_dataset['temperature'].attrs['valid_min'] = -100
        sample_dataset['temperature'].attrs['valid_max'] = 100
        
        results = ingestion.validate_data_quality(sample_dataset)
        
        assert 'valid' in results
        assert 'statistics' in results
        assert 'temperature' in results['statistics']


class TestUtils:
    """Test utility functions."""
    
    def test_validate_config_valid(self, test_config):
        """Test config validation with valid config."""
        from src.utils import validate_config
        
        # Should not raise exception
        validate_config(test_config)
    
    def test_validate_config_missing_section(self):
        """Test config validation with missing section."""
        from src.utils import validate_config
        
        invalid_config = {
            'source': {},
            'storage': {}
            # Missing 'processing'
        }
        
        with pytest.raises(ValueError, match="Missing required config section"):
            validate_config(invalid_config)
    
    def test_format_bytes(self):
        """Test byte formatting."""
        from src.utils import format_bytes
        
        assert format_bytes(1024) == "1.00 KB"
        assert format_bytes(1024 * 1024) == "1.00 MB"
        assert format_bytes(1024 * 1024 * 1024) == "1.00 GB"
    
    def test_parse_gcs_path(self):
        """Test GCS path parsing."""
        from src.utils import parse_gcs_path
        
        bucket, prefix = parse_gcs_path('gs://my-bucket/path/to/file')
        
        assert bucket == 'my-bucket'
        assert prefix == 'path/to/file'
    
    def test_estimate_processing_time(self):
        """Test processing time estimation."""
        from src.utils import estimate_processing_time
        
        estimate = estimate_processing_time(data_size_gb=10, workers=4)
        
        assert 'estimated_seconds' in estimate
        assert 'estimated_minutes' in estimate
        assert estimate['workers'] == 4
        assert estimate['data_size_gb'] == 10
    
    def test_calculate_optimal_chunks(self):
        """Test chunk size calculation."""
        from src.utils import calculate_optimal_chunks
        
        chunks = calculate_optimal_chunks(
            data_shape=(365, 180, 360),
            target_chunk_mb=128
        )
        
        assert 'time' in chunks
        assert 'lat' in chunks
        assert 'lon' in chunks
        assert all(v > 0 for v in chunks.values())


@pytest.mark.integration
class TestPipelineIntegration:
    """Integration tests for the full pipeline."""
    
    def test_pipeline_initialization(self, test_config, tmp_path):
        """Test pipeline initialization."""
        config_path = tmp_path / "config.yaml"
        
        import yaml
        with open(config_path, 'w') as f:
            yaml.dump(test_config, f)
        
        # This would require mocking GCS
        # pipeline = GeospatialPipeline(
        #     source_url="gs://test-bucket/data",
        #     target_bucket="test-output",
        #     config_path=str(config_path)
        # )
        # 
        # assert pipeline.config is not None
        # assert pipeline.target_bucket == "test-output"


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
