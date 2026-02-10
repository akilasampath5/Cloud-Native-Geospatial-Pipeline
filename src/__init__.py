"""
Cloud-Native Geospatial Pipeline

A scalable data pipeline for processing terabyte-scale climate datasets
on Google Cloud Platform using Dask, Xarray, and Zarr.
"""

__version__ = "1.0.0"
__author__ = "Akila Sampath"
__email__ = "asampath@umbc.edu"

from .pipeline import GeospatialPipeline
from .ingest import DataIngestion
from .transform import DataTransformer
from .storage import CloudStorage
from .utils import setup_logging, measure_performance

__all__ = [
    'GeospatialPipeline',
    'DataIngestion',
    'DataTransformer',
    'CloudStorage',
    'setup_logging',
    'measure_performance',
]
