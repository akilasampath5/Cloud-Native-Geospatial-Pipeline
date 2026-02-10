"""
Utility functions for the geospatial pipeline.

Provides logging configuration, performance monitoring, and helper functions.
"""

import logging
import time
import sys
from pathlib import Path
from typing import Dict, Any, Callable
from functools import wraps
import json


def setup_logging(config: Dict[str, Any]) -> None:
    """
    Configure logging for the pipeline.
    
    Args:
        config: Logging configuration dictionary
    """
    level = config.get('level', 'INFO')
    format_type = config.get('format', 'text')
    
    # Configure root logger
    logger = logging.getLogger()
    logger.setLevel(getattr(logging, level))
    
    # Remove existing handlers
    for handler in logger.handlers[:]:
        logger.removeHandler(handler)
    
    # Create formatter
    if format_type == 'json':
        formatter = JSONFormatter()
    else:
        formatter = logging.Formatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )
    
    # Console handler
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setFormatter(formatter)
    logger.addHandler(console_handler)
    
    # File handler if configured
    file_config = config.get('file_logging', {})
    if file_config.get('enabled', False):
        log_path = Path(file_config.get('path', 'logs/pipeline.log'))
        log_path.parent.mkdir(parents=True, exist_ok=True)
        
        file_handler = logging.FileHandler(log_path)
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)
    
    # Google Cloud Logging if configured
    gcp_config = config.get('gcp_logging', {})
    if gcp_config.get('enabled', False):
        try:
            from google.cloud import logging as gcp_logging
            
            client = gcp_logging.Client()
            handler = client.get_default_handler()
            logger.addHandler(handler)
            
            logging.info("Google Cloud Logging enabled")
        except ImportError:
            logging.warning("google-cloud-logging not installed, skipping GCP logging")
        except Exception as e:
            logging.warning(f"Could not enable GCP logging: {e}")


class JSONFormatter(logging.Formatter):
    """Custom JSON formatter for structured logging."""
    
    def format(self, record: logging.LogRecord) -> str:
        """Format log record as JSON."""
        log_data = {
            'timestamp': self.formatTime(record),
            'level': record.levelname,
            'logger': record.name,
            'message': record.getMessage(),
            'module': record.module,
            'function': record.funcName,
            'line': record.lineno,
        }
        
        # Add exception info if present
        if record.exc_info:
            log_data['exception'] = self.formatException(record.exc_info)
        
        # Add extra fields
        if hasattr(record, 'extra'):
            log_data.update(record.extra)
        
        return json.dumps(log_data)


def measure_performance(func: Callable) -> Callable:
    """
    Decorator to measure function execution time.
    
    Args:
        func: Function to measure
        
    Returns:
        Wrapped function with timing
    """
    @wraps(func)
    def wrapper(*args, **kwargs):
        logger = logging.getLogger(func.__module__)
        
        start_time = time.time()
        logger.info(f"Starting {func.__name__}")
        
        try:
            result = func(*args, **kwargs)
            duration = time.time() - start_time
            
            logger.info(
                f"Completed {func.__name__} in {duration:.2f} seconds",
                extra={'duration': duration, 'function': func.__name__}
            )
            
            return result
        
        except Exception as e:
            duration = time.time() - start_time
            logger.error(
                f"Failed {func.__name__} after {duration:.2f} seconds: {e}",
                extra={'duration': duration, 'function': func.__name__, 'error': str(e)}
            )
            raise
    
    return wrapper


def validate_config(config: Dict[str, Any]) -> None:
    """
    Validate pipeline configuration.
    
    Args:
        config: Configuration dictionary
        
    Raises:
        ValueError: If configuration is invalid
    """
    required_sections = ['source', 'storage', 'processing']
    
    for section in required_sections:
        if section not in config:
            raise ValueError(f"Missing required config section: {section}")
    
    # Validate source config
    source = config['source']
    if 'url' not in source and 'bucket' not in source:
        raise ValueError("Source config must include 'url' or 'bucket'")
    
    # Validate storage config
    storage = config['storage']
    if 'gcs_bucket' not in storage:
        raise ValueError("Storage config must include 'gcs_bucket'")
    
    # Validate processing config
    processing = config['processing']
    valid_compressions = ['zstd', 'gzip', 'lz4', 'blosc']
    compression = processing.get('compression', 'zstd')
    if compression not in valid_compressions:
        raise ValueError(f"Invalid compression: {compression}. Must be one of {valid_compressions}")
    
    logging.info("Configuration validation passed")


def format_bytes(size_bytes: int) -> str:
    """
    Format bytes as human-readable string.
    
    Args:
        size_bytes: Size in bytes
        
    Returns:
        Formatted string (e.g., "1.5 GB")
    """
    for unit in ['B', 'KB', 'MB', 'GB', 'TB']:
        if size_bytes < 1024.0:
            return f"{size_bytes:.2f} {unit}"
        size_bytes /= 1024.0
    return f"{size_bytes:.2f} PB"


def estimate_processing_time(
    data_size_gb: float,
    workers: int = 4
) -> Dict[str, float]:
    """
    Estimate processing time based on data size.
    
    Args:
        data_size_gb: Dataset size in GB
        workers: Number of parallel workers
        
    Returns:
        Dictionary with time estimates in seconds
    """
    # Rough estimates based on benchmarks
    base_rate_gb_per_min = 3.0  # GB processed per minute per worker
    
    processing_time = (data_size_gb / (base_rate_gb_per_min * workers)) * 60
    
    return {
        'estimated_seconds': processing_time,
        'estimated_minutes': processing_time / 60,
        'estimated_hours': processing_time / 3600,
        'workers': workers,
        'data_size_gb': data_size_gb
    }


def calculate_optimal_chunks(
    data_shape: tuple,
    target_chunk_mb: int = 128,
    dtype_size: int = 4
) -> Dict[str, int]:
    """
    Calculate optimal chunk sizes for array.
    
    Args:
        data_shape: Shape of array (time, lat, lon)
        target_chunk_mb: Target chunk size in MB
        dtype_size: Size of data type in bytes (4 for float32)
        
    Returns:
        Dictionary with chunk sizes per dimension
    """
    import numpy as np
    
    # Target number of elements per chunk
    target_elements = (target_chunk_mb * 1024 * 1024) / dtype_size
    
    # Simple heuristic: distribute evenly across dimensions
    n_dims = len(data_shape)
    chunk_size = int(target_elements ** (1/n_dims))
    
    chunks = {}
    dim_names = ['time', 'lat', 'lon'][:n_dims]
    
    for i, (name, size) in enumerate(zip(dim_names, data_shape)):
        chunks[name] = min(chunk_size, size)
    
    return chunks


def get_memory_usage() -> Dict[str, float]:
    """
    Get current memory usage information.
    
    Returns:
        Dictionary with memory usage in MB
    """
    try:
        import psutil
        
        process = psutil.Process()
        memory_info = process.memory_info()
        
        return {
            'rss_mb': memory_info.rss / (1024 * 1024),
            'vms_mb': memory_info.vms / (1024 * 1024),
            'percent': process.memory_percent()
        }
    except ImportError:
        logging.warning("psutil not installed, cannot get memory usage")
        return {}


def check_gcs_credentials() -> bool:
    """
    Check if GCS credentials are properly configured.
    
    Returns:
        True if credentials are available
    """
    import os
    
    # Check for service account key file
    if os.getenv('GOOGLE_APPLICATION_CREDENTIALS'):
        creds_path = os.getenv('GOOGLE_APPLICATION_CREDENTIALS')
        if Path(creds_path).exists():
            logging.info(f"Found GCS credentials at: {creds_path}")
            return True
    
    # Check for default credentials
    try:
        from google.auth import default
        credentials, project = default()
        logging.info(f"Using default GCS credentials for project: {project}")
        return True
    except Exception:
        logging.warning("No GCS credentials found")
        return False


def parse_gcs_path(path: str) -> tuple:
    """
    Parse GCS path into bucket and prefix.
    
    Args:
        path: GCS path (e.g., "gs://bucket/path/to/file")
        
    Returns:
        Tuple of (bucket_name, object_path)
    """
    if not path.startswith('gs://'):
        raise ValueError(f"Invalid GCS path: {path}")
    
    path = path.replace('gs://', '')
    parts = path.split('/', 1)
    
    bucket = parts[0]
    prefix = parts[1] if len(parts) > 1 else ''
    
    return bucket, prefix


class ProgressTracker:
    """Track and display progress for long-running operations."""
    
    def __init__(self, total: int, description: str = "Processing"):
        """
        Initialize progress tracker.
        
        Args:
            total: Total number of items to process
            description: Description of the operation
        """
        self.total = total
        self.current = 0
        self.description = description
        self.start_time = time.time()
        
        try:
            from tqdm import tqdm
            self.pbar = tqdm(total=total, desc=description)
            self.use_tqdm = True
        except ImportError:
            self.use_tqdm = False
            logging.info(f"Starting {description}: 0/{total}")
    
    def update(self, n: int = 1) -> None:
        """Update progress by n items."""
        self.current += n
        
        if self.use_tqdm:
            self.pbar.update(n)
        else:
            percent = (self.current / self.total) * 100
            if self.current % max(1, self.total // 10) == 0:
                logging.info(f"{self.description}: {self.current}/{self.total} ({percent:.1f}%)")
    
    def close(self) -> None:
        """Close progress tracker and log summary."""
        duration = time.time() - self.start_time
        
        if self.use_tqdm:
            self.pbar.close()
        
        logging.info(
            f"Completed {self.description}: {self.current}/{self.total} in {duration:.2f}s"
        )
