"""
Cloud storage module for Google Cloud Storage and Zarr operations.

Handles saving processed data to GCS in Zarr format with optimized
compression and chunking for cloud-native access.
"""

import logging
from pathlib import Path
from typing import Dict, Any, Optional
import zarr
import xarray as xr
from google.cloud import storage
import gcsfs

logger = logging.getLogger(__name__)


class CloudStorage:
    """
    Manages cloud storage operations for processed climate data.
    
    Provides methods for:
    - Saving datasets to Zarr format
    - GCS bucket management
    - Data validation and verification
    """
    
    def __init__(
        self, 
        bucket_name: str,
        credentials_path: Optional[str] = None,
        config: Optional[Dict[str, Any]] = None
    ):
        """
        Initialize cloud storage handler.
        
        Args:
            bucket_name: GCS bucket name
            credentials_path: Path to service account credentials
            config: Configuration dictionary
        """
        self.bucket_name = bucket_name
        self.credentials_path = credentials_path
        self.config = config or {}
        
        # Initialize GCS client
        if credentials_path:
            self.storage_client = storage.Client.from_service_account_json(
                credentials_path
            )
        else:
            self.storage_client = storage.Client()
        
        # Initialize gcsfs for Zarr
        self.gcs_fs = gcsfs.GCSFileSystem(
            project=self.config.get('storage', {}).get('gcs_project'),
            token=credentials_path
        )
        
        logger.info(f"Initialized CloudStorage for bucket: {bucket_name}")
    
    def save_to_zarr(
        self,
        dataset: xr.Dataset,
        path: str,
        mode: str = 'w',
        encoding: Optional[Dict] = None
    ) -> str:
        """
        Save xarray Dataset to Zarr format in GCS.
        
        Args:
            dataset: Dataset to save
            path: Path within bucket (without gs:// prefix)
            mode: Write mode ('w' for overwrite, 'a' for append)
            encoding: Custom encoding for variables
            
        Returns:
            Full GCS path where data was saved
        """
        gcs_path = f"gs://{self.bucket_name}/{path}"
        logger.info(f"Saving dataset to {gcs_path}")
        
        try:
            # Get encoding configuration
            if encoding is None:
                encoding = self._get_default_encoding(dataset)
            
            # Get Zarr configuration
            zarr_config = self.config.get('zarr', {})
            
            # Prepare compressor
            compressor = self._get_compressor()
            
            # Update encoding with compressor
            for var in dataset.data_vars:
                if var in encoding:
                    encoding[var]['compressor'] = compressor
                else:
                    encoding[var] = {'compressor': compressor}
            
            # Save to Zarr
            dataset.to_zarr(
                store=gcs_path,
                mode=mode,
                encoding=encoding,
                consolidated=zarr_config.get('consolidate_metadata', True),
                storage_options={
                    'project': self.config.get('storage', {}).get('gcs_project')
                }
            )
            
            logger.info(f"Successfully saved dataset to {gcs_path}")
            
            # Log storage statistics
            self._log_storage_stats(gcs_path)
            
            return gcs_path
        
        except Exception as e:
            logger.error(f"Failed to save to Zarr: {e}")
            raise
    
    def _get_default_encoding(self, dataset: xr.Dataset) -> Dict[str, Dict]:
        """
        Generate default encoding for dataset variables.
        
        Args:
            dataset: Input dataset
            
        Returns:
            Encoding dictionary
        """
        zarr_config = self.config.get('zarr', {})
        encoding_config = zarr_config.get('encoding', {})
        
        encoding = {}
        
        for var in dataset.data_vars:
            var_encoding = {
                'dtype': encoding_config.get('dtype', 'float32'),
                '_FillValue': encoding_config.get('fill_value', -9999.0),
            }
            
            # Add chunking if available
            if hasattr(dataset[var], 'chunks') and dataset[var].chunks:
                var_encoding['chunks'] = dataset[var].chunks
            
            encoding[var] = var_encoding
        
        return encoding
    
    def _get_compressor(self) -> zarr.Codec:
        """
        Get configured compressor for Zarr.
        
        Returns:
            Zarr compressor codec
        """
        processing_config = self.config.get('processing', {})
        compression = processing_config.get('compression', 'zstd')
        level = processing_config.get('compression_level', 3)
        
        if compression == 'zstd':
            from numcodecs import Zstd
            return Zstd(level=level)
        elif compression == 'gzip':
            from numcodecs import GZip
            return GZip(level=level)
        elif compression == 'lz4':
            from numcodecs import LZ4
            return LZ4()
        elif compression == 'blosc':
            from numcodecs import Blosc
            return Blosc(cname='zstd', clevel=level)
        else:
            logger.warning(f"Unknown compression: {compression}, using default")
            from numcodecs import Zstd
            return Zstd(level=3)
    
    def _log_storage_stats(self, gcs_path: str) -> None:
        """
        Log statistics about stored data.
        
        Args:
            gcs_path: GCS path to analyze
        """
        try:
            # Parse bucket and path
            path_parts = gcs_path.replace('gs://', '').split('/', 1)
            bucket_name = path_parts[0]
            prefix = path_parts[1] if len(path_parts) > 1 else ''
            
            # Get bucket
            bucket = self.storage_client.bucket(bucket_name)
            
            # Calculate total size
            total_size = 0
            file_count = 0
            
            for blob in bucket.list_blobs(prefix=prefix):
                total_size += blob.size
                file_count += 1
            
            size_mb = total_size / (1024 * 1024)
            size_gb = total_size / (1024 * 1024 * 1024)
            
            logger.info(f"Storage Statistics:")
            logger.info(f"  Files: {file_count}")
            logger.info(f"  Total Size: {size_gb:.2f} GB ({size_mb:.2f} MB)")
            logger.info(f"  Average File Size: {size_mb/file_count:.2f} MB")
        
        except Exception as e:
            logger.warning(f"Could not retrieve storage stats: {e}")
    
    def create_bucket_if_missing(self) -> bool:
        """
        Create GCS bucket if it doesn't exist.
        
        Returns:
            True if bucket was created, False if it already existed
        """
        try:
            bucket = self.storage_client.bucket(self.bucket_name)
            
            if not bucket.exists():
                logger.info(f"Creating bucket: {self.bucket_name}")
                
                # Get location and storage class from config
                storage_config = self.config.get('storage', {})
                location = storage_config.get('location', 'US')
                storage_class = storage_config.get('storage_class', 'STANDARD')
                
                bucket = self.storage_client.create_bucket(
                    self.bucket_name,
                    location=location
                )
                bucket.storage_class = storage_class
                bucket.patch()
                
                logger.info(f"Bucket created: {self.bucket_name}")
                return True
            else:
                logger.info(f"Bucket already exists: {self.bucket_name}")
                return False
        
        except Exception as e:
            logger.error(f"Failed to create bucket: {e}")
            raise
    
    def list_zarr_stores(self, prefix: str = "") -> list:
        """
        List Zarr stores in the bucket.
        
        Args:
            prefix: Optional prefix to filter stores
            
        Returns:
            List of Zarr store paths
        """
        try:
            bucket = self.storage_client.bucket(self.bucket_name)
            blobs = bucket.list_blobs(prefix=prefix, delimiter='/')
            
            stores = []
            for blob in blobs:
                if blob.name.endswith('.zarray') or blob.name.endswith('.zattrs'):
                    # Extract store path
                    store_path = blob.name.rsplit('/', 1)[0]
                    if store_path not in stores:
                        stores.append(store_path)
            
            logger.info(f"Found {len(stores)} Zarr stores")
            return stores
        
        except Exception as e:
            logger.error(f"Failed to list Zarr stores: {e}")
            return []
    
    def delete_zarr_store(self, path: str) -> bool:
        """
        Delete a Zarr store from GCS.
        
        Args:
            path: Path to Zarr store within bucket
            
        Returns:
            True if successful
        """
        try:
            bucket = self.storage_client.bucket(self.bucket_name)
            blobs = bucket.list_blobs(prefix=path)
            
            deleted_count = 0
            for blob in blobs:
                blob.delete()
                deleted_count += 1
            
            logger.info(f"Deleted {deleted_count} objects from {path}")
            return True
        
        except Exception as e:
            logger.error(f"Failed to delete Zarr store: {e}")
            return False
    
    def get_zarr_info(self, path: str) -> Dict[str, Any]:
        """
        Get information about a Zarr store.
        
        Args:
            path: Path to Zarr store
            
        Returns:
            Dictionary with store information
        """
        gcs_path = f"gs://{self.bucket_name}/{path}"
        
        try:
            # Open Zarr store
            store = zarr.open(gcs_path, mode='r')
            
            info = {
                'path': gcs_path,
                'shape': store.shape if hasattr(store, 'shape') else None,
                'dtype': str(store.dtype) if hasattr(store, 'dtype') else None,
                'chunks': store.chunks if hasattr(store, 'chunks') else None,
                'compressor': str(store.compressor) if hasattr(store, 'compressor') else None,
                'size_bytes': store.nbytes if hasattr(store, 'nbytes') else None,
            }
            
            # Try to load as xarray for more info
            try:
                ds = xr.open_zarr(gcs_path)
                info['dimensions'] = dict(ds.dims)
                info['variables'] = list(ds.data_vars)
                info['coordinates'] = list(ds.coords)
            except:
                pass
            
            return info
        
        except Exception as e:
            logger.error(f"Failed to get Zarr info: {e}")
            return {'error': str(e)}
    
    def validate_zarr_store(self, path: str) -> bool:
        """
        Validate that a Zarr store can be read.
        
        Args:
            path: Path to Zarr store
            
        Returns:
            True if valid and readable
        """
        gcs_path = f"gs://{self.bucket_name}/{path}"
        
        try:
            # Try to open with xarray
            ds = xr.open_zarr(gcs_path)
            
            # Basic validation
            assert len(ds.dims) > 0, "No dimensions found"
            assert len(ds.data_vars) > 0, "No data variables found"
            
            # Try to read a small sample
            for var in list(ds.data_vars)[:1]:
                sample = ds[var].isel({dim: 0 for dim in ds[var].dims}).compute()
                assert sample is not None
            
            logger.info(f"Zarr store validation passed: {gcs_path}")
            return True
        
        except Exception as e:
            logger.error(f"Zarr store validation failed: {e}")
            return False
    
    def copy_to_local(self, gcs_path: str, local_path: str) -> bool:
        """
        Copy data from GCS to local filesystem.
        
        Args:
            gcs_path: Source GCS path
            local_path: Destination local path
            
        Returns:
            True if successful
        """
        try:
            # Parse GCS path
            path_parts = gcs_path.replace('gs://', '').split('/', 1)
            bucket_name = path_parts[0]
            blob_path = path_parts[1] if len(path_parts) > 1 else ''
            
            # Get bucket
            bucket = self.storage_client.bucket(bucket_name)
            
            # Download all blobs with matching prefix
            blobs = bucket.list_blobs(prefix=blob_path)
            
            downloaded_count = 0
            for blob in blobs:
                # Create local path
                relative_path = blob.name[len(blob_path):].lstrip('/')
                local_file = Path(local_path) / relative_path
                local_file.parent.mkdir(parents=True, exist_ok=True)
                
                # Download
                blob.download_to_filename(str(local_file))
                downloaded_count += 1
            
            logger.info(f"Downloaded {downloaded_count} files to {local_path}")
            return True
        
        except Exception as e:
            logger.error(f"Failed to copy to local: {e}")
            return False
