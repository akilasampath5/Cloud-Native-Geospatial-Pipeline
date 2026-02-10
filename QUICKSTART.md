# Quick Start Guide

Get started with the Cloud-Native Geospatial Pipeline in 5 minutes!

## Prerequisites

- Python 3.9 or higher
- Google Cloud Platform account
- GCS bucket created
- Service account credentials (JSON file)

## Installation

```bash
# Clone the repository
git clone https://github.com/akilasampath5/Cloud-Native-Geospatial-Pipeline.git
cd Cloud-Native-Geospatial-Pipeline

# Create virtual environment
python -m venv venv
source venv/bin/activate  # Windows: venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt
```

## Configuration

1. **Edit `config.yaml`** with your settings:

```yaml
source:
  url: "gs://gcp-public-data-arco-era5/ar/1959-2022-full_37-1h-0p25deg-chunk-1.zarr-v2"

storage:
  gcs_project: "your-project-id"
  gcs_bucket: "your-bucket-name"
  output_path: "processed/climate-data"
```

2. **Set up GCP credentials**:

```bash
export GOOGLE_APPLICATION_CREDENTIALS="/path/to/your-credentials.json"
```

Or place `gcp-credentials.json` in the project root.

## Run the Pipeline

### Simple Usage

```bash
python pipeline_cli.py
```

### With Options

```bash
# Process specific date range
python pipeline_cli.py \
  --start-date 2020-01-01 \
  --end-date 2023-12-31

# Process specific variables
python pipeline_cli.py \
  --variables temperature precipitation

# Dry run (no data saved)
python pipeline_cli.py --dry-run

# Verbose logging
python pipeline_cli.py --verbose
```

### Python API

```python
from src.pipeline import GeospatialPipeline

# Initialize
pipeline = GeospatialPipeline(
    source_url="gs://your-data/climate.zarr",
    target_bucket="your-output-bucket",
    config_path="config.yaml"
)

# Execute
results = pipeline.execute()
print(f"Completed in {results['duration']:.2f} seconds")
```

## Docker Usage

```bash
# Build image
docker build -t geospatial-pipeline .

# Run pipeline
docker run -v $(pwd)/credentials:/app/credentials \
  geospatial-pipeline --config config.yaml
```

## Verify Output

```python
import xarray as xr

# Open processed data
ds = xr.open_zarr(
    "gs://your-bucket/processed/climate-data",
    storage_options={'project': 'your-project'}
)

print(ds)
```

## Common Issues

### "No module named 'google.cloud'"

Install GCP dependencies:
```bash
pip install google-cloud-storage gcsfs
```

### "PermissionDenied: 403"

Check your GCP credentials and bucket permissions:
```bash
gcloud auth application-default login
```

### Out of Memory

Reduce chunk sizes or Dask workers in `config.yaml`:
```yaml
dask:
  n_workers: 2
  memory_limit: "2GB"
```

## Next Steps

- Read the full [README.md](README.md)
- Explore [examples.py](examples.py)
- Check out [notebooks/](notebooks/)
- Review [CONTRIBUTING.md](CONTRIBUTING.md)

## Support

- Open an issue on GitHub
- Check existing documentation
- Review test files for usage examples

Happy processing! 🚀
