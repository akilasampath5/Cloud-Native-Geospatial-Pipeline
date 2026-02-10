"""
Setup configuration for Cloud-Native Geospatial Pipeline
"""

from setuptools import setup, find_packages
from pathlib import Path

# Read README for long description
this_directory = Path(__file__).parent
long_description = (this_directory / "README.md").read_text()

setup(
    name="cloud-geospatial-pipeline",
    version="1.0.0",
    author="Akila Sampath",
    author_email="asampath@umbc.edu",
    description="Scalable geospatial data pipeline for Google Cloud Platform",
    long_description=long_description,
    long_description_content_type="text/markdown",
    url="https://github.com/akilasampath5/Cloud-Native-Geospatial-Pipeline",
    packages=find_packages(),
    classifiers=[
        "Development Status :: 4 - Beta",
        "Intended Audience :: Science/Research",
        "Topic :: Scientific/Engineering :: GIS",
        "License :: OSI Approved :: MIT License",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.9",
        "Programming Language :: Python :: 3.10",
        "Programming Language :: Python :: 3.11",
    ],
    python_requires=">=3.9",
    install_requires=[
        "numpy>=1.24.0",
        "pandas>=2.0.0",
        "xarray>=2023.1.0",
        "dask[complete]>=2023.1.0",
        "zarr>=2.14.0",
        "google-cloud-storage>=2.10.0",
        "gcsfs>=2023.1.0",
        "netCDF4>=1.6.0",
        "h5netcdf>=1.1.0",
        "fsspec>=2023.1.0",
        "pyyaml>=6.0",
        "click>=8.1.0",
    ],
    extras_require={
        "dev": [
            "pytest>=7.3.0",
            "pytest-cov>=4.1.0",
            "black>=23.3.0",
            "flake8>=6.0.0",
            "mypy>=1.3.0",
        ],
        "notebook": [
            "jupyter>=1.0.0",
            "matplotlib>=3.7.0",
            "cartopy>=0.21.0",
        ],
    },
    entry_points={
        "console_scripts": [
            "geospatial-pipeline=pipeline_cli:main",
        ],
    },
)
