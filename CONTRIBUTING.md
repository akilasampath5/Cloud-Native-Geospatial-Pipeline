# Contributing to Cloud-Native Geospatial Pipeline

Thank you for your interest in contributing! This document provides guidelines for contributing to the project.

## Getting Started

1. **Fork the repository** on GitHub
2. **Clone your fork** locally:
   ```bash
   git clone https://github.com/yourusername/Cloud-Native-Geospatial-Pipeline.git
   cd Cloud-Native-Geospatial-Pipeline
   ```

3. **Create a virtual environment**:
   ```bash
   python -m venv venv
   source venv/bin/activate  # On Windows: venv\Scripts\activate
   ```

4. **Install development dependencies**:
   ```bash
   pip install -r requirements.txt
   pip install -e ".[dev]"
   ```

## Development Workflow

### Creating a Branch

Create a feature branch from `main`:

```bash
git checkout -b feature/your-feature-name
```

Use descriptive branch names:
- `feature/add-new-transformation`
- `bugfix/fix-zarr-encoding`
- `docs/update-readme`

### Making Changes

1. Write your code following the project's style guidelines
2. Add tests for new functionality
3. Update documentation as needed
4. Run tests locally before committing

### Code Style

This project follows PEP 8 guidelines. We use:

- **Black** for code formatting
- **Flake8** for linting
- **MyPy** for type checking

Run formatters and linters:

```bash
# Format code
black src/ tests/

# Check linting
flake8 src/ tests/

# Type checking
mypy src/
```

### Testing

Run the test suite:

```bash
# Run all tests
pytest tests/

# Run with coverage
pytest tests/ --cov=src --cov-report=html

# Run specific test
pytest tests/test_pipeline.py::test_function_name
```

All pull requests must include tests and maintain >80% code coverage.

### Documentation

- Update docstrings for all new functions and classes
- Follow Google-style docstring format
- Update README.md if adding new features
- Add examples to notebooks/ if appropriate

Example docstring:

```python
def process_data(dataset: xr.Dataset, method: str = 'mean') -> xr.Dataset:
    """
    Process climate data using specified method.
    
    Args:
        dataset: Input xarray Dataset
        method: Processing method ('mean', 'sum', 'max')
        
    Returns:
        Processed xarray Dataset
        
    Raises:
        ValueError: If method is not supported
        
    Example:
        >>> ds = load_data()
        >>> processed = process_data(ds, method='mean')
    """
```

### Commit Messages

Write clear, descriptive commit messages:

```
Add support for GRIB2 format ingestion

- Implement GRIB2 reader in ingest.py
- Add tests for GRIB2 data loading
- Update documentation with GRIB2 examples
```

Format:
- First line: Brief summary (50 chars or less)
- Blank line
- Detailed description if needed
- Reference issues: `Fixes #123` or `Relates to #456`

## Pull Request Process

1. **Update your branch** with the latest main:
   ```bash
   git fetch upstream
   git rebase upstream/main
   ```

2. **Push your changes**:
   ```bash
   git push origin feature/your-feature-name
   ```

3. **Create a Pull Request** on GitHub

4. **Fill out the PR template** completely

5. **Respond to review feedback** promptly

### PR Checklist

Before submitting, ensure:

- [ ] Tests pass locally
- [ ] Code is formatted with Black
- [ ] Linting passes (Flake8)
- [ ] Documentation is updated
- [ ] CHANGELOG.md is updated
- [ ] No merge conflicts with main

## Types of Contributions

### Bug Reports

When filing a bug report, include:

- Clear description of the issue
- Steps to reproduce
- Expected vs actual behavior
- Python version and OS
- Relevant logs or error messages

### Feature Requests

For feature requests, provide:

- Clear description of the feature
- Use case and motivation
- Proposed API or interface
- Alternative solutions considered

### Code Contributions

We welcome:

- Bug fixes
- New data transformations
- Performance improvements
- Documentation improvements
- Test coverage improvements
- New data source integrations

## Project Structure

```
Cloud-Native-Geospatial-Pipeline/
├── src/              # Main source code
├── tests/            # Test suite
├── notebooks/        # Jupyter notebooks
├── docs/             # Documentation
└── config.yaml       # Configuration
```

## Development Tips

### Testing with GCS

For testing GCS operations locally:

```python
from unittest.mock import Mock, patch

@patch('google.cloud.storage.Client')
def test_save_to_gcs(mock_client):
    # Your test here
    pass
```

### Performance Testing

Use the profiler for optimization:

```python
import cProfile
import pstats

profiler = cProfile.Profile()
profiler.enable()

# Your code here

profiler.disable()
stats = pstats.Stats(profiler)
stats.print_stats()
```

### Debugging Dask

Enable Dask diagnostics:

```python
from dask.diagnostics import ProgressBar

with ProgressBar():
    result = dataset.compute()
```

## Questions?

- Open an issue for questions
- Join our discussions on GitHub
- Check existing issues and PRs

## License

By contributing, you agree that your contributions will be licensed under the MIT License.

## Code of Conduct

Please be respectful and constructive in all interactions. We are committed to providing a welcoming and inclusive environment for all contributors.
