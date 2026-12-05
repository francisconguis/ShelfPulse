"""Factory selecting the active storage backend from StorageConfig / environment."""

from __future__ import annotations

from shelfpulse.config import StorageConfig
from shelfpulse.storage.base import StorageBackend
from shelfpulse.storage.cloud import AzureBlobStorage, BigQueryStorage
from shelfpulse.storage.local import LocalStorage


def get_storage_backend(config: StorageConfig) -> StorageBackend:
    """Return the configured StorageBackend implementation."""
    backend = config.backend.strip().lower()
    if backend == "local":
        return LocalStorage(export_dir=config.local_export_dir)
    if backend == "bigquery":
        return BigQueryStorage(project_id=config.gcp_project_id, dataset=config.bq_dataset)
    if backend == "azure":
        return AzureBlobStorage(
            connection_string=config.azure_connection_string,
            container=config.azure_container,
        )
    raise ValueError(f"Unsupported SHELFPULSE_BACKEND: '{backend}'. Expected local, bigquery, or azure.")
