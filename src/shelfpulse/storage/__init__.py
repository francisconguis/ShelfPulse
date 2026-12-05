"""Optional cloud storage publishing adapters (local default, BigQuery, Azure Blob)."""

from shelfpulse.storage.base import StorageBackend
from shelfpulse.storage.cloud import AzureBlobStorage, BigQueryStorage
from shelfpulse.storage.factory import get_storage_backend
from shelfpulse.storage.local import LocalStorage

__all__ = [
    "AzureBlobStorage",
    "BigQueryStorage",
    "LocalStorage",
    "StorageBackend",
    "get_storage_backend",
]
