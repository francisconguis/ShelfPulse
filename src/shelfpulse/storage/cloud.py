"""Optional cloud storage adapters (BigQuery and Azure Blob Storage).

Cloud SDKs are lazily imported only when SHELFPULSE_BACKEND=bigquery|azure is enabled,
so core local execution requires no cloud libraries or API keys.
"""

from __future__ import annotations

import io

import duckdb

from shelfpulse.storage.base import StorageBackend


class BigQueryStorage(StorageBackend):
    """Publishes Gold tables to Google BigQuery."""

    name = "bigquery"

    def __init__(self, project_id: str | None, dataset: str) -> None:
        if not project_id:
            raise ValueError(
                "SHELFPULSE_GCP_PROJECT must be set when SHELFPULSE_BACKEND=bigquery."
            )
        self.project_id = project_id
        self.dataset = dataset

    def publish_gold_tables(
        self,
        conn: duckdb.DuckDBPyConnection,
        tables: list[str],
    ) -> dict[str, str]:
        try:
            from google.cloud import bigquery  # type: ignore[import-not-found]
        except ImportError as exc:
            raise ImportError(
                "google-cloud-bigquery is required for BigQuery backend. "
                "Install it with: pip install google-cloud-bigquery pyarrow"
            ) from exc

        client = bigquery.Client(project=self.project_id)
        job_config = bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE")
        published: dict[str, str] = {}

        for tbl in tables:
            short_name = tbl.split(".")[-1]
            destination = f"{self.project_id}.{self.dataset}.{short_name}"
            df = conn.execute(f"SELECT * FROM {tbl};").df()
            job = client.load_table_from_dataframe(df, destination, job_config=job_config)
            job.result()
            published[tbl] = f"bq://{destination}"

        return published


class AzureBlobStorage(StorageBackend):
    """Publishes Gold tables as Parquet blobs to Azure Blob Storage."""

    name = "azure"

    def __init__(self, connection_string: str | None, container: str) -> None:
        if not connection_string:
            raise ValueError(
                "SHELFPULSE_AZURE_CONN_STR must be set when SHELFPULSE_BACKEND=azure."
            )
        self.connection_string = connection_string
        self.container = container

    def publish_gold_tables(
        self,
        conn: duckdb.DuckDBPyConnection,
        tables: list[str],
    ) -> dict[str, str]:
        try:
            from azure.storage.blob import BlobServiceClient  # type: ignore[import-not-found]
        except ImportError as exc:
            raise ImportError(
                "azure-storage-blob is required for Azure backend. "
                "Install it with: pip install azure-storage-blob pyarrow"
            ) from exc

        service = BlobServiceClient.from_connection_string(self.connection_string)
        container_client = service.get_container_client(self.container)
        published: dict[str, str] = {}

        for tbl in tables:
            short_name = tbl.split(".")[-1]
            blob_name = f"gold/{short_name}.parquet"
            df = conn.execute(f"SELECT * FROM {tbl};").df()
            buf = io.BytesIO()
            df.to_parquet(buf, index=False)
            buf.seek(0)
            container_client.upload_blob(name=blob_name, data=buf, overwrite=True)
            published[tbl] = f"az://{self.container}/{blob_name}"

        return published
