import os
from dataclasses import dataclass

@dataclass(frozen=True)
class Settings:
    database_url: str = os.getenv(
        "DATABASE_URL",
        "postgresql://yugabyte:yugabyte@yb1:5433/yugabyte",
    )
    s3_bucket: str = os.getenv("S3_BUCKET", "campus-wallet-files")
    s3_endpoint_url: str = os.getenv("S3_ENDPOINT_URL") or "http://localhost:9000"
    run_id: str = os.getenv("RUN_ID", "CWFB-DEFAULT-RUN")
    admin_token: str = os.getenv("ADMIN_TOKEN", "local-development-token")
    worker_id: str = os.getenv("WORKER_ID", "worker-1")
    lease_seconds: int = int(os.getenv("LEASE_SECONDS", "15"))
    worker_delay_seconds: int = int(os.getenv("WORKER_DELAY_SECONDS", "0"))

settings = Settings()
