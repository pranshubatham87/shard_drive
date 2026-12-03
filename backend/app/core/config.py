from pydantic_settings import BaseSettings
from pydantic import field_validator
from typing import List
import sys


class Settings(BaseSettings):
    # App
    APP_NAME: str = "ShardDrive"
    ENVIRONMENT: str = "development"  # development | staging | production
    DEBUG: bool = False
    SECRET_KEY: str = "change-me-in-production"
    ALGORITHM: str = "HS256"
    ACCESS_TOKEN_EXPIRE_MINUTES: int = 30
    REFRESH_TOKEN_EXPIRE_DAYS: int = 7

    # Database
    DATABASE_URL: str = "postgresql+asyncpg://sharddrive:sharddrive@postgres:5432/sharddrive"
    DB_POOL_SIZE: int = 10
    DB_MAX_OVERFLOW: int = 20
    DB_POOL_TIMEOUT: int = 30
    DB_STATEMENT_TIMEOUT_MS: int = 30000

    # Redis
    REDIS_URL: str = "redis://redis:6379/0"
    REDIS_SOCKET_TIMEOUT: float = 5.0
    REDIS_CONNECT_TIMEOUT: float = 3.0

    # Kafka
    KAFKA_BOOTSTRAP_SERVERS: str = "kafka:9092"
    KAFKA_REPLICATION_TOPIC: str = "chunk-replication"
    KAFKA_HEALTH_TOPIC: str = "node-health"
    KAFKA_DLQ_TOPIC: str = "chunk-replication-dlq"

    # Storage
    CHUNK_SIZE_BYTES: int = 5 * 1024 * 1024  # 5MB
    MAX_CHUNK_SIZE_BYTES: int = 10 * 1024 * 1024  # 10MB hard cap
    STORAGE_NODES: List[str] = ["http://storage-node-1:8001", "http://storage-node-2:8002", "http://storage-node-3:8003"]
    REPLICATION_FACTOR: int = 2
    STORAGE_NODE_SECRET: str = "change-me-storage-secret"
    LOCAL_TEMP_DIR: str = "/tmp/sharddrive"
    MAX_CONCURRENT_UPLOADS_PER_USER: int = 5
    UPLOAD_EXPIRY_HOURS: int = 24
    GC_GRACE_HOURS: int = 24  # how long after ref_count=0 before chunk bytes are deleted

    # MinIO / S3
    MINIO_ENDPOINT: str = "minio:9000"
    MINIO_ACCESS_KEY: str = "minioadmin"
    MINIO_SECRET_KEY: str = "minioadmin"
    MINIO_BUCKET: str = "sharddrive"
    MINIO_SECURE: bool = False

    # Telemetry — disable in test environments to avoid OTel instrumentation issues
    ENABLE_TELEMETRY: bool = True

    # Rate limiting
    RATE_LIMIT_PER_MINUTE: int = 60
    # Maximum HTTP request body size (bytes). Chunk uploads are ~5-10MB; set headroom.
    MAX_REQUEST_BODY_BYTES: int = 12 * 1024 * 1024  # 12MB
    # Comma-separated list of trusted proxy CIDR ranges
    TRUSTED_PROXIES: str = "127.0.0.1,::1,10.0.0.0/8,172.16.0.0/12,192.168.0.0/16"

    # CORS — explicit origins required in production
    CORS_ORIGINS: List[str] = ["http://localhost:3000", "http://localhost:8080"]

    @field_validator("SECRET_KEY")
    @classmethod
    def secret_key_must_be_set(cls, v: str, info) -> str:
        env = info.data.get("ENVIRONMENT", "development")
        if env == "production" and v == "change-me-in-production":
            print("FATAL: SECRET_KEY is unset in production environment", file=sys.stderr)
            sys.exit(1)
        return v

    @field_validator("STORAGE_NODE_SECRET")
    @classmethod
    def storage_secret_must_be_set(cls, v: str, info) -> str:
        env = info.data.get("ENVIRONMENT", "development")
        if env == "production" and v == "change-me-storage-secret":
            print("FATAL: STORAGE_NODE_SECRET is unset in production environment", file=sys.stderr)
            sys.exit(1)
        return v

    model_config = {"env_file": ".env", "case_sensitive": True}


settings = Settings()
