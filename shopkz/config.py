import os
from dataclasses import dataclass

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:      # на Executors python-dotenv может не быть — это нормально
    pass


@dataclass(frozen=True)
class Config:
    pg_url: str = os.getenv("PG_URL", "jdbc:postgresql://localhost:5432/shop")
    pg_user: str = os.getenv("PG_USER", "shop")
    pg_password: str = os.getenv("PG_PASSWORD", "shop")
    s3_endpoint: str = os.getenv("S3_ENDPOINT", "http://localhost:9000")
    s3_key: str = os.getenv("S3_KEY", "minio")
    s3_secret: str = os.getenv("S3_SECRET", "minio12345")
    iceberg_uri: str = os.getenv("ICEBERG_URI", "http://localhost:8181")
    ch_host: str = os.getenv("CH_HOST", "localhost")
    ch_user: str = os.getenv("CH_USER", "shop")
    ch_password: str = os.getenv("CH_PASSWORD", "shop")
    ch_enabled: bool = os.getenv("CLICKHOUSE_ENABLED", "true").lower() == "true"
    kafka_servers: str = os.getenv("KAFKA_SERVERS", "localhost:9092")
    master: str = os.getenv("SPARK_MASTER", "local[4]")
    shuffle_partitions: str = os.getenv("SHUFFLE_PARTITIONS", "8")

    # пути слоёв
    raw: str = "s3a://raw"
    bronze: str = "s3a://bronze"
    quarantine: str = "s3a://quarantine"
    checkpoints: str = "s3a://checkpoints"


CFG = Config()
