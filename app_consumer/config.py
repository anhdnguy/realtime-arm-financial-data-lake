import os

from botocore.config import Config

# Same limits as the receiver: a hung S3 call gives up instead of waiting for minutes.
BOTO_CONFIG = Config(
    connect_timeout=3,
    read_timeout=5,
    retries={"total_max_attempts": 2, "mode": "standard"},
)

REQUIRED_ENV = [
    "KAFKA_BOOTSTRAP_SERVERS", "KAFKA_TOPIC",
    "AWS_REGION", "S3_BUCKET", "S3_BUCKET_DLQ"
]

class ConfigError(Exception):
    """Required setup is missing (an env var, the Kafka topic). A setup fault: crash at startup."""


class AppConfig:
    """Application configuration loaded from env file"""

    # AWS: DynamoDB (VWAP) and S3 (Delta Lake)
    aws_endpoint_url: str = os.getenv("AWS_ENDPOINT_URL")
    aws_access_key_id: str = os.getenv("AWS_ACCESS_KEY_ID")
    aws_secret_access_key: str = os.getenv("AWS_SECRET_ACCESS_KEY")
    aws_region: str = os.getenv("AWS_REGION")
    table_name: str = os.getenv("DYNAMODB_TABLE_NAME")
    s3_bucket: str = os.getenv("S3_BUCKET")
    s3_bucket_dlq: str = os.getenv("S3_BUCKET_DLQ")

    # Kafka (the trade stream)
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
    kafka_topic: str = os.getenv("KAFKA_TOPIC")

    @staticmethod
    def validate(environ=os.environ):
        """Raise ConfigError naming every missing variable, not just the first."""
        missing = [name for name in REQUIRED_ENV if not environ.get(name)]
        if missing:
            raise ConfigError(f"missing required env vars: {', '.join(missing)}")