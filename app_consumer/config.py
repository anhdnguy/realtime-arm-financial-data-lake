import os

REQUIRED_ENV = ["KAFKA_BOOTSTRAP_SERVERS", "KAFKA_TOPIC"]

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

    # Kafka (the trade stream)
    kafka_bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
    kafka_topic: str = os.getenv("KAFKA_TOPIC")

    @staticmethod
    def validate(environ=os.environ):
        """Raise ConfigError naming every missing variable, not just the first."""
        missing = [name for name in REQUIRED_ENV if not environ.get(name)]
        if missing:
            raise ConfigError(f"missing required env vars: {', '.join(missing)}")