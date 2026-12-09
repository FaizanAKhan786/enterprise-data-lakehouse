"""Configuration module for the Enterprise Data Lakehouse & ETL Platform."""

from pathlib import Path
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment variables and .env file."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    project_name: str = Field(default="enterprise-data-lakehouse", alias="PROJECT_NAME")
    environment: str = Field(default="development", alias="ENVIRONMENT")
    timezone: str = Field(default="Asia/Qatar", alias="TZ")

    # PostgreSQL
    postgres_host: str = Field(default="localhost", alias="POSTGRES_HOST")
    postgres_port: int = Field(default=5432, alias="POSTGRES_PORT")
    postgres_db: str = Field(default="lakehouse_db", alias="POSTGRES_DB")
    postgres_user: str = Field(default="lakehouse_user", alias="POSTGRES_USER")
    postgres_password: str = Field(
        default="change_me_local_dev_password",
        alias="POSTGRES_PASSWORD",
    )

    # Storage paths
    lakehouse_base_path: Path = Field(default=Path("./data"), alias="LAKEHOUSE_BASE_PATH")
    raw_data_path: Path = Field(default=Path("./data/raw"), alias="RAW_DATA_PATH")
    sample_data_path: Path = Field(default=Path("./data/sample"), alias="SAMPLE_DATA_PATH")
    bronze_path: Path = Field(default=Path("./data/bronze"), alias="BRONZE_PATH")
    silver_path: Path = Field(default=Path("./data/silver"), alias="SILVER_PATH")
    gold_path: Path = Field(default=Path("./data/gold"), alias="GOLD_PATH")
    checkpoint_path: Path = Field(default=Path("./data/checkpoints"), alias="CHECKPOINT_PATH")

    # Generator defaults
    dataset_seed: int = Field(default=42, alias="DATASET_SEED")
    dataset_scale: str = Field(default="demo", alias="DATASET_SCALE")

    # Spark
    spark_app_name: str = Field(default="EnterpriseDataLakehouse", alias="SPARK_APP_NAME")
    spark_master: str = Field(default="local[*]", alias="SPARK_MASTER")
    spark_driver_memory: str = Field(default="2g", alias="SPARK_DRIVER_MEMORY")
    spark_sql_shuffle_partitions: int = Field(default=8, alias="SPARK_SQL_SHUFFLE_PARTITIONS")

    @property
    def postgres_dsn(self) -> str:
        """Return SQLAlchemy psycopg3 connection string."""
        return (
            f"postgresql+psycopg://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )


def get_settings() -> Settings:
    """Instantiate and return validated settings."""
    return Settings()
