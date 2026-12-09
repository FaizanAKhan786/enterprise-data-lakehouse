"""Application settings loaded from environment variables and `.env`."""

from functools import lru_cache
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Centralized configuration for PostgreSQL, storage paths, and runtime options."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    environment: str = Field(default="local")
    log_level: str = Field(default="INFO")
    log_format: str = Field(default="json")

    # PostgreSQL configuration
    postgres_host: str = Field(default="localhost")
    postgres_port: int = Field(default=5432)
    postgres_user: str = Field(default="lakehouse")
    postgres_password: str = Field(default="lakehouse_dev_password")
    postgres_db: str = Field(default="lakehouse_db")
    postgres_src_schema: str = Field(default="raw_src")
    postgres_dw_schema: str = Field(default="analytics_dw")
    postgres_audit_schema: str = Field(default="etl_audit")

    # Storage paths
    lakehouse_base_dir: Path = Field(default=Path("./data"))
    raw_data_dir: Path = Field(default=Path("./data/raw"))
    sample_data_dir: Path = Field(default=Path("./data/sample"))
    bronze_dir: Path = Field(default=Path("./data/bronze"))
    silver_dir: Path = Field(default=Path("./data/silver"))
    gold_dir: Path = Field(default=Path("./data/gold"))
    checkpoint_dir: Path = Field(default=Path("./data/checkpoints"))

    # Synthetic generator configuration
    dataset_seed: int = Field(default=42)
    default_record_scale: int = Field(default=10000)

    @property
    def postgres_dsn(self) -> str:
        """Return a libpq/psycopg connection URI."""
        return (
            f"postgresql://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    def ensure_data_directories(self) -> None:
        """Create local lakehouse directories if they do not exist."""
        for path in (
            self.lakehouse_base_dir,
            self.raw_data_dir,
            self.sample_data_dir,
            self.bronze_dir,
            self.silver_dir,
            self.gold_dir,
            self.checkpoint_dir,
        ):
            path.mkdir(parents=True, exist_ok=True)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return a cached Settings instance."""
    return Settings()
