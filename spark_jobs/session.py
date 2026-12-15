"""PySpark + Delta Lake session factory."""

from __future__ import annotations

import os
import shutil
import sys
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from config import get_logger


def _ensure_java_home() -> str | None:
    """Locate a working Java 17+ home when JAVA_HOME is not pre-configured."""
    existing = os.environ.get("JAVA_HOME")
    if existing and Path(existing).exists():
        return existing

    java_bin = shutil.which("java")
    if java_bin:
        candidate = Path(java_bin).resolve().parent.parent
        os.environ["JAVA_HOME"] = str(candidate)
        return str(candidate)

    local_appdata = os.environ.get("LOCALAPPDATA")
    if local_appdata:
        portable_jdk = Path(local_appdata) / "Programs" / "jdk-17"
        if (portable_jdk / "bin" / "java.exe").exists():
            os.environ["JAVA_HOME"] = str(portable_jdk)
            os.environ["PATH"] = f"{portable_jdk / 'bin'};{os.environ.get('PATH', '')}"
            return str(portable_jdk)

    return None


def _ensure_hadoop_home_on_windows() -> str | None:
    """Configure HADOOP_HOME on Windows if winutils exists in standard locations."""
    if os.name != "nt":
        return None
    existing = os.environ.get("HADOOP_HOME")
    if existing and (Path(existing) / "bin" / "winutils.exe").exists():
        return existing

    local_appdata = os.environ.get("LOCALAPPDATA")
    if local_appdata:
        candidate = Path(local_appdata) / "Programs" / "hadoop-3.3.6"
        if (candidate / "bin" / "winutils.exe").exists():
            os.environ["HADOOP_HOME"] = str(candidate)
            os.environ["hadoop.home.dir"] = str(candidate)
            os.environ["PATH"] = f"{candidate / 'bin'};{os.environ.get('PATH', '')}"
            return str(candidate)
    return None


def build_spark_session(
    app_name: str = "EnterpriseDataLakehouse",
    master: str = "local[*]",
    shuffle_partitions: int = 4,
    extra_configs: dict[str, str] | None = None,
) -> SparkSession:
    """Create a configured SparkSession with Delta Lake extensions and UTC timezone."""
    logger = get_logger(__name__)
    java_home = _ensure_java_home()
    hadoop_home = _ensure_hadoop_home_on_windows()

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    builder = (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.databricks.delta.snapshotPartitions", str(shuffle_partitions))
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "1g")
    )

    if extra_configs:
        for key, value in extra_configs.items():
            builder = builder.config(key, value)

    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    logger.info(
        "spark_session_initialized",
        app_name=app_name,
        spark_version=spark.version,
        java_home=java_home,
        hadoop_home=hadoop_home,
    )
    return spark
