"""Source connectors for CSV, JSONL, Parquet, PostgreSQL, and paginated REST API extraction."""

from __future__ import annotations

import csv
import json
import urllib.error
import urllib.parse
import urllib.request
from abc import ABC, abstractmethod
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psycopg
import pyarrow.parquet as pq

from ingestion.contracts import ENTITY_SPECS, _parse_utc_datetime
from ingestion.exceptions import SourceConnectionError


class SourceAdapter(ABC):
    """Abstract incremental extraction adapter."""

    source_type: str

    @abstractmethod
    def extract(self, entity_name: str, since: datetime | None = None) -> list[dict[str, Any]]:
        """Extract raw records for `entity_name` with watermark >= `since`."""


def _passes_watermark(
    record: dict[str, Any],
    watermark_column: str,
    since: datetime | None,
) -> bool:
    if since is None:
        return True
    raw_val = record.get(watermark_column)
    if raw_val is None or (isinstance(raw_val, str) and not raw_val.strip()):
        return True
    record_ts = _parse_utc_datetime(raw_val)
    return record_ts >= since.astimezone(UTC)


class CsvSourceAdapter(SourceAdapter):
    """Extracts records from CSV source files with incremental watermark filtering."""

    source_type = "csv"

    def __init__(self, source_dir: Path) -> None:
        self.source_dir = source_dir

    def extract(self, entity_name: str, since: datetime | None = None) -> list[dict[str, Any]]:
        spec = ENTITY_SPECS.get(entity_name)
        if spec is None:
            raise SourceConnectionError(f"Unknown entity '{entity_name}'")
        file_path = self.source_dir / spec.default_filename
        if not file_path.exists():
            raise SourceConnectionError(f"CSV source file not found: {file_path}")

        records: list[dict[str, Any]] = []
        try:
            with file_path.open("r", newline="", encoding="utf-8") as handle:
                reader = csv.DictReader(handle)
                if reader.fieldnames is None:
                    raise SourceConnectionError(f"CSV source file has no header: {file_path}")
                for row in reader:
                    if _passes_watermark(row, spec.watermark_column, since):
                        records.append(dict(row))
        except OSError as exc:
            raise SourceConnectionError(f"Failed reading CSV {file_path}: {exc}") from exc
        return records


class JsonlSourceAdapter(SourceAdapter):
    """Extracts records from JSON Lines (or JSON array) files."""

    source_type = "jsonl"

    def __init__(self, source_dir: Path) -> None:
        self.source_dir = source_dir

    def extract(self, entity_name: str, since: datetime | None = None) -> list[dict[str, Any]]:
        spec = ENTITY_SPECS.get(entity_name)
        if spec is None:
            raise SourceConnectionError(f"Unknown entity '{entity_name}'")
        file_path = self.source_dir / spec.default_filename
        if not file_path.exists():
            raise SourceConnectionError(f"JSONL source file not found: {file_path}")

        records: list[dict[str, Any]] = []
        try:
            raw_text = file_path.read_text(encoding="utf-8").strip()
            if not raw_text:
                return []
            if raw_text.startswith("["):
                parsed = json.loads(raw_text)
                if not isinstance(parsed, list):
                    raise SourceConnectionError(f"Expected JSON array in {file_path}")
                candidates = parsed
            else:
                candidates = [json.loads(line) for line in raw_text.splitlines() if line.strip()]

            for row in candidates:
                if not isinstance(row, dict):
                    raise SourceConnectionError(f"Expected JSON object row in {file_path}")
                if _passes_watermark(row, spec.watermark_column, since):
                    records.append(row)
        except (OSError, json.JSONDecodeError) as exc:
            raise SourceConnectionError(f"Failed reading JSONL {file_path}: {exc}") from exc
        return records


class ParquetSourceAdapter(SourceAdapter):
    """Extracts incremental records from Parquet files or directories via PyArrow."""

    source_type = "parquet"

    def __init__(self, source_dir: Path) -> None:
        self.source_dir = source_dir

    def extract(self, entity_name: str, since: datetime | None = None) -> list[dict[str, Any]]:
        spec = ENTITY_SPECS.get(entity_name)
        if spec is None:
            raise SourceConnectionError(f"Unknown entity '{entity_name}'")
        target = self.source_dir / f"{entity_name}.parquet"
        if not target.exists():
            dir_target = self.source_dir / entity_name
            if dir_target.exists():
                target = dir_target
            else:
                raise SourceConnectionError(f"Parquet source not found: {target}")

        try:
            table = pq.read_table(target)
            records = []
            for row in table.to_pylist():
                if _passes_watermark(row, spec.watermark_column, since):
                    records.append(row)
            return records
        except Exception as exc:
            raise SourceConnectionError(f"Failed reading Parquet {target}: {exc}") from exc


class PostgresSourceAdapter(SourceAdapter):
    """Extracts incremental records from PostgreSQL `raw_src` tables."""

    source_type = "postgres"

    def __init__(self, dsn: str, schema: str = "raw_src", batch_size: int = 5000) -> None:
        self.dsn = dsn
        self.schema = schema
        self.batch_size = batch_size

    def extract(self, entity_name: str, since: datetime | None = None) -> list[dict[str, Any]]:
        spec = ENTITY_SPECS.get(entity_name)
        if spec is None:
            raise SourceConnectionError(f"Unknown entity '{entity_name}'")
        table_ref = f"{self.schema}.{spec.name}"
        wm_col = spec.watermark_column
        pk_col = spec.primary_key

        try:
            with psycopg.connect(self.dsn, connect_timeout=5) as conn:
                with conn.cursor() as cur:
                    if since is None:
                        cur.execute(f"SELECT * FROM {table_ref} ORDER BY {wm_col} ASC, {pk_col} ASC;")
                    else:
                        cur.execute(
                            f"""
                            SELECT * FROM {table_ref}
                            WHERE {wm_col} >= %s
                            ORDER BY {wm_col} ASC, {pk_col} ASC;
                            """,
                            (since.astimezone(UTC),),
                        )
                    columns = [desc.name for desc in cur.description or ()]
                    rows: list[dict[str, Any]] = []
                    while True:
                        batch = cur.fetchmany(self.batch_size)
                        if not batch:
                            break
                        rows.extend(dict(zip(columns, row, strict=True)) for row in batch)
                    return rows
        except psycopg.Error as exc:
            raise SourceConnectionError(
                f"PostgreSQL extraction failed for {table_ref}: {exc}"
            ) from exc


def _default_json_fetcher(url: str, timeout_seconds: int) -> dict[str, Any]:
    request = urllib.request.Request(
        url,
        headers={"Accept": "application/json", "User-Agent": "enterprise-data-lakehouse/0.3"},
    )
    try:
        with urllib.request.urlopen(request, timeout=timeout_seconds) as response:
            body = response.read().decode("utf-8")
            payload = json.loads(body)
            if not isinstance(payload, dict):
                raise SourceConnectionError(f"Unexpected non-object REST payload from {url}")
            return payload
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError, OSError) as exc:
        raise SourceConnectionError(f"REST API request failed for {url}: {exc}") from exc


class RestApiSourceAdapter(SourceAdapter):
    """REST API adapter supporting cursor/page pagination for FX rates and generic entities."""

    source_type = "rest_api"

    def __init__(
        self,
        url: str = "https://open.er-api.com/v6/latest/USD",
        fetcher: Callable[[str, int], dict[str, Any]] | None = None,
        timeout_seconds: int = 10,
        max_pages: int = 20,
        target_currencies: tuple[str, ...] = ("EUR", "GBP", "QAR", "AED", "SAR", "SGD", "INR"),
    ) -> None:
        self.url = url
        self.fetcher = fetcher or _default_json_fetcher
        self.timeout_seconds = timeout_seconds
        self.max_pages = max_pages
        self.target_currencies = target_currencies

    def extract(self, entity_name: str, since: datetime | None = None) -> list[dict[str, Any]]:
        spec = ENTITY_SPECS.get(entity_name)
        if spec is None:
            raise SourceConnectionError(f"Unknown entity '{entity_name}'")

        records: list[dict[str, Any]] = []
        next_url: str | None = self.url
        pages_fetched = 0

        while next_url and pages_fetched < self.max_pages:
            pages_fetched += 1
            payload = self.fetcher(next_url, self.timeout_seconds)
            if pages_fetched == 1 and entity_name == "fx_rates" and "rates" in payload:
                return self._extract_fx_rates(payload, since)
            items = payload.get("items") or payload.get("data") or payload.get("results") or []
            if not isinstance(items, list):
                raise SourceConnectionError(
                    f"REST API payload from {next_url} has non-list items collection"
                )
            for item in items:
                if isinstance(item, dict) and _passes_watermark(
                    item, spec.watermark_column, since
                ):
                    records.append(item)

            raw_next = payload.get("next_page") or payload.get("next")
            if isinstance(raw_next, str) and raw_next.strip():
                next_url = raw_next
            elif isinstance(raw_next, int) or payload.get("has_more") is True:
                next_page_num = raw_next if isinstance(raw_next, int) else pages_fetched + 1
                parsed = urllib.parse.urlsplit(self.url)
                qs = dict(urllib.parse.parse_qsl(parsed.query))
                qs["page"] = str(next_page_num)
                next_url = urllib.parse.urlunsplit(
                    parsed._replace(query=urllib.parse.urlencode(qs))
                )
            else:
                next_url = None
        return records

    def _extract_fx_rates(
        self,
        payload: dict[str, Any],
        since: datetime | None,
    ) -> list[dict[str, Any]]:
        base_code = str(payload.get("base_code", "USD")).upper()
        rates = payload.get("rates")
        if not isinstance(rates, dict):
            raise SourceConnectionError("REST API FX payload missing 'rates' object.")

        fetched_at = datetime.now(UTC)
        unix_ts = payload.get("time_last_update_unix")
        rate_date = (
            datetime.fromtimestamp(int(unix_ts), tz=UTC).date()
            if unix_ts is not None
            else fetched_at.date()
        )
        if since is not None and fetched_at < since.astimezone(UTC):
            return []

        records: list[dict[str, Any]] = []
        for target in self.target_currencies:
            if target in rates:
                records.append(
                    {
                        "rate_id": f"{base_code}_{target}_{rate_date.isoformat()}",
                        "base_currency": base_code,
                        "target_currency": target,
                        "rate": rates[target],
                        "rate_date": rate_date.isoformat(),
                        "fetched_at": fetched_at.isoformat(),
                    }
                )
        return records
