from __future__ import annotations

import logging
import os
import re
from functools import cache
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlsplit

import duckdb
import yaml
from dotenv import load_dotenv
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    ValidationError,
    field_validator,
    model_validator,
)

from ukam_os_builder.data_sources.abp.abp_exclusions import (
    DEFAULT_ABP_EXCLUDED_LOGICAL_STATUSES,
    normalise_abp_excluded_logical_statuses,
)
from ukam_os_builder.data_sources.ngd.ngd_exclusions import (
    DEFAULT_NGD_EXCLUDED_STEMS,
    normalise_ngd_excluded_stems,
)

logger = logging.getLogger(__name__)


@cache
def _log_duckdb_memory_limit(memory_limit: str) -> None:
    logger.info("Set DuckDB memory limit to %s", memory_limit)


class StrictBaseModel(BaseModel):
    """Base model for strict settings parsing."""

    model_config = ConfigDict(extra="forbid")


class PathSettings(StrictBaseModel):
    """Paths for data directories."""

    work_dir: Path
    downloads_dir: Path
    extracted_dir: Path
    output_dir: Path | str
    parquet_dir: Path | None = None
    schema_path: Path | None = None

    @field_validator("output_dir", mode="before")
    @classmethod
    def _validate_output_dir(cls, value: Path | str) -> Path | str:
        text = str(value)
        if urlsplit(text).scheme in {"s3", "az"}:
            return normalize_cloud_output_path(text)
        return value if "://" in text else Path(value)


class SourceSettings(StrictBaseModel):
    """Source selection for pipeline runtime."""

    type: Literal["ngd", "abp"] = "ngd"


DEFAULT_DOWNLOAD_PARTS = 1
MAX_DOWNLOAD_PARTS = 64


class OSDownloadSettings(StrictBaseModel):
    """OS Data Hub download configuration."""

    package_id: str
    version_id: str
    api_key: SecretStr | None = None
    api_secret: SecretStr | None = None
    connect_timeout_seconds: int = 30
    read_timeout_seconds: int = 300
    download_parts: int = Field(
        default=DEFAULT_DOWNLOAD_PARTS, ge=1, le=MAX_DOWNLOAD_PARTS, strict=True
    )
    selective_zip_members: bool = False
    concurrent_files: int = Field(default=1, ge=1, le=32)
    verify_in_background: bool = False
    skip_non_canonical_ngd: bool = False

    @field_validator("package_id", "version_id")
    @classmethod
    def _validate_non_empty_str(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("must be non-empty")
        return stripped

    @field_validator("api_key", "api_secret", mode="before")
    @classmethod
    def _validate_secret(cls, value: Any) -> Any:
        if value is None:
            return value
        if isinstance(value, str) and not value.strip():
            raise ValueError("must be non-empty")
        return value

    @field_validator("connect_timeout_seconds", "read_timeout_seconds")
    @classmethod
    def _validate_positive_int(cls, value: int) -> int:
        if value <= 0:
            raise ValueError("must be > 0")
        return value


class ProcessingSettings(StrictBaseModel):
    """Data processing configuration."""

    parquet_compression: str = "zstd"
    parquet_compression_level: int = 9
    intermediate_parquet_compression: str | None = None
    intermediate_parquet_compression_level: int | None = None
    sort_output_by_postcode: bool = True
    duckdb_memory_limit: str | None = None
    duckdb_preserve_insertion_order: bool | None = None
    num_chunks: int = 10
    ngd_excluded_stems: list[str] = Field(default_factory=lambda: list(DEFAULT_NGD_EXCLUDED_STEMS))
    ngd_keep_all_columns: bool = False
    ngd_extract_to_disk: bool = Field(default=False, strict=True)
    ngd_extract_pipeline: bool = False
    flatfile_single_pass: Literal["auto", "always", "never"] = "auto"
    abp_excluded_logical_statuses: list[int] = Field(
        default_factory=lambda: list(DEFAULT_ABP_EXCLUDED_LOGICAL_STATUSES)
    )

    @field_validator("num_chunks")
    @classmethod
    def _validate_num_chunks(cls, value: int) -> int:
        if value < 1:
            raise ValueError("must be >= 1")
        return value

    @field_validator("ngd_excluded_stems", mode="before")
    @classmethod
    def _validate_ngd_excluded_stems(cls, value: Any) -> list[str]:
        if isinstance(value, str):
            raise ValueError("must be a list of NGD feature stems")
        return normalise_ngd_excluded_stems(value)

    @field_validator("abp_excluded_logical_statuses", mode="before")
    @classmethod
    def _validate_abp_excluded_logical_statuses(cls, value: Any) -> list[int]:
        if isinstance(value, str):
            raise ValueError("must be a list of ABP logical statuses")
        return normalise_abp_excluded_logical_statuses(value)


class AWSOutputSettings(StrictBaseModel):
    """Non-secret AWS identity and bucket options."""

    region: str | None = None
    profile: str | None = None
    credential_chain: list[Literal["env", "config", "sso", "instance", "process"]] | None = None
    kms_key_id: str | None = None

    @field_validator("region", "profile", "kms_key_id")
    @classmethod
    def _validate_option(cls, value: str | None) -> str | None:
        if value is not None:
            value = value.strip()
            if not value:
                raise ValueError("must be non-empty")
        return value

    @field_validator("credential_chain")
    @classmethod
    def _validate_chain(cls, value: list[str] | None) -> list[str] | None:
        if value == []:
            raise ValueError("must contain at least one credential provider")
        return value


def normalize_cloud_output_path(value: str) -> str:
    path = value.strip().rstrip("/")
    parsed = urlsplit(path)
    if (
        parsed.scheme not in {"s3", "az"}
        or not parsed.netloc
        or parsed.query
        or parsed.fragment
        or parsed.username is not None
        or ":" in parsed.netloc
        or any(character in path for character in "*?[]%\\")
        or any(ord(character) < 32 for character in path)
    ):
        raise ValueError(
            "must be an s3:// or fully qualified az:// path without URI escapes or wildcards"
        )
    segments = parsed.path.lstrip("/").split("/")
    if any(segment in {"", ".", ".."} for segment in segments):
        raise ValueError(
            "must include an explicit output prefix without empty or relative segments"
        )
    if parsed.scheme == "s3":
        if not re.fullmatch(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]", parsed.netloc):
            raise ValueError("must include a valid S3 bucket name")
    elif (
        not re.fullmatch(r"[a-z0-9]{3,24}\.blob\.core\.windows\.net", parsed.netloc)
        or len(segments) < 2
        or not re.fullmatch(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]", segments[0])
    ):
        raise ValueError("must be az://<account>.blob.core.windows.net/<container>/<prefix>")
    return path


class OutputSettings(StrictBaseModel):
    """Optional provider settings; paths.output_dir selects the destination."""

    aws: AWSOutputSettings | None = None


class Settings(StrictBaseModel):
    """Complete application settings."""

    paths: PathSettings
    source: SourceSettings = SourceSettings()
    os_downloads: OSDownloadSettings
    processing: ProcessingSettings
    output: OutputSettings | None = None
    config_path: Path

    @model_validator(mode="after")
    def _validate_provider_options(self) -> Settings:
        if self.output and self.output.aws and urlsplit(str(self.paths.output_dir)).scheme != "s3":
            raise ValueError("output.aws options require an s3:// output_dir")
        return self


class SettingsError(Exception):
    """Error loading or validating settings."""

    def __init__(
        self,
        message: str,
        *,
        validation_error: ValidationError | None = None,
        config_path: Path | None = None,
    ) -> None:
        super().__init__(message)
        self.validation_error = validation_error
        self.config_path = config_path


def _resolve_path(base_dir: Path, path_str: str) -> Path:
    """Resolve a path relative to the config file directory."""
    if "://" in path_str:
        raise SettingsError(
            "Downloads, intermediates and cache must be local paths; use work_dir or output_dir for cloud publication"
        )
    path = Path(path_str)
    if path.is_absolute():
        return path
    return (base_dir / path).resolve()


def resolve_output_path(base_dir: Path, value: str | Path) -> Path | str:
    text = str(value)
    if urlsplit(text).scheme in {"s3", "az"}:
        try:
            return normalize_cloud_output_path(text)
        except ValueError as exc:
            raise SettingsError(f"Invalid output directory: {exc}") from exc
    return text if "://" in text else _resolve_path(base_dir, text)


def resolve_paths(config: dict[str, Any], config_dir: Path) -> dict[str, Path | str | None]:
    """Resolve all runtime paths from config using work_dir defaults and optional overrides."""
    paths_config = config.get("paths", {})
    if not isinstance(paths_config, dict):
        raise SettingsError("paths must be a mapping in config.yaml")

    work_dir_raw = str(paths_config.get("work_dir", "./data"))
    url_base = "://" in work_dir_raw or urlsplit(work_dir_raw).scheme in {"s3", "az"}
    work_dir = _resolve_path(
        config_dir, str(paths_config.get("cache_dir", "./data")) if url_base else work_dir_raw
    )

    defaults = {
        "downloads_dir": work_dir / "downloads",
        "extracted_dir": work_dir / "extracted",
        "parquet_dir": work_dir / "parquet",
        "output_dir": (
            resolve_output_path(config_dir, work_dir_raw.rstrip("/") + "/output")
            if url_base
            else work_dir / "output"
        ),
    }

    raw_overrides = paths_config.get("overrides") or {}
    if not isinstance(raw_overrides, dict):
        raise SettingsError("paths.overrides must be a mapping in config.yaml")

    legacy_keys = ("downloads_dir", "extracted_dir", "parquet_dir", "output_dir")
    illegal_legacy = [key for key in legacy_keys if key in paths_config]
    if illegal_legacy:
        illegal_display = ", ".join(f"paths.{key}" for key in illegal_legacy)
        raise SettingsError(
            f"{illegal_display} are no longer supported. Use paths.overrides instead."
        )

    overrides: dict[str, Path | str] = {}
    for key in defaults:
        value = raw_overrides.get(key)
        if value is not None:
            overrides[key] = (
                resolve_output_path(config_dir, str(value))
                if key == "output_dir"
                else _resolve_path(config_dir, str(value))
            )

    schema_path_value = paths_config.get("schema_path")

    return {
        "work_dir": work_dir,
        "downloads_dir": overrides.get("downloads_dir", defaults["downloads_dir"]),
        "extracted_dir": overrides.get("extracted_dir", defaults["extracted_dir"]),
        "parquet_dir": overrides.get("parquet_dir", defaults["parquet_dir"]),
        "output_dir": overrides.get("output_dir", defaults["output_dir"]),
        "schema_path": (
            _resolve_path(config_dir, str(schema_path_value))
            if schema_path_value is not None
            else None
        ),
    }


def _load_yaml(config_path: Path) -> dict[str, Any]:
    """Load YAML configuration file."""
    if not config_path.exists():
        raise SettingsError(f"Config file not found: {config_path}")

    with open(config_path) as f:
        config = yaml.safe_load(f)

    if not isinstance(config, dict):
        raise SettingsError(f"Invalid config file format: {config_path}")

    return config


def _load_env_vars() -> tuple[str | None, str | None]:
    """Load API credentials from environment variables if available."""
    api_key = os.environ.get("OS_PROJECT_API_KEY")
    api_secret = os.environ.get("OS_PROJECT_API_SECRET")

    return api_key, api_secret


def load_settings(
    config_path: str | Path,
    load_env: bool = True,
    env_path: str | Path | None = None,
) -> Settings:
    """Load settings from YAML config file and environment variables.

    Args:
        config_path: Path to the YAML configuration file.
        load_env: Whether to load .env file (default True).

    Returns:
        Complete Settings object with resolved paths.

    Raises:
        SettingsError: If config file is missing or invalid.
    """
    config_path = Path(config_path).resolve()
    base_dir = config_path.parent

    # Load .env file from the same directory as config
    if load_env:
        env_file = Path(env_path).resolve() if env_path else (base_dir / ".env")
        load_dotenv(env_file)
        if env_file.exists():
            logger.debug("Loaded environment from %s", env_file)

    # Load YAML config
    config = _load_yaml(config_path)

    # Load environment variables (optional)
    api_key, api_secret = _load_env_vars()

    resolved_paths = resolve_paths(config=config, config_dir=base_dir)

    os_config = config.get("os_downloads", {})
    if not isinstance(os_config, dict):
        raise SettingsError("os_downloads must be a mapping in config.yaml")

    settings_payload = {
        **config,
        "paths": resolved_paths,
        "source": config.get("source", {}),
        "os_downloads": {
            **os_config,
            "api_key": api_key,
            "api_secret": api_secret,
        },
        "processing": config.get("processing", {}),
        "config_path": config_path,
    }

    try:
        return Settings.model_validate(settings_payload)
    except ValidationError as exc:
        raise SettingsError(
            "Invalid configuration",
            validation_error=exc,
            config_path=config_path,
        ) from exc


def create_duckdb_connection(
    settings: Settings, *, config: dict[str, Any] | None = None
) -> duckdb.DuckDBPyConnection:
    """Create a DuckDB connection with optional memory limit applied.

    Args:
        settings: Settings object containing processing configuration.
        config: Optional DuckDB connection configuration options.

    Returns:
        DuckDB connection with memory limit applied if configured.
    """
    con = duckdb.connect(config=config or {})

    # Apply memory limit if configured
    if settings.processing.duckdb_memory_limit:
        con.execute(f"SET memory_limit = '{settings.processing.duckdb_memory_limit}'")
        _log_duckdb_memory_limit(settings.processing.duckdb_memory_limit)

    if settings.processing.duckdb_preserve_insertion_order is False:
        con.execute("SET preserve_insertion_order = false")

    return con
