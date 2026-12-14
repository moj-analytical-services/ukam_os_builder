from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Any, Literal

import duckdb
import requests
import yaml

from ukam_os_builder.api.settings import (
    DEFAULT_DOWNLOAD_PARTS,
    OutputSettings,
    PathSettings,
    Settings,
    SettingsError,
    load_settings,
    resolve_paths,
)
from ukam_os_builder.data_sources.abp.abp_exclusions import (
    DEFAULT_ABP_EXCLUDED_LOGICAL_STATUSES,
    format_valid_abp_excluded_logical_statuses,
    parse_abp_excluded_logical_statuses,
)
from ukam_os_builder.data_sources.ngd.ngd_exclusions import (
    DEFAULT_NGD_EXCLUDED_STEMS,
    format_valid_ngd_excluded_stems,
    parse_ngd_excluded_stems,
)
from ukam_os_builder.os_builder.os_hub import _get_manifest_path, format_size, get_package_version
from ukam_os_builder.os_builder.output import build_writer
from ukam_os_builder.os_builder.pipeline_factory import PipelineRunStep
from ukam_os_builder.pipeline import run as run_pipeline
from ukam_os_builder.pipeline import supported_steps_for_source

logger = logging.getLogger(__name__)

SourceType = Literal["ngd", "abp"]


def _default_config() -> dict[str, object]:
    """Return fresh default config values."""
    return {
        "paths": {
            "work_dir": "./data",
            "overrides": {},
        },
        "source": {
            "type": "ngd",
        },
        "os_downloads": {
            "package_id": "",
            "version_id": "",
            "download_parts": DEFAULT_DOWNLOAD_PARTS,
            "selective_zip_members": False,
        },
        "processing": {
            "parquet_compression": "zstd",
            "parquet_compression_level": 9,
            "sort_output_by_postcode": True,
            "num_chunks": 10,
            "ngd_extract_to_disk": False,
            "ngd_excluded_stems": list(DEFAULT_NGD_EXCLUDED_STEMS),
            "abp_excluded_logical_statuses": list(DEFAULT_ABP_EXCLUDED_LOGICAL_STATUSES),
        },
    }


DEFAULT_CONFIG: dict[str, object] = _default_config()


def _collect_output_metadata(
    output_dir: Path, source: SourceType | None = None
) -> tuple[int, int, int]:
    """Return final Parquet file count, record count, and total size in bytes."""
    pattern = f"{source}_for_uk_address_matcher.chunk_*.parquet" if source else "*.parquet"
    output_files = sorted(output_dir.glob(pattern)) if output_dir.exists() else []
    total_size = sum(path.stat().st_size for path in output_files)
    if not output_files:
        return 0, 0, 0

    total_records = 0
    con = duckdb.connect()
    try:
        for output_file in output_files:
            result = con.execute(
                """
                SELECT COALESCE(SUM(row_group_num_rows), 0)
                FROM (
                    SELECT DISTINCT row_group_id, row_group_num_rows
                    FROM parquet_metadata(?)
                )
                """,
                [str(output_file)],
            ).fetchone()
            total_records += int(result[0] if result else 0)
    finally:
        con.close()

    return len(output_files), total_records, total_size


def _format_output_metadata(output_dir: Path, source: SourceType) -> str:
    """Format useful metadata for final address-matcher outputs."""
    file_count, record_count, total_size = _collect_output_metadata(output_dir, source)
    file_pattern = f"{source}_for_uk_address_matcher.chunk_**.parquet"
    if file_count == 0:
        return (
            "Output metadata:\n"
            f"  • File(s): {file_pattern}\n"
            "  • Chunks: none found\n"
            "  • total records: 0\n"
            "  • total size on disk: 0 B"
        )

    return (
        "Output metadata:\n"
        f"  • File(s): {file_pattern}\n"
        f"  • Chunks: {file_count}\n"
        f"  • total records: {record_count:,}\n"
        f"  • total size on disk: {format_size(total_size)} ({total_size:,} bytes)"
    )


def _render_yaml_list(key: str, values: list[object], *, indent: int = 2) -> str:
    prefix = " " * indent
    item_prefix = " " * (indent + 2)
    if not values:
        return f"{prefix}{key}: []\n"

    lines = [f"{prefix}{key}:"]
    for value in values:
        value_text = str(value)
        rendered_value = f'"{value_text}"' if value_text.startswith("*") else value_text
        lines.append(f"{item_prefix}- {rendered_value}")
    return "\n".join(lines) + "\n"


def _format_cloud_output_metadata(settings: Settings) -> str:
    destination = build_writer(settings, settings.source.type)
    manifest = destination.completed_manifest()
    if manifest is None:
        raise SettingsError("Cloud output has no completion manifest")
    total_rows = sum(chunk.rows for chunk in manifest.chunks)
    total_size = sum(chunk.size_bytes for chunk in manifest.chunks)
    return (
        "Output metadata:\n"
        f"  Destination: {destination.location}\n"
        f"  Chunks: {len(manifest.chunks)}\n"
        f"  total records: {total_rows:,}\n"
        f"  total object size: {format_size(total_size)} ({total_size:,} bytes)"
    )


def render_annotated_config(config: dict[str, object]) -> str:
    """Render config YAML with explanatory comments."""
    paths = config["paths"]
    paths_yaml = yaml.safe_dump({"paths": paths}, sort_keys=False)
    os_downloads = config["os_downloads"]
    processing = config["processing"]
    ngd_excluded_stems = parse_ngd_excluded_stems(processing.get("ngd_excluded_stems"))
    abp_excluded_logical_statuses = parse_abp_excluded_logical_statuses(
        processing.get("abp_excluded_logical_statuses")
    )
    ngd_excluded_stems_yaml = _render_yaml_list(
        "ngd_excluded_stems",
        ngd_excluded_stems,
    )
    abp_excluded_logical_statuses_yaml = _render_yaml_list(
        "abp_excluded_logical_statuses",
        abp_excluded_logical_statuses,
    )

    duckdb_memory_limit = processing.get("duckdb_memory_limit")
    duckdb_memory_limit_line = (
        f'  duckdb_memory_limit: "{duckdb_memory_limit}"\n'
        if duckdb_memory_limit
        else '  # duckdb_memory_limit: "8GB"\n'
    )
    output_yaml = ""
    if config.get("output") is not None:
        output = OutputSettings.model_validate(config["output"])
        output_yaml = (
            "\n# Optional provider settings; destination is selected by paths\n"
            + yaml.safe_dump(
                {"output": output.model_dump(exclude_none=True)},
                sort_keys=False,
            )
        )

    return (
        "# UKAM OS Builder Configuration\n"
        "# Local paths are relative to this config file unless absolute\n"
        "# work_dir may be a local directory or an s3:// or az:// base\n"
        "# A cloud base publishes final files under <base>/output; processing stays local\n"
        "# Optional paths.cache_dir controls local processing for a cloud base (default ./data)\n"
        "# Optional paths.overrides.output_dir selects an exact local or cloud destination\n"
        f"{paths_yaml}\n"
        "source:\n"
        "  # Source dataset to process: ngd or abp\n"
        f"  type: {config['source']['type']}\n\n"
        "# OS Data Hub download settings\n"
        "# Data package and version IDs are mandatory and taken from OS Data Hub\n"
        "# API docs: https://api.os.uk/downloads/v1\n"
        "os_downloads:\n"
        "  # Data package ID from OS Data Hub\n"
        f'  package_id: "{os_downloads["package_id"]}"\n'
        "  # Version ID (update this when new data is released)\n"
        f'  version_id: "{os_downloads["version_id"]}"\n'
        "  # NGD only. Fetch selected CSVs and verify CRC32 during disk extraction instead of ZIP MD5.\n"
        f"  selective_zip_members: {str(os_downloads.get('selective_zip_members', False)).lower()}\n"
        "  # Concurrent HTTP byte ranges per ZIP or shared across selected members (1 = sequential).\n"
        f"  download_parts: {os_downloads.get('download_parts', DEFAULT_DOWNLOAD_PARTS)}\n\n"
        "# Processing options\n"
        "processing:\n"
        "  # Opt in to parallel NGD extraction to temporary CSVs (enabling this will require substantially more temporary disk space)\n"
        f"  ngd_extract_to_disk: {str(processing.get('ngd_extract_to_disk', False)).lower()}\n"
        "  # Parquet compression codec for intermediate/final files\n"
        f"  parquet_compression: {processing['parquet_compression']}\n"
        "  # Compression level (higher usually means smaller files but slower writes)\n"
        f"  parquet_compression_level: {processing['parquet_compression_level']}\n"
        "  # Sort each output chunk by postcode and unique_id before writing\n"
        f"  sort_output_by_postcode: {str(processing['sort_output_by_postcode']).lower()}\n\n"
        "  # DuckDB memory limit (optional)\n"
        "  # If set, limits how much RAM DuckDB can use (e.g., '4GB', '500MB')\n"
        "  # If not set, DuckDB uses its default memory strategy\n"
        f"{duckdb_memory_limit_line}\n"
        "  # Number of chunks to split flatfile processing into (default: 10)\n"
        "  # Use higher values for very large canonical files or lower memory usage\n"
        f"  num_chunks: {processing['num_chunks']}\n\n"
        "  # NGD feature stems to exclude from pipeline processing\n"
        "  # (Historic addresses are excluded by default)\n"
        f"  # Valid values: {format_valid_ngd_excluded_stems()}\n"
        f"{ngd_excluded_stems_yaml}\n"
        "  # ABP LPI logical statuses to exclude from flatfile processing\n"
        "  # (Logical status 8 is excluded by default)\n"
        f"  # Valid values: {format_valid_abp_excluded_logical_statuses()} "
        "(1=approved, 3=alternative, 6=provisional, 8=historic)\n"
        f"{abp_excluded_logical_statuses_yaml}"
        f"{output_yaml}"
    )


def load_existing_defaults(config_path: Path) -> dict[str, object]:
    """Load existing config as defaults, merged with built-in defaults."""
    defaults = _default_config()
    if not config_path.exists():
        return defaults

    with open(config_path) as f:
        loaded = yaml.safe_load(f) or {}

    merged = defaults | loaded
    loaded_paths = loaded.get("paths") if isinstance(loaded.get("paths"), dict) else {}
    merged["paths"] = {
        **loaded_paths,
        "work_dir": loaded_paths.get("work_dir", defaults["paths"]["work_dir"]),
        "overrides": dict(loaded_paths.get("overrides") or {}),
    }
    merged["source"] = {**defaults["source"], **(loaded.get("source") or {})}
    merged["os_downloads"] = {
        **defaults["os_downloads"],
        **(loaded.get("os_downloads") or {}),
    }
    merged["processing"] = {
        **defaults["processing"],
        **(loaded.get("processing") or {}),
    }
    return merged


def write_env_file(
    path: Path,
    overwrite: bool = False,
    api_key: str | None = None,
    api_secret: str | None = None,
) -> bool:
    """Write .env file with credential placeholders.

    Returns True if file was written, False if skipped.
    """
    if path.exists() and not overwrite:
        return False

    # If either API key or secret are not provided, error the pipeline
    if (api_key and not api_secret) or (api_secret and not api_key):
        raise ValueError("Both 'api_key' and 'api_secret' must be provided together.")

    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "# OS Data Hub API credentials\n"
        f"OS_PROJECT_API_KEY={api_key or 'your_api_key_here'}\n"
        f"OS_PROJECT_API_SECRET={api_secret or 'your_api_secret_here'}\n",
        encoding="utf-8",
    )
    return True


def write_config_and_env(
    config: dict[str, object],
    config_out: str | Path,
    env_out: str | Path = ".env",
    *,
    overwrite_env: bool = False,
    write_env: bool = True,
    api_key: str | None = None,
    api_secret: str | None = None,
) -> tuple[Path, Path, bool]:
    """Write provided config plus .env template to disk."""
    config_out_path = Path(config_out).resolve()
    env_out_path = Path(env_out).resolve()

    config_out_path.parent.mkdir(parents=True, exist_ok=True)
    config_text = render_annotated_config(config)
    config_out_path.write_text(config_text, encoding="utf-8")
    env_written = False
    if write_env:
        env_written = write_env_file(
            env_out_path,
            overwrite=overwrite_env,
            api_key=api_key,
            api_secret=api_secret,
        )

    logger.info(f"Wrote config for '{config['source']['type']}' to {config_out_path}")
    if write_env and env_written:
        logger.info(f"Wrote .env template to {env_out_path}")
    elif write_env:
        logger.info(
            f".env file already exists at {env_out_path} and was not overwritten. "
            "Set overwrite_env=True to overwrite it.",
        )
    else:
        logger.info("Skipped writing .env file")

    return config_out_path, env_out_path, env_written


def create_config_and_env(
    config_out: str | Path,
    env_out: str | Path = ".env",
    *,
    package_id: str,
    version_id: str,
    source: SourceType,
    overwrite_env: bool = False,
    paths: dict[str, Any] | None = None,
    processing: dict[str, Any] | None = None,
    output: dict[str, Any] | OutputSettings | None = None,
    ngd_excluded_stems: list[str] | None = None,
    abp_excluded_logical_statuses: list[int] | None = None,
    api_key: str | None = None,
    api_secret: str | None = None,
) -> tuple[Path, Path, bool]:
    """Create config.yaml and .env template programmatically."""
    if not package_id or not package_id.strip():
        raise ValueError("package_id is required")
    if not version_id or not version_id.strip():
        raise ValueError("version_id is required")

    config_out_path = Path(config_out).resolve()
    config = load_existing_defaults(config_out_path)

    config["source"]["type"] = source
    config["os_downloads"]["package_id"] = package_id.strip()
    config["os_downloads"]["version_id"] = version_id.strip()

    if paths:
        config["paths"] = {**config["paths"], **paths}
    if processing:
        config["processing"] = {**config["processing"], **processing}
    if output is not None:
        config["output"] = (
            OutputSettings.model_validate(output).model_dump(exclude_none=True) if output else None
        )
    if ngd_excluded_stems is not None:
        config["processing"]["ngd_excluded_stems"] = parse_ngd_excluded_stems(ngd_excluded_stems)
    if abp_excluded_logical_statuses is not None:
        config["processing"]["abp_excluded_logical_statuses"] = parse_abp_excluded_logical_statuses(
            abp_excluded_logical_statuses
        )

    return write_config_and_env(
        config=config,
        config_out=config_out_path,
        env_out=env_out,
        overwrite_env=overwrite_env,
        api_key=api_key,
        api_secret=api_secret,
    )


def apply_run_overrides(
    settings: Settings,
    *,
    source: SourceType | None = None,
    package_id: str | None = None,
    version_id: str | None = None,
    work_dir: str | Path | None = None,
    downloads_dir: str | Path | None = None,
    extracted_dir: str | Path | None = None,
    output_dir: str | Path | None = None,
    schema_path: str | Path | None = None,
    num_chunks: int | None = None,
    duckdb_memory_limit: str | None = None,
    parquet_compression: str | None = None,
    parquet_compression_level: int | None = None,
    ngd_excluded_stems: str | list[str] | None = None,
    abp_excluded_logical_statuses: str | list[int] | None = None,
) -> None:
    """Apply runtime overrides to loaded settings."""
    if source:
        settings.source.type = source

    if package_id:
        settings.os_downloads.package_id = package_id
    if version_id:
        settings.os_downloads.version_id = version_id

    if any(
        value is not None
        for value in [work_dir, downloads_dir, extracted_dir, output_dir, schema_path]
    ):
        overrides = (
            {}
            if work_dir
            else {
                name: str(getattr(settings.paths, name))
                for name in ["downloads_dir", "extracted_dir", "parquet_dir", "output_dir"]
                if getattr(settings.paths, name) is not None
            }
        )
        overrides.update(
            {
                name: str(value)
                for name, value in [
                    ("downloads_dir", downloads_dir),
                    ("extracted_dir", extracted_dir),
                    ("output_dir", output_dir),
                ]
                if value is not None
            }
        )
        path_config = {
            "work_dir": str(work_dir if work_dir is not None else settings.paths.work_dir),
            "cache_dir": str(settings.paths.work_dir),
            "overrides": overrides,
            "schema_path": str(schema_path or settings.paths.schema_path)
            if schema_path or settings.paths.schema_path
            else None,
        }
        settings.paths = PathSettings.model_validate(
            resolve_paths({"paths": path_config}, Path.cwd())
        )
        if not isinstance(
            settings.paths.output_dir, str
        ) or not settings.paths.output_dir.startswith("s3://"):
            settings.output = None

    if num_chunks is not None:
        if num_chunks < 1:
            raise SettingsError("--num-chunks must be >= 1")
        settings.processing.num_chunks = num_chunks

    if duckdb_memory_limit:
        settings.processing.duckdb_memory_limit = duckdb_memory_limit

    if parquet_compression:
        settings.processing.parquet_compression = parquet_compression

    if parquet_compression_level is not None:
        settings.processing.parquet_compression_level = parquet_compression_level

    if ngd_excluded_stems is not None:
        settings.processing.ngd_excluded_stems = parse_ngd_excluded_stems(ngd_excluded_stems)

    if abp_excluded_logical_statuses is not None:
        settings.processing.abp_excluded_logical_statuses = parse_abp_excluded_logical_statuses(
            abp_excluded_logical_statuses
        )


def run_from_config(
    config_path: str | Path,
    *,
    step: PipelineRunStep = "all",
    source: SourceType | None = None,
    env_file: str | Path | None = None,
    overwrite: bool | None = None,
    force: bool | None = None,
    list_only: bool = False,
    package_id: str | None = None,
    version_id: str | None = None,
    work_dir: str | Path | None = None,
    downloads_dir: str | Path | None = None,
    extracted_dir: str | Path | None = None,
    output_dir: str | Path | None = None,
    schema_path: str | Path | None = None,
    num_chunks: int | None = None,
    duckdb_memory_limit: str | None = None,
    parquet_compression: str | None = None,
    parquet_compression_level: int | None = None,
    ngd_excluded_stems: str | list[str] | None = None,
    abp_excluded_logical_statuses: str | list[int] | None = None,
    api_key: str | None = None,
    api_secret: str | None = None,
    check_api: bool = True,
) -> Any:
    """Load settings from config, apply overrides, and run the pipeline."""
    if list_only and step not in {"download", "all"}:
        raise ValueError("--list-only can only be used with --step download or --step all")

    if (api_key and not api_secret) or (api_secret and not api_key):
        raise ValueError("Both '--api-key' and '--api-secret' must be provided together.")

    config_path = Path(config_path).resolve()

    if api_key and api_secret:
        os.environ["OS_PROJECT_API_KEY"] = api_key
        os.environ["OS_PROJECT_API_SECRET"] = api_secret

    settings = load_settings(config_path, load_env=True, env_path=env_file)

    apply_run_overrides(
        settings,
        source=source,
        package_id=package_id,
        version_id=version_id,
        work_dir=work_dir,
        downloads_dir=downloads_dir,
        extracted_dir=extracted_dir,
        output_dir=output_dir,
        schema_path=schema_path,
        num_chunks=num_chunks,
        duckdb_memory_limit=duckdb_memory_limit,
        parquet_compression=parquet_compression,
        parquet_compression_level=parquet_compression_level,
        ngd_excluded_stems=ngd_excluded_stems,
        abp_excluded_logical_statuses=abp_excluded_logical_statuses,
    )
    logger.info("Resolved work_dir: %s", settings.paths.work_dir)
    source_type = settings.source.type
    if step != "all":
        supported_steps = supported_steps_for_source(source_type)
        if step not in supported_steps:
            valid_steps = ", ".join([*sorted(supported_steps), "all"])
            raise ValueError(
                f"--step {step} is not valid for source {source_type}. Valid steps: {valid_steps}"
            )

    has_api_key = bool(os.environ.get("OS_PROJECT_API_KEY"))
    if check_api and has_api_key:
        try:
            get_package_version(settings)
        except requests.exceptions.RequestException as exc:
            if list_only:
                raise
            logger.warning(
                "Could not reach OS Data Hub during API preflight (%s). "
                "Continuing so local downloads can be used if available.",
                exc.__class__.__name__,
            )

    overwrite_effective = overwrite if overwrite is not None else bool(force)
    run_pipeline(step=step, settings=settings, force=overwrite_effective, list_only=list_only)

    completion_message = (
        "✅ Pipeline run completed\n\n"
        "Where you need to look:\n"
        "  • downloads_dir (raw OS Hub extracts): %s%s\n"
        "  • output_dir (final files for address matcher): %s%s"
    )
    if step in {"all", "flatfile"} and not list_only:
        destination = build_writer(settings, source_type)
        completion_message += "\n\n" + (
            _format_cloud_output_metadata(settings)
            if destination.is_remote
            else _format_output_metadata(Path(destination.location), source_type)
        )

    logger.info(
        completion_message,
        str(settings.paths.downloads_dir),
        "",
        str(settings.paths.output_dir),
        "",
    )

    _get_manifest_path(settings)

    return settings
