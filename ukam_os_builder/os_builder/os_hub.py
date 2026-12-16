from __future__ import annotations

import hashlib
import logging
import os
import tempfile
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path
from threading import Event
from typing import Any, BinaryIO
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

import requests

from ukam_os_builder.api.settings import DEFAULT_DOWNLOAD_PARTS, Settings
from ukam_os_builder.data_sources.ngd.ngd_exclusions import (
    get_configured_ngd_excluded_stems,
    ngd_file_matches_excluded_stem,
)

logger = logging.getLogger(__name__)

API_BASE_URL = "https://api.os.uk/downloads/v1"


def _should_skip_ngd_download(filename: str, settings: object) -> bool:
    """Return True if *filename* matches configured NGD feature exclusions."""
    source_type = getattr(getattr(settings, "source", None), "type", "")
    if source_type != "ngd":
        return False
    return ngd_file_matches_excluded_stem(
        filename,
        get_configured_ngd_excluded_stems(settings),
    )


DEFAULT_CHUNK_SIZE = 1024 * 1024 * 20  # 20 MiB
DEFAULT_CONNECT_TIMEOUT_SECONDS = 30
DEFAULT_READ_TIMEOUT_SECONDS = 300
MIN_PARALLEL_DOWNLOAD_SIZE = 16 * 1024 * 1024
RANGE_READ_SIZE = 1024 * 1024
RANGE_ATTEMPTS = 3


class _RangesUnsupported(Exception):
    """The server returned a whole file in response to a Range request."""


class _RetryableRangeError(Exception):
    """A transient response interrupted a byte range."""


@dataclass
class DownloadItem:
    """Information about a downloadable file."""

    filename: str
    url: str
    size: int
    md5: str | None


def format_size(size_bytes: int) -> str:
    """Format file size in human-readable format."""
    for unit in ["B", "KB", "MB", "GB", "TB"]:
        if size_bytes < 1024.0:
            return f"{size_bytes:.2f} {unit}"
        size_bytes /= 1024.0
    return f"{size_bytes:.2f} PB"


def _add_key_param(url: str, api_key: str) -> str:
    """Add API key as query parameter to URL."""
    parts = urlparse(url)
    params = [
        (k, v) for (k, v) in parse_qsl(parts.query, keep_blank_values=True) if k.lower() != "key"
    ]
    params.append(("key", api_key))
    return urlunparse(parts._replace(query=urlencode(params)))


def _secret_value(value: Any) -> str:
    """Extract plain value from pydantic SecretStr or plain strings."""
    getter = getattr(value, "get_secret_value", None)
    if callable(getter):
        return str(getter())
    return "" if value is None else str(value)


def _require_api_key(settings: Any) -> str:
    """Read and validate API key from settings object."""
    api_key = _secret_value(getattr(settings.os_downloads, "api_key", None)).strip()
    if not api_key:
        raise ValueError(
            "OS_PROJECT_API_KEY not found in environment. "
            "Create a .env file with OS_PROJECT_API_KEY=<your-key> to use the download step."
        )
    return api_key


def _find_existing_download_archives(downloads_dir: Path) -> list[Path]:
    """Find existing local archives that can be used for extract step."""
    if not downloads_dir.exists():
        return []
    return sorted(downloads_dir.glob("*.zip"))


def get_package_version(settings: Any) -> dict:
    """Fetch package version metadata from the OS Data Hub API."""
    package_id = settings.os_downloads.package_id
    version_id = settings.os_downloads.version_id
    api_key = _require_api_key(settings)

    url = f"{API_BASE_URL}/dataPackages/{package_id}/versions/{version_id}"
    headers = {"key": api_key}
    connect_timeout = getattr(
        settings.os_downloads,
        "connect_timeout_seconds",
        DEFAULT_CONNECT_TIMEOUT_SECONDS,
    )
    read_timeout = getattr(
        settings.os_downloads,
        "read_timeout_seconds",
        DEFAULT_READ_TIMEOUT_SECONDS,
    )

    logger.debug("Fetching package metadata from %s", url)
    response = requests.get(url, headers=headers, timeout=(connect_timeout, read_timeout))
    response.raise_for_status()

    return response.json()


def list_downloads(metadata: dict) -> list[DownloadItem]:
    """Extract list of downloadable files from package metadata."""
    downloads = metadata.get("downloads", [])
    items = []

    for file_info in downloads:
        items.append(
            DownloadItem(
                filename=file_info.get("fileName", "unknown"),
                url=file_info.get("url", ""),
                size=file_info.get("size", 0),
                md5=file_info.get("md5"),
            )
        )

    return items


def print_download_summary(metadata: dict, items: list[DownloadItem], api_key: str) -> None:
    """Print a summary of available downloads."""
    print("=" * 80)
    print(f"Data Package: {metadata.get('dataPackage', {}).get('name', 'N/A')}")
    print(f"Version ID: {metadata.get('id', 'N/A')}")
    print(f"Created: {metadata.get('createdOn', 'N/A')}")
    print(f"Supply Type: {metadata.get('supplyType', 'N/A')}")
    print(f"Format: {metadata.get('format', 'N/A')}")
    print("=" * 80)
    print()

    if not items:
        print("No downloadable files found.")
        return

    print(f"Available Files ({len(items)}):")
    print()

    total_size = 0
    for i, item in enumerate(items, 1):
        total_size += item.size
        download_url = _add_key_param(item.url, api_key) if item.url else "N/A"

        print(f"{i}. {item.filename}")
        print(f"   Size: {format_size(item.size)} ({item.size:,} bytes)")
        print(f"   MD5:  {item.md5 or 'N/A'}")
        print(f"   URL:  {download_url}")
        print()

    print("=" * 80)
    print(f"Total Size: {format_size(total_size)} ({total_size:,} bytes)")
    print("=" * 80)


def _calculate_md5(file_path: Path) -> str:
    """Calculate MD5 hash of a file."""
    md5_hash = hashlib.md5(usedforsecurity=False)
    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(RANGE_READ_SIZE), b""):
            md5_hash.update(chunk)
    return md5_hash.hexdigest()


def _download_range(
    url: str,
    part_path: Path,
    start: int,
    end: int,
    total_size: int,
    timeout: tuple[int, int],
    stop: Event,
) -> None:
    with part_path.open("r+b") as output:
        output.seek(start)
        _stream_range(url, output, start, end, total_size, timeout, stop)


def _stream_range(
    url: str,
    output: BinaryIO,
    start: int,
    end: int,
    total_size: int,
    timeout: tuple[int, int],
    stop: Event,
    refresh: Callable[[str], str] | None = None,
) -> None:
    """Write a validated remote range at the current output position, resuming on retry."""
    offset = start
    with requests.Session() as session:
        for attempt in range(RANGE_ATTEMPTS):
            if stop.is_set():
                return
            try:
                headers = {"Range": f"bytes={offset}-{end}", "Accept-Encoding": "identity"}
                with session.get(url, headers=headers, stream=True, timeout=timeout) as response:
                    status = response.status_code
                    if status == 200:
                        raise _RangesUnsupported
                    if status in {401, 403} and refresh is not None:
                        url = refresh(url)
                        raise _RetryableRangeError(f"HTTP {status} (refreshed redirect)")
                    if status in {429, 500, 502, 503, 504}:
                        raise _RetryableRangeError(f"HTTP {status}")
                    if status != 206:
                        raise ValueError(f"Unexpected HTTP {status} for range {offset}-{end}")
                    content_range = response.headers.get("Content-Range", "")
                    if content_range.strip() != f"bytes {offset}-{end}/{total_size}":
                        raise ValueError(f"Unexpected Content-Range for bytes {offset}-{end}")
                    encoding = response.headers.get("Content-Encoding", "identity")
                    if encoding.lower() != "identity":
                        raise ValueError(f"Unexpected Content-Encoding for bytes {offset}-{end}")
                    for chunk in response.iter_content(chunk_size=RANGE_READ_SIZE):
                        if stop.is_set():
                            return
                        if len(chunk) > end + 1 - offset:
                            raise ValueError(f"Response exceeded range {start}-{end}")
                        output.write(chunk)
                        offset += len(chunk)
                if offset == end + 1:
                    return
                raise _RetryableRangeError("incomplete response body")
            except (requests.exceptions.RequestException, _RetryableRangeError) as exc:
                if offset == end + 1:
                    return
                if attempt == RANGE_ATTEMPTS - 1:
                    # Requests exceptions can include the API key or signed download URL.
                    reason = (
                        str(exc) if isinstance(exc, _RetryableRangeError) else type(exc).__name__
                    )
                    raise OSError(f"Download failed for bytes {offset}-{end}: {reason}") from None
                if stop.wait(2**attempt):
                    return


def _download_file_in_parts(
    url: str,
    dest_path: Path,
    expected_size: int,
    expected_md5: str,
    parts: int,
    timeout: tuple[int, int],
) -> None:
    # Each worker writes to a distinct region. The final filename is only used
    # after the complete set of ranges has passed verification.
    parts = min(parts, expected_size)
    file_descriptor, temporary_name = tempfile.mkstemp(
        prefix=f".{dest_path.name}.", suffix=".part", dir=dest_path.parent
    )
    part_path = Path(temporary_name)
    try:
        with os.fdopen(file_descriptor, "wb") as output:
            output.truncate(expected_size)
        stop = Event()
        logger.info("Downloading %s in %d parallel HTTP ranges", dest_path.name, parts)
        with ThreadPoolExecutor(max_workers=parts) as executor:
            try:
                jobs = [
                    executor.submit(
                        _download_range,
                        url,
                        part_path,
                        part * expected_size // parts,
                        (part + 1) * expected_size // parts - 1,
                        expected_size,
                        timeout,
                        stop,
                    )
                    for part in range(parts)
                ]
                for job in as_completed(jobs):
                    job.result()
            finally:
                stop.set()

        actual_md5 = _calculate_md5(part_path)
        if actual_md5 != expected_md5:
            raise ValueError(
                f"MD5 mismatch for {dest_path.name}: expected {expected_md5}, got {actual_md5}"
            )
        part_path.replace(dest_path)
    finally:
        part_path.unlink(missing_ok=True)


def download_file(
    url: str,
    dest_path: Path,
    api_key: str,
    expected_md5: str | None = None,
    force: bool = False,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    connect_timeout_seconds: int = DEFAULT_CONNECT_TIMEOUT_SECONDS,
    read_timeout_seconds: int = DEFAULT_READ_TIMEOUT_SECONDS,
    session: requests.Session | None = None,
    *,
    expected_size: int | None = None,
    parts: int = 1,
) -> bool:
    """Download with streaming and checksum verification.

    Large ZIPs with known size and MD5 can use multiple byte ranges. If the
    server ignores range requests, use the normal whole-file transfer.
    """
    if dest_path.exists() and not force:
        if expected_md5:
            actual_md5 = _calculate_md5(dest_path)
            if actual_md5 == expected_md5:
                logger.info("File already exists with matching MD5: %s", dest_path.name)
                return False
            logger.warning("MD5 mismatch for existing file, re-downloading: %s", dest_path.name)
        else:
            logger.info("File already exists: %s", dest_path.name)
            return False

    dest_path.parent.mkdir(parents=True, exist_ok=True)
    part_path = dest_path.with_suffix(dest_path.suffix + ".part")
    download_url = _add_key_param(url, api_key)
    timeout = (connect_timeout_seconds, read_timeout_seconds)

    if (
        parts > 1
        and dest_path.suffix.lower() == ".zip"
        and expected_md5
        and isinstance(expected_size, int)
        and expected_size >= MIN_PARALLEL_DOWNLOAD_SIZE
    ):
        try:
            _download_file_in_parts(
                download_url, dest_path, expected_size, expected_md5, parts, timeout
            )
        except _RangesUnsupported:
            logger.info(
                "Server ignored HTTP ranges for %s. Downloading the whole file.", dest_path.name
            )
        else:
            logger.info("Downloaded: %s (%s)", dest_path.name, format_size(expected_size))
            return True

    logger.info("Downloading %s...", dest_path.name)

    sess = session or requests.Session()
    response = sess.get(
        download_url,
        stream=True,
        timeout=timeout,
    )
    try:
        response.raise_for_status()

        total_size = int(response.headers.get("content-length", 0))
        downloaded = 0
        next_log = 10 * 1024 * 1024

        md5_hash = hashlib.md5(usedforsecurity=False) if expected_md5 else None
        with open(part_path, "wb", buffering=chunk_size) as f:
            for chunk in response.iter_content(chunk_size=chunk_size):
                if not chunk:
                    continue
                f.write(chunk)
                if md5_hash:
                    md5_hash.update(chunk)
                downloaded += len(chunk)

                if total_size and downloaded >= next_log:
                    pct = 100 * downloaded / total_size
                    logger.info(
                        "  Progress: %d/%d MB (%.1f%%)",
                        downloaded // (1024 * 1024),
                        total_size // (1024 * 1024),
                        pct,
                    )
                    next_log += 10 * 1024 * 1024
    finally:
        response.close()

    if expected_md5:
        actual_md5 = md5_hash.hexdigest()  # type: ignore[union-attr]
        if actual_md5 != expected_md5:
            part_path.unlink(missing_ok=True)
            raise ValueError(
                f"MD5 mismatch for {dest_path.name}: expected {expected_md5}, got {actual_md5}"
            )

    part_path.rename(dest_path)
    logger.info("Downloaded: %s (%s)", dest_path.name, format_size(downloaded))

    return True


def _use_existing_archives_or_raise(
    settings: Any,
    reason: str,
    original_exc: Exception,
) -> list[Path]:
    """Fall back to existing local archives, or re-raise with a helpful message."""
    downloads_dir = settings.paths.downloads_dir
    if (
        getattr(settings.os_downloads, "selective_zip_members", False)
        and settings.source.type == "ngd"
    ):
        from ukam_os_builder.os_builder.selective_download import selected_members

        cached = selected_members(settings)
        if cached:
            logger.warning("%s. Reusing cached NGD members without contacting OS.", reason)
            return [downloads_dir / member.filename for member in cached]
    existing_archives = _find_existing_download_archives(downloads_dir)
    if existing_archives:
        logger.warning(
            "%s; using %d existing archive(s) in %s and skipping download "
            "(MD5 verification against the OS Data Hub will be skipped).",
            reason,
            len(existing_archives),
            downloads_dir,
        )
        return existing_archives

    raise ValueError(
        f"{reason}. No local zip files were found in {downloads_dir}, "
        "so download cannot be skipped."
    ) from original_exc


def run_download_step(
    settings: Any,
    force: bool = False,
    list_only: bool = False,
) -> list[Path]:
    """Run the OS Data Hub download step for any compatible settings object."""
    downloads_dir = settings.paths.downloads_dir

    try:
        api_key = _require_api_key(settings)
    except ValueError as exc:
        if list_only:
            raise
        return _use_existing_archives_or_raise(
            settings,
            reason="No API key found",
            original_exc=exc,
        )

    logger.info("Fetching package metadata...")
    try:
        metadata = get_package_version(settings)
    except (requests.exceptions.RequestException, OSError) as exc:
        if list_only:
            raise
        return _use_existing_archives_or_raise(
            settings,
            reason=f"Could not reach OS Data Hub ({exc.__class__.__name__})",
            original_exc=exc,
        )
    items = list_downloads(metadata)

    if list_only:
        print_download_summary(metadata, items, api_key)
        return []

    downloads_dir.mkdir(parents=True, exist_ok=True)

    connect_timeout = getattr(
        settings.os_downloads,
        "connect_timeout_seconds",
        DEFAULT_CONNECT_TIMEOUT_SECONDS,
    )
    read_timeout = getattr(
        settings.os_downloads,
        "read_timeout_seconds",
        DEFAULT_READ_TIMEOUT_SECONDS,
    )
    parts = getattr(settings.os_downloads, "download_parts", DEFAULT_DOWNLOAD_PARTS)

    downloaded: list[Path] = []
    if (
        getattr(settings.os_downloads, "selective_zip_members", False)
        and settings.source.type == "ngd"
    ):
        from ukam_os_builder.os_builder.selective_download import download_members, manifest_path

        archives = [
            item
            for item in items
            if item.filename.lower().endswith(".zip")
            and not _should_skip_ngd_download(item.filename, settings)
        ]
        try:
            downloaded = download_members(settings, archives, api_key, force=force)
        except _RangesUnsupported:
            logger.info("Selective download unavailable, falling back to full ZIPs.")
            manifest_path(settings).unlink(missing_ok=True)
        else:
            items = [item for item in items if not item.filename.lower().endswith(".zip")]

    session = requests.Session()
    try:
        for item in items:
            if not item.url:
                logger.warning("No URL for %s, skipping", item.filename)
                continue

            if _should_skip_ngd_download(item.filename, settings):
                logger.info("Skipping excluded NGD file: %s", item.filename)
                continue

            dest_path = downloads_dir / item.filename
            was_downloaded = download_file(
                url=item.url,
                dest_path=dest_path,
                api_key=api_key,
                expected_md5=item.md5,
                force=force,
                connect_timeout_seconds=connect_timeout,
                read_timeout_seconds=read_timeout,
                session=session,
                expected_size=item.size,
                parts=parts,
            )

            if was_downloaded or dest_path.exists():
                downloaded.append(dest_path)
    finally:
        session.close()

    logger.info("Download complete: %d file(s)", len(downloaded))
    return downloaded


def _get_manifest_path(settings: Settings) -> Path | None:
    downloads_dir = settings.paths.downloads_dir.resolve()
    source_type = settings.source.type  # "abp" | "ngd"

    if source_type == "abp":
        candidates = list(downloads_dir.glob("*-Order_Details.txt"))
        if not candidates:
            logger.info("➡️ Manifest (ABP order details) not found. Check: %s", downloads_dir)
            return None

        manifest = max(candidates, key=lambda p: p.stat().st_mtime).resolve()

        if len(candidates) > 1:
            logger.warning(
                "Multiple ABP manifests found in %s. Using newest: %s",
                downloads_dir,
                manifest,
            )

        logger.info("➡️ Manifest (ABP order details): %s", manifest)
        return manifest

    elif source_type == "ngd":
        candidates = list(
            downloads_dir.glob("*_orderSummary.json")
        )  # adjust if it's "*.orderSummary.json"
        if not candidates:
            logger.info("➡️ Manifests (NGD order summaries) not found. Check: %s", downloads_dir)
            return None

        built_candidates = list(downloads_dir.glob("*builtaddress*_orderSummary.json"))
        built_manifest = (
            max(built_candidates, key=lambda p: p.stat().st_mtime).resolve()
            if built_candidates
            else None
        )

        logger.info(
            "➡️ Manifests (NGD order summaries): %s (%d files)\n"
            "    ↳ Built address order summary: %s",
            downloads_dir,
            len(candidates),
            built_manifest if built_manifest else "(not found)",
        )

        return downloads_dir

    logger.warning("Unknown source type %r. No manifest lookup performed.", source_type)
    return None
