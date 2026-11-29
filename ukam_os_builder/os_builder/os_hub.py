from __future__ import annotations

import hashlib
import io
import json
import logging
import os
import struct
import tempfile
import zipfile
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path
from threading import Event
from typing import Any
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
    if ngd_file_matches_excluded_stem(
        filename,
        get_configured_ngd_excluded_stems(settings),
    ):
        return True
    os_downloads = getattr(settings, "os_downloads", None)
    if getattr(os_downloads, "skip_non_canonical_ngd", False) and filename.lower().endswith(".zip"):
        from ukam_os_builder.data_sources.ngd.to_flatfile import FEATURE_TYPE_BY_STEM

        if Path(filename).stem.lower() not in FEATURE_TYPE_BY_STEM:
            return True
    return False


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
    offset = start
    with requests.Session() as session, part_path.open("r+b") as output:
        output.seek(start)
        for attempt in range(RANGE_ATTEMPTS):
            if stop.is_set():
                return
            try:
                headers = {"Range": f"bytes={offset}-{end}", "Accept-Encoding": "identity"}
                with session.get(url, headers=headers, stream=True, timeout=timeout) as response:
                    status = response.status_code
                    if status == 200:
                        raise _RangesUnsupported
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
    downloads_dir: Path,
    reason: str,
    original_exc: Exception,
) -> list[Path]:
    """Fall back to existing local archives, or re-raise with a helpful message."""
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


_ZIP_LOCAL_HEADER = struct.Struct("<26xHH")
_GZIP_HEADER = bytes.fromhex("1f8b08000000000000ff")
NGD_MEMBER_GZ_SUFFIX = ".ngd_member.gz"


def _resolve_redirect_url(url: str, timeout: tuple[int, int]) -> str:
    """Resolve the OS Data Hub 302 redirect once so parallel Range requests hit storage directly."""
    try:
        with (
            requests.Session() as session,
            session.get(
                url,
                headers={"Range": "bytes=0-0", "Accept-Encoding": "identity"},
                allow_redirects=False,
                stream=True,
                timeout=timeout,
            ) as resp,
        ):
            if resp.status_code in {301, 302, 303, 307, 308}:
                location = resp.headers.get("Location")
                if location:
                    return location
    except requests.exceptions.RequestException:
        pass
    return url


def _allocate_parts_proportionally(sizes: list[int], total_budget: int) -> list[int]:
    """Distribute a global HTTP range budget across items proportionally to byte size."""
    n = len(sizes)
    if n == 0:
        return []
    budget = max(n, total_budget)
    total_size = sum(max(1, s) for s in sizes)
    raw = [max(1, int(round(budget * max(1, s) / total_size))) for s in sizes]
    while sum(raw) > budget:
        idx = max(range(n), key=lambda i: raw[i])
        if raw[idx] <= 1:
            break
        raw[idx] -= 1
    while sum(raw) < budget:
        idx = max(range(n), key=lambda i: sizes[i] / raw[i])
        raw[idx] += 1
    return raw


class _RemoteRangeFile(io.RawIOBase):
    """Minimal seekable HTTP Range reader for parsing remote ZIP Central Directories."""

    def __init__(
        self,
        url: str,
        size: int,
        session: requests.Session,
        timeout: tuple[int, int],
        tail_cache_bytes: int = 131_072,
    ) -> None:
        self._url = url
        self._size = size
        self._session = session
        self._timeout = timeout
        self._pos = 0
        self._tail_start = max(0, size - tail_cache_bytes)
        self._tail_data: bytes | None = None

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def tell(self) -> int:
        return self._pos

    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        if whence == io.SEEK_SET:
            new_pos = offset
        elif whence == io.SEEK_CUR:
            new_pos = self._pos + offset
        elif whence == io.SEEK_END:
            new_pos = self._size + offset
        else:
            raise ValueError(f"Unsupported whence: {whence}")
        self._pos = max(0, min(self._size, new_pos))
        return self._pos

    def _fetch_range(self, start: int, end: int) -> bytes:
        headers = {"Range": f"bytes={start}-{end}", "Accept-Encoding": "identity"}
        with self._session.get(self._url, headers=headers, timeout=self._timeout) as resp:
            if resp.status_code == 200:
                raise _RangesUnsupported
            if resp.status_code != 206:
                raise ValueError(
                    f"Unexpected HTTP {resp.status_code} for remote ZIP range {start}-{end}"
                )
            return resp.content

    def read(self, size: int = -1) -> bytes:
        if self._pos >= self._size or size == 0:
            return b""
        end = self._size - 1 if size < 0 else min(self._size - 1, self._pos + size - 1)
        if self._pos >= self._tail_start:
            if self._tail_data is None:
                self._tail_data = self._fetch_range(self._tail_start, self._size - 1)
            rel_s = self._pos - self._tail_start
            rel_e = end - self._tail_start + 1
            data = self._tail_data[rel_s:rel_e]
        else:
            data = self._fetch_range(self._pos, end)
        self._pos += len(data)
        return data

    def readinto(self, b: bytearray | memoryview) -> int:
        data = self.read(len(b))
        n = len(data)
        b[:n] = data
        return n


def _download_range_to_offset(
    url: str,
    part_path: Path,
    src_start: int,
    src_end: int,
    dst_offset: int,
    total_size: int,
    timeout: tuple[int, int],
    stop: Event,
    *,
    refresh_url: Callable[[], str] | None = None,
) -> None:
    """Download [src_start, src_end] into part_path at dst_offset, refreshing signed URLs on 401/403."""
    offset = src_start
    active_url = url
    with requests.Session() as session, part_path.open("r+b") as output:
        output.seek(dst_offset)
        for attempt in range(RANGE_ATTEMPTS):
            if stop.is_set():
                return
            try:
                headers = {"Range": f"bytes={offset}-{src_end}", "Accept-Encoding": "identity"}
                with session.get(
                    active_url, headers=headers, stream=True, timeout=timeout
                ) as response:
                    status = response.status_code
                    if status == 200:
                        raise _RangesUnsupported
                    if status in {401, 403} and refresh_url is not None:
                        active_url = refresh_url()
                        raise _RetryableRangeError(f"HTTP {status} (refreshed redirect URL)")
                    if status in {429, 500, 502, 503, 504}:
                        raise _RetryableRangeError(f"HTTP {status}")
                    if status != 206:
                        raise ValueError(f"Unexpected HTTP {status} for range {offset}-{src_end}")
                    content_range = response.headers.get("Content-Range", "")
                    if content_range.strip() != f"bytes {offset}-{src_end}/{total_size}":
                        raise ValueError(f"Unexpected Content-Range for bytes {offset}-{src_end}")
                    encoding = response.headers.get("Content-Encoding", "identity")
                    if encoding.lower() != "identity":
                        raise ValueError(
                            f"Unexpected Content-Encoding for bytes {offset}-{src_end}"
                        )
                    for chunk in response.iter_content(chunk_size=RANGE_READ_SIZE):
                        if stop.is_set():
                            return
                        if len(chunk) > src_end + 1 - offset:
                            raise ValueError(f"Response exceeded range {src_start}-{src_end}")
                        output.write(chunk)
                        offset += len(chunk)
                if offset == src_end + 1:
                    return
                raise _RetryableRangeError("incomplete response body")
            except (requests.exceptions.RequestException, _RetryableRangeError) as exc:
                if offset == src_end + 1:
                    return
                if attempt == RANGE_ATTEMPTS - 1:
                    reason = (
                        str(exc) if isinstance(exc, _RetryableRangeError) else type(exc).__name__
                    )
                    raise OSError(
                        f"Download failed for bytes {offset}-{src_end}: {reason}"
                    ) from None
                output.seek(dst_offset + (offset - src_start))
                if stop.wait(2**attempt):
                    return


def _verify_and_publish_zip(part_path: Path, dest_path: Path, expected_md5: str) -> None:
    try:
        actual_md5 = _calculate_md5(part_path)
        if actual_md5 != expected_md5:
            raise ValueError(
                f"MD5 mismatch for {dest_path.name}: expected {expected_md5}, got {actual_md5}"
            )
        part_path.replace(dest_path)
        logger.info("Verified and published: %s", dest_path.name)
    finally:
        part_path.unlink(missing_ok=True)


def _download_selective_ngd_members(
    zip_items: list[DownloadItem],
    downloads_dir: Path,
    api_key: str,
    settings: Any,
    *,
    parts_budget: int,
    timeout: tuple[int, int],
    force: bool,
) -> list[Path]:
    """Inspect remote ZIP Central Directories via HTTP Range and download only canonical CSV members."""
    from ukam_os_builder.data_sources.ngd.to_flatfile import FEATURE_TYPE_BY_STEM

    excluded_stems = get_configured_ngd_excluded_stems(settings)

    def inspect_zip(
        item: DownloadItem,
    ) -> list[tuple[DownloadItem, str, str, zipfile.ZipInfo, int]]:
        api_url = _add_key_param(item.url, api_key)
        resolved_url = _resolve_redirect_url(api_url, timeout)
        with requests.Session() as sess:
            remote = _RemoteRangeFile(resolved_url, item.size, sess, timeout)
            with zipfile.ZipFile(remote) as zf:
                selected = []
                for info in zf.infolist():
                    if info.filename.endswith("/") or not info.filename.lower().endswith(".csv"):
                        continue
                    stem = Path(info.filename).stem.lower()
                    if stem not in FEATURE_TYPE_BY_STEM:
                        continue
                    if ngd_file_matches_excluded_stem(info.filename, excluded_stems):
                        continue
                    if info.compress_type != zipfile.ZIP_DEFLATED:
                        raise _RangesUnsupported
                    remote.seek(info.header_offset)
                    lh = remote.read(_ZIP_LOCAL_HEADER.size)
                    if len(lh) != _ZIP_LOCAL_HEADER.size:
                        raise zipfile.BadZipFile(f"Short local header for {info.filename}")
                    nlen, elen = _ZIP_LOCAL_HEADER.unpack(lh)
                    data_offset = info.header_offset + _ZIP_LOCAL_HEADER.size + nlen + elen
                    selected.append((item, api_url, resolved_url, info, data_offset))
                return selected

    targets: list[tuple[DownloadItem, str, str, zipfile.ZipInfo, int]] = []
    with ThreadPoolExecutor(max_workers=min(8, max(1, len(zip_items)))) as inspector:
        futs = [inspector.submit(inspect_zip, item) for item in zip_items]
        for fut in as_completed(futs):
            targets.extend(fut.result())

    if not targets:
        raise ValueError("Selective remote-ZIP inspection found no eligible NGD CSV members")

    targets.sort(key=lambda t: t[3].compress_size, reverse=True)
    total_comp = sum(t[3].compress_size for t in targets)
    total_zip_bytes = sum(it.size for it in zip_items)
    logger.info(
        "Selective remote-ZIP download: %d canonical CSV member(s), %s compressed "
        "(skipping %s of unused ZIP data)",
        len(targets),
        format_size(total_comp),
        format_size(max(0, total_zip_bytes - total_comp)),
    )

    alloc = _allocate_parts_proportionally([t[3].compress_size for t in targets], parts_budget)
    stop = Event()
    part_files: list[tuple[Path, Path, Path, dict[str, Any]]] = []
    range_tasks: list[tuple[str, str, Path, int, int, int, int]] = []

    try:
        for (item, api_url, resolved_url, info, data_offset), n_parts in zip(
            targets, alloc, strict=True
        ):
            stem = Path(info.filename).stem
            dest_gz = downloads_dir / f"{stem}{NGD_MEMBER_GZ_SUFFIX}"
            meta_path = downloads_dir / f"{stem}{NGD_MEMBER_GZ_SUFFIX}.meta.json"
            if dest_gz.exists() and meta_path.exists() and not force:
                continue
            fd, tmp_name = tempfile.mkstemp(
                prefix=f".{dest_gz.name}.", suffix=".part", dir=downloads_dir
            )
            part_path = Path(tmp_name)
            framed_size = len(_GZIP_HEADER) + info.compress_size + 8
            with os.fdopen(fd, "wb") as f:
                f.truncate(framed_size)
                f.seek(0)
                f.write(_GZIP_HEADER)
                f.seek(len(_GZIP_HEADER) + info.compress_size)
                f.write(struct.pack("<II", info.CRC, info.file_size & 0xFFFF_FFFF))
            meta = {
                "archive": item.filename,
                "member": info.filename,
                "compress_size": info.compress_size,
                "file_size": info.file_size,
                "crc": info.CRC,
            }
            part_files.append((part_path, dest_gz, meta_path, meta))
            csize = info.compress_size
            actual_parts = min(n_parts, max(1, csize))
            for idx in range(actual_parts):
                rel_s = idx * csize // actual_parts
                rel_e = (idx + 1) * csize // actual_parts - 1
                range_tasks.append(
                    (
                        api_url,
                        resolved_url,
                        part_path,
                        data_offset + rel_s,
                        data_offset + rel_e,
                        len(_GZIP_HEADER) + rel_s,
                        item.size,
                    )
                )

        if range_tasks:
            with ThreadPoolExecutor(
                max_workers=max(1, min(parts_budget, len(range_tasks)))
            ) as pool:
                try:
                    futs = [
                        pool.submit(
                            _download_range_to_offset,
                            resolved_url,
                            part_path,
                            s,
                            e,
                            dst_off,
                            total_size,
                            timeout,
                            stop,
                            refresh_url=(lambda u=api_url: _resolve_redirect_url(u, timeout)),
                        )
                        for api_url, resolved_url, part_path, s, e, dst_off, total_size in range_tasks
                    ]
                    for fut in as_completed(futs):
                        fut.result()
                finally:
                    stop.set()

        outputs: list[Path] = []
        for part_path, dest_gz, meta_path, meta in part_files:
            part_path.replace(dest_gz)
            meta_path.write_text(json.dumps(meta), encoding="utf-8")
            outputs.append(dest_gz)
        return outputs
    finally:
        for part_path, _, _, _ in part_files:
            part_path.unlink(missing_ok=True)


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
            downloads_dir,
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
            downloads_dir,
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
    selective = bool(getattr(settings.os_downloads, "selective_zip_members", False))
    concurrent_files = int(getattr(settings.os_downloads, "concurrent_files", 1))
    verify_in_background = bool(getattr(settings.os_downloads, "verify_in_background", False))
    timeout = (connect_timeout, read_timeout)

    eligible_items: list[DownloadItem] = []
    for item in items:
        if not item.url:
            logger.warning("No URL for %s, skipping", item.filename)
            continue
        if _should_skip_ngd_download(item.filename, settings):
            logger.info("Skipping excluded NGD file: %s", item.filename)
            continue
        eligible_items.append(item)

    downloaded: list[Path] = []
    zip_items = [it for it in eligible_items if it.filename.lower().endswith(".zip")]
    other_items = [it for it in eligible_items if not it.filename.lower().endswith(".zip")]

    if (
        selective
        and getattr(getattr(settings, "source", None), "type", "").lower() == "ngd"
        and zip_items
    ):
        try:
            member_files = _download_selective_ngd_members(
                zip_items,
                downloads_dir,
                api_key,
                settings,
                parts_budget=max(parts, 1),
                timeout=timeout,
                force=force,
            )
            downloaded.extend(member_files)
            if other_items:
                with ThreadPoolExecutor(max_workers=min(8, len(other_items))) as small_pool:

                    def dl_small(it: DownloadItem) -> Path | None:
                        dest = downloads_dir / it.filename
                        ok = download_file(
                            url=it.url,
                            dest_path=dest,
                            api_key=api_key,
                            expected_md5=it.md5,
                            force=force,
                            connect_timeout_seconds=connect_timeout,
                            read_timeout_seconds=read_timeout,
                            expected_size=it.size,
                            parts=1,
                        )
                        return dest if (ok or dest.exists()) else None

                    for fut in as_completed(
                        [small_pool.submit(dl_small, it) for it in other_items]
                    ):
                        p = fut.result()
                        if p is not None:
                            downloaded.append(p)
            logger.info("Selective download complete: %d file(s)", len(downloaded))
            return downloaded
        except _RangesUnsupported:
            logger.info(
                "Server ignored HTTP ranges for selective ZIP download; falling back to full ZIPs."
            )

    if concurrent_files > 1 and parts > 1 and zip_items:
        large_zips = [
            it
            for it in zip_items
            if it.md5 and isinstance(it.size, int) and it.size >= MIN_PARALLEL_DOWNLOAD_SIZE
        ]
        small_items = [it for it in eligible_items if it not in large_zips]
        alloc = _allocate_parts_proportionally([it.size for it in large_zips], parts)
        stop = Event()
        verifier = (
            ThreadPoolExecutor(max_workers=min(4, max(1, len(large_zips))))
            if verify_in_background
            else None
        )
        local_pending: list[Future[None]] = []
        created_parts: list[Path] = []
        try:
            range_groups: list[tuple[DownloadItem, Path, str, list[tuple[str, int, int]]]] = []
            for item, n_parts in zip(large_zips, alloc, strict=True):
                dest_path = downloads_dir / item.filename
                if (
                    dest_path.exists()
                    and not force
                    and item.md5
                    and _calculate_md5(dest_path) == item.md5
                ):
                    downloaded.append(dest_path)
                    continue
                fd, tmp_name = tempfile.mkstemp(
                    prefix=f".{dest_path.name}.", suffix=".part", dir=downloads_dir
                )
                part_path = Path(tmp_name)
                with os.fdopen(fd, "wb") as output:
                    output.truncate(item.size)
                api_url = _add_key_param(item.url, api_key)
                resolved_url = _resolve_redirect_url(api_url, timeout)
                ranges = [
                    (resolved_url, i * item.size // n_parts, (i + 1) * item.size // n_parts - 1)
                    for i in range(n_parts)
                ]
                range_groups.append((item, part_path, api_url, ranges))
                created_parts.append(part_path)
                logger.info(
                    "Downloading %s in %d parallel HTTP ranges (concurrent)",
                    item.filename,
                    n_parts,
                )

            total_range_workers = sum(len(g[3]) for g in range_groups)
            with ThreadPoolExecutor(
                max_workers=max(1, total_range_workers + min(4, len(small_items)))
            ) as pool:
                small_futs = []
                for it in small_items:
                    dest = downloads_dir / it.filename
                    small_futs.append(
                        (
                            dest,
                            pool.submit(
                                download_file,
                                url=it.url,
                                dest_path=dest,
                                api_key=api_key,
                                expected_md5=it.md5,
                                force=force,
                                connect_timeout_seconds=connect_timeout,
                                read_timeout_seconds=read_timeout,
                                expected_size=it.size,
                                parts=1,
                            ),
                        )
                    )

                fut_to_idx: dict[Future[None], int] = {}
                remaining_per_zip = [len(g[3]) for g in range_groups]
                for g_idx, (item, part_path, api_url, ranges) in enumerate(range_groups):
                    for resolved_url, s, e in ranges:
                        f = pool.submit(
                            _download_range_to_offset,
                            resolved_url,
                            part_path,
                            s,
                            e,
                            s,
                            item.size,
                            timeout,
                            stop,
                            refresh_url=(lambda u=api_url: _resolve_redirect_url(u, timeout)),
                        )
                        fut_to_idx[f] = g_idx

                try:
                    for fut in as_completed(fut_to_idx):
                        fut.result()
                        g_idx = fut_to_idx[fut]
                        remaining_per_zip[g_idx] -= 1
                        if remaining_per_zip[g_idx] == 0:
                            item, part_path, _, _ = range_groups[g_idx]
                            dest_path = downloads_dir / item.filename
                            logger.info(
                                "Transferred: %s (%s)", dest_path.name, format_size(item.size)
                            )
                            if verifier is not None:
                                local_pending.append(
                                    verifier.submit(
                                        _verify_and_publish_zip,
                                        part_path,
                                        dest_path,
                                        item.md5 or "",
                                    )
                                )
                            else:
                                _verify_and_publish_zip(part_path, dest_path, item.md5 or "")
                            downloaded.append(dest_path)
                    for dest, sf in small_futs:
                        ok = sf.result()
                        if ok or dest.exists():
                            downloaded.append(dest)
                finally:
                    stop.set()

            for vf in local_pending:
                vf.result()
        finally:
            if verifier is not None:
                verifier.shutdown(wait=True)
            for part_path in created_parts:
                part_path.unlink(missing_ok=True)

        logger.info("Concurrent download complete: %d file(s)", len(downloaded))
        return downloaded

    session = requests.Session()
    try:
        for item in eligible_items:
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
