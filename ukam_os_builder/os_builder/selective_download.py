"""Fetch only the DEFLATE streams needed for NGD extraction."""

from __future__ import annotations

import io
import json
import logging
import struct
import tempfile
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass
from pathlib import Path
from threading import Event, Lock
from urllib.parse import urljoin

import requests

from ukam_os_builder.api.settings import Settings
from ukam_os_builder.data_sources.ngd.ngd_exclusions import (
    get_configured_ngd_excluded_stems,
    ngd_file_matches_excluded_stem,
)
from ukam_os_builder.data_sources.ngd.parallel_zip import _GZIP_HEADER, _ZIP_LOCAL_HEADER
from ukam_os_builder.data_sources.ngd.to_flatfile import FEATURE_TYPE_BY_STEM
from ukam_os_builder.os_builder.os_hub import (
    DownloadItem,
    _add_key_param,
    _RangesUnsupported,
    _stream_range,
    format_size,
)

logger = logging.getLogger(__name__)


class _RemoteZip(io.RawIOBase):
    """Seekable input for zipfile. Cache the tail for its repeated ZIP64 directory reads."""

    def __init__(self, item: DownloadItem, key: str, timeout: tuple[int, int]):
        self.item = item
        self.timeout = timeout
        self._api_url = _add_key_param(item.url, key)
        self._lock = Lock()
        self.url = self._resolve()
        self._pos = 0
        self._tail_start = max(0, item.size - 65536 - 128)
        self._tail = self._read_range(self._tail_start, item.size - 1)

    def _resolve(self) -> str:
        try:
            with (
                requests.Session() as session,
                session.get(
                    self._api_url,
                    headers={"Range": "bytes=0-0", "Accept-Encoding": "identity"},
                    allow_redirects=False,
                    stream=True,
                    timeout=self.timeout,
                ) as response,
            ):
                if response.is_redirect:
                    return urljoin(self._api_url, response.headers["Location"])
        except requests.RequestException:
            pass  # Let the normal range request handle retries.
        return self._api_url

    def refresh(self, expired: str) -> str:
        with self._lock:
            if self.url == expired:
                self.url = self._resolve()
            return self.url

    def _read_range(self, start: int, end: int) -> bytes:
        buf = io.BytesIO()
        _stream_range(
            self.url, buf, start, end, self.item.size, self.timeout, Event(), self.refresh
        )
        return buf.getvalue()

    def seekable(self) -> bool:
        return True

    def readable(self) -> bool:
        return True

    def tell(self) -> int:
        return self._pos

    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        pos = {io.SEEK_SET: 0, io.SEEK_CUR: self._pos, io.SEEK_END: self.item.size}[whence] + offset
        if pos < 0:
            raise OSError("Negative ZIP offset")
        self._pos = pos
        return pos

    def read(self, size: int = -1) -> bytes:
        end = self.item.size if size < 0 else min(self.item.size, self._pos + size)
        if end <= self._pos:
            return b""
        if self._pos >= self._tail_start:
            data = self._tail[self._pos - self._tail_start : end - self._tail_start]
        else:
            data = self._read_range(self._pos, end - 1)
        self._pos = end
        return data


@dataclass(frozen=True)
class Member:
    archive: str
    name: str
    size: int
    compressed: int
    crc: int

    @property
    def filename(self) -> str:
        stem = Path(self.name).stem.lower()
        if stem not in FEATURE_TYPE_BY_STEM:
            raise ValueError(f"Unexpected NGD member: {self.name}")
        return f"{stem}.ngd_member.gz"

    @property
    def trailer(self) -> bytes:
        return struct.pack("<II", self.crc, self.size & 0xFFFFFFFF)

    @property
    def framed_size(self) -> int:
        return len(_GZIP_HEADER) + self.compressed + 8


def manifest_path(settings: Settings) -> Path:
    return settings.paths.downloads_dir / "ngd_members.json"


def _supply(settings: Settings) -> dict:
    return {
        "package": settings.os_downloads.package_id,
        "version": settings.os_downloads.version_id,
        "excluded": sorted(get_configured_ngd_excluded_stems(settings)),
    }


def selected_members(settings: Settings) -> list[Member]:
    """Use only the completed selection for this supply, never arbitrary leftover gzip files."""
    path = manifest_path(settings)
    if not path.exists():
        return []
    manifest = json.loads(path.read_text(encoding="utf-8"))
    if manifest["supply"] != _supply(settings):
        raise ValueError("NGD selection changed. Run the download step again.")
    members = [Member(**entry) for entry in manifest["members"]]
    if not members or len({member.filename for member in members}) != len(members):
        raise ValueError("Invalid NGD selection. Run the download step again.")
    for member in members:
        file = path.parent / member.filename
        if not file.is_file() or file.stat().st_size != member.framed_size:
            raise ValueError(f"Incomplete {member.filename}. Run the download step again.")
        with file.open("rb") as stream:
            stream.seek(-8, 2)
            if stream.read() != member.trailer:
                raise ValueError(f"Mismatched {member.filename}. Run the download step again.")
    return members


def _inspect(remote: _RemoteZip, excluded: list[str]) -> list[tuple[Member, int]]:
    targets = []
    with zipfile.ZipFile(remote) as archive:
        for info in archive.infolist():
            path = Path(info.filename)
            if (
                info.is_dir()
                or path.suffix.lower() != ".csv"
                or path.stem.lower() not in FEATURE_TYPE_BY_STEM
                or ngd_file_matches_excluded_stem(info.filename, excluded)
            ):
                continue
            if (
                info.compress_type != zipfile.ZIP_DEFLATED
                or info.flag_bits & 1
                or not info.compress_size
            ):
                raise _RangesUnsupported
            remote.seek(info.header_offset)
            header = remote.read(_ZIP_LOCAL_HEADER.size)
            if len(header) != _ZIP_LOCAL_HEADER.size or not header.startswith(b"PK\x03\x04"):
                raise zipfile.BadZipFile(f"Invalid local header for {info.filename}")
            offset = remote.tell() + sum(_ZIP_LOCAL_HEADER.unpack(header))
            if offset + info.compress_size > archive.start_dir:
                raise zipfile.BadZipFile(f"Invalid compressed size for {info.filename}")
            member = Member(
                remote.item.filename, info.filename, info.file_size, info.compress_size, info.CRC
            )
            targets.append((member, offset))
    return targets


def _write_range(
    remote: _RemoteZip, path: Path, offset: int, start: int, end: int, stop: Event
) -> None:
    with path.open("r+b") as file:
        file.seek(len(_GZIP_HEADER) + start)
        _stream_range(
            remote.url,
            file,
            offset + start,
            offset + end - 1,
            remote.item.size,
            remote.timeout,
            stop,
            remote.refresh,
        )


def download_members(
    settings: Settings, archives: list[DownloadItem], key: str, *, force: bool
) -> list[Path]:
    options = settings.os_downloads
    budget = options.download_parts
    directory = settings.paths.downloads_dir
    timeout = (options.connect_timeout_seconds, options.read_timeout_seconds)
    excluded = get_configured_ngd_excluded_stems(settings)

    def inspect(item: DownloadItem):
        if not item.url or not item.size:
            raise _RangesUnsupported
        remote = _RemoteZip(item, key, timeout)
        return [(member, remote, offset) for member, offset in _inspect(remote, excluded)]

    # Street addresses are never consumed. Inspect unfamiliar archive names in case
    # OS has grouped multiple canonical features into a single archive.
    archives = [
        a
        for a in archives
        if Path(a.filename).stem.lower() not in {"add_gb_streetaddress", "add_isl_streetaddress"}
    ]
    with ThreadPoolExecutor(max_workers=min(8, budget)) as pool:
        targets = [target for group in pool.map(inspect, archives) for target in group]
    if not targets:
        raise ValueError("No eligible NGD CSV members found in remote ZIPs")
    targets.sort(key=lambda t: -t[0].compressed)
    members = [m for m, _, _ in targets]
    outputs = [directory / m.filename for m in members]
    if len(set(outputs)) != len(outputs):
        raise ValueError("Duplicate NGD members would overwrite the same output")
    manifest = manifest_path(settings)
    if not force:
        try:
            if selected_members(settings) == members:
                return outputs
        except (ValueError, KeyError, TypeError):
            logger.info("Replacing incomplete or outdated NGD selection")

    logger.info(
        "Fetching %d NGD members (%s). CRC32 verified during extraction, no whole-ZIP MD5.",
        len(members),
        format_size(sum(m.compressed for m in members)),
    )
    # Keep ranges roughly equal in size even when there are more CSVs than workers.
    total = sum(m.compressed for m in members)
    chunk = max(1, (total + budget - 1) // budget)
    parts = [(m.compressed + chunk - 1) // chunk for m in members]

    stop = Event()
    with tempfile.TemporaryDirectory(dir=directory) as tmp:
        staging = Path(tmp)
        with ThreadPoolExecutor(max_workers=budget) as pool:
            futures = []
            try:
                for (member, remote, offset), count in zip(targets, parts, strict=True):
                    path = staging / member.filename
                    with path.open("wb") as file:
                        file.write(_GZIP_HEADER)
                        file.seek(member.compressed, 1)
                        file.write(member.trailer)
                    for i in range(count):
                        start = member.compressed * i // count
                        end = member.compressed * (i + 1) // count
                        futures.append(
                            pool.submit(_write_range, remote, path, offset, start, end, stop)
                        )
                for future in as_completed(futures):
                    future.result()
            finally:
                stop.set()

        # Publish the manifest last so a failed transfer cannot expose a partial set.
        data = {"supply": _supply(settings), "members": [asdict(m) for m in members]}
        staged_manifest = staging / manifest.name
        staged_manifest.write_text(json.dumps(data), encoding="utf-8")
        manifest.unlink(missing_ok=True)
        for output in outputs:
            (staging / output.name).replace(output)
        staged_manifest.replace(manifest)
    return outputs
