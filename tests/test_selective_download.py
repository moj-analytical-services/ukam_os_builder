from __future__ import annotations

import gzip
import hashlib
import io
import json
import os
import zipfile
from threading import Barrier
from urllib.parse import urlsplit

import duckdb
import pytest
import requests

from ukam_os_builder.os_builder import extract, os_hub
from ukam_os_builder.os_builder.selective_download import manifest_path

CSV = b"uprn,fulladdress\n123,Example Street\n"
BUILT = "add_gb_builtaddress"
PREBUILD = "add_gb_prebuildaddress"


def _archive(stem, method=zipfile.ZIP_DEFLATED):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=method) as z:
        with z.open(f"folder/{stem}.csv", "w", force_zip64=True) as file:
            file.write(CSV)
        z.writestr(f"{stem}_rltenty.csv", b"x" * 200000, zipfile.ZIP_STORED)
        z.writestr("add_gb_historicaddress.csv", CSV)
    return buf.getvalue()


def _response(status, body=b"", **headers):
    result = requests.Response()
    result.status_code = status
    result.headers.update(headers)
    result._content = body
    result._content_consumed = True
    return result


@pytest.fixture
def supply(temp_settings, monkeypatch):
    assert temp_settings.os_downloads.selective_zip_members is True
    assert temp_settings.os_downloads.download_parts == 4
    temp_settings.processing.ngd_excluded_stems = ["historicaddress"]
    archives = {BUILT: _archive(BUILT)}
    calls = []

    def metadata(settings):
        return {
            "downloads": [
                {
                    "fileName": stem + ".zip",
                    "url": "https://api.os.uk/" + stem,
                    "size": len(blob),
                    "md5": hashlib.md5(blob, usedforsecurity=False).hexdigest(),
                }
                for stem, blob in archives.items()
            ]
        }

    def get(self, url, *, headers=None, **kwargs):
        stem = urlsplit(url).path.lstrip("/")
        data = archives[stem]
        if not headers:
            return _response(200, data)
        start, end = map(int, headers["Range"].removeprefix("bytes=").split("-"))
        calls.append((stem, start, end))
        return _response(
            206, data[start : end + 1], **{"Content-Range": f"bytes {start}-{end}/{len(data)}"}
        )

    monkeypatch.setattr(os_hub, "get_package_version", metadata)
    monkeypatch.setattr(requests.Session, "get", get)
    return archives, calls


def test_parallel_selected_ranges_and_parquet_equivalence(temp_settings, supply, monkeypatch):
    archives, calls = supply
    archives[PREBUILD] = _archive(PREBUILD)
    archives["add_gb_streetaddress"] = b"ignored"
    barrier = Barrier(4, timeout=5)
    original = requests.Session.get

    def get(self, url, **kwargs):
        result = original(self, url, **kwargs)
        if 30 < int(kwargs["headers"]["Range"].split("=")[1].split("-")[0]) < 200:
            barrier.wait()
        return result

    monkeypatch.setattr(requests.Session, "get", get)
    files = os_hub.run_download_step(temp_settings)
    assert {f.name for f in files} == {stem + ".ngd_member.gz" for stem in (BUILT, PREBUILD)}
    assert all(gzip.decompress(f.read_bytes()) == CSV for f in files)
    assert not any(start <= 100000 <= end for _, start, end in calls)
    assert all(stem != "add_gb_streetaddress" for stem, _, _ in calls)
    directory = temp_settings.paths.downloads_dir
    assert not list(directory.glob("*.zip"))

    def rows():
        outputs = extract.run_extract_step(temp_settings, force=True)
        with duckdb.connect() as con:
            return {f.name: con.read_parquet(str(f)).fetchall() for f in outputs}

    selected = rows()
    assert len(selected) == 2
    temp_settings.processing.ngd_extract_to_disk = False
    with monkeypatch.context() as patch:
        patch.setattr(
            extract, "_convert_ngd_via_disk", lambda *_: pytest.fail("unexpected staging")
        )
        assert rows() == selected
    temp_settings.os_downloads.selective_zip_members = False
    for stem in (BUILT, PREBUILD):
        (directory / f"{stem}.zip").write_bytes(archives[stem])
    assert rows() == selected


def test_cache_is_scoped_to_supply_and_detects_truncation(temp_settings, supply):
    _, calls = supply
    [path] = os_hub.run_download_step(temp_settings)
    calls.clear()
    assert os_hub.run_download_step(temp_settings) == [path]
    assert not any(30 < start < 200 for _, start, _ in calls)
    temp_settings.os_downloads.version_id = "other"
    with pytest.raises(ValueError, match="selection changed"):
        extract.run_extract_step(temp_settings)
    os_hub.run_download_step(temp_settings)
    assert any(30 < start < 200 for _, start, _ in calls)
    path.write_bytes(b"truncated")
    with pytest.raises(ValueError, match="Incomplete"):
        extract.run_extract_step(temp_settings)
    os_hub.run_download_step(temp_settings)
    assert gzip.decompress(path.read_bytes()) == CSV


@pytest.mark.parametrize("ignore_ranges", [False, True])
def test_fallback_uses_complete_zip_even_with_old_selection(
    temp_settings, supply, monkeypatch, ignore_ranges
):
    archives, _ = supply
    os_hub.run_download_step(temp_settings)
    if ignore_ranges:
        monkeypatch.setattr(
            requests.Session, "get", lambda *args, **kwargs: _response(200, archives[BUILT])
        )
    else:
        archives[BUILT] = _archive(BUILT, zipfile.ZIP_STORED)
    [path] = os_hub.run_download_step(temp_settings)
    assert path.suffix == ".zip" and path.read_bytes() == archives[BUILT]
    assert not manifest_path(temp_settings).exists()


def test_expired_signed_url_refresh(temp_settings, supply, monkeypatch):
    original = requests.Session.get
    redirects = []

    def get(self, url, **kwargs):
        if url.startswith("https://api.os.uk/"):
            redirects.append(url)
            return _response(
                302, Location=f"https://storage.example/{BUILT}?token={len(redirects)}"
            )
        if url.endswith("token=1") and kwargs["headers"]["Range"].startswith("bytes=0-"):
            return _response(403)
        return original(self, url, **kwargs)

    monkeypatch.setattr(requests.Session, "get", get)
    [path] = os_hub.run_download_step(temp_settings)
    assert len(redirects) == 2
    assert gzip.decompress(path.read_bytes()) == CSV


def test_bad_content_range_does_not_publish_partial_data(temp_settings, supply, monkeypatch):
    original = requests.Session.get

    def get(self, url, **kwargs):
        response = original(self, url, **kwargs)
        if 30 < int(kwargs["headers"]["Range"].split("=")[1].split("-")[0]) < 200:
            response.headers["Content-Range"] = "bytes 1-2/3"
        return response

    monkeypatch.setattr(requests.Session, "get", get)
    with pytest.raises(ValueError, match="Content-Range"):
        os_hub.run_download_step(temp_settings)
    assert not list(temp_settings.paths.downloads_dir.iterdir())


@pytest.mark.parametrize("serial", [False, True])
@pytest.mark.parametrize("disk", [False, True])
def test_bad_crc_rejected_during_extraction(temp_settings, supply, monkeypatch, serial, disk):
    temp_settings.processing.ngd_extract_to_disk = disk
    monkeypatch.setattr(
        extract, "create_duckdb_connection", lambda *a, **kw: pytest.fail("unverified input")
    )
    archives, _ = supply
    data = bytearray(archives[BUILT])
    # The CRC recorded by the remote central directory disagrees with the actual CSV.
    data[data.index(b"PK\x01\x02") + 16] ^= 1
    archives[BUILT] = bytes(data)
    os_hub.run_download_step(temp_settings)
    if serial:
        monkeypatch.setattr(extract, "find_rapidgzip", lambda: None)
    with pytest.raises((zipfile.BadZipFile, gzip.BadGzipFile)):
        extract.run_extract_step(temp_settings)
    assert not list(temp_settings.paths.extracted_dir.rglob("*.parquet"))


def test_offline_reuse_and_stale_parquet(temp_settings, supply):
    [path] = os_hub.run_download_step(temp_settings)
    temp_settings.os_downloads.api_key = None
    assert os_hub.run_download_step(temp_settings) == [path]
    [parquet] = extract.run_extract_step(temp_settings)

    parquet.write_bytes(b"outdated")
    os.utime(parquet, (1, 1))
    extract.run_extract_step(temp_settings)
    assert parquet.read_bytes().startswith(b"PAR1")


@pytest.mark.parametrize("disk", [False, True])
def test_full_size_checked_beyond_gzip_32bit_limit(temp_settings, supply, monkeypatch, disk):
    temp_settings.processing.ngd_extract_to_disk = disk
    from types import SimpleNamespace

    monkeypatch.setattr(extract.shutil, "disk_usage", lambda _: SimpleNamespace(free=2**35))

    os_hub.run_download_step(temp_settings)
    manifest = manifest_path(temp_settings)
    data = json.loads(manifest.read_text())
    data["members"][0]["size"] += 2**32
    manifest.write_text(json.dumps(data))
    with pytest.raises(zipfile.BadZipFile, match="size mismatch"):
        extract.run_extract_step(temp_settings)


def test_disk_full_reports_streaming_option_without_retry(temp_settings, supply, monkeypatch):
    import errno

    os_hub.run_download_step(temp_settings)

    def disk_full(*args, **kwargs):
        raise OSError(errno.ENOSPC, "No space left on device")

    monkeypatch.setattr(extract, "decode_gzip_member", disk_full)
    with pytest.raises(OSError, match="processing.ngd_extract_to_disk: false"):
        extract.run_extract_step(temp_settings)
    assert not list(temp_settings.paths.extracted_dir.rglob("*.parquet"))


def test_streaming_verifies_before_duckdb_and_skips_cached_output(
    temp_settings, supply, monkeypatch
):
    temp_settings.processing.ngd_extract_to_disk = False
    [path] = os_hub.run_download_step(temp_settings)
    calls = []
    verify = extract.verify_gzip_member
    convert = extract.convert_csv_to_parquet

    def verify_first(source, *args, **kwargs):
        verify(source, *args, **kwargs)
        calls.append(("verified", source))

    def read_gzip(source, *args, **kwargs):
        calls.append(("read", source))
        return convert(source, *args, **kwargs)

    monkeypatch.setattr(extract, "verify_gzip_member", verify_first)
    monkeypatch.setattr(extract, "convert_csv_to_parquet", read_gzip)
    [output] = extract.run_extract_step(temp_settings)
    assert extract.run_extract_step(temp_settings) == [output]
    assert calls == [("verified", path), ("read", path)]
