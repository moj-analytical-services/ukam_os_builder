"""Tests for high-core builder optimisations and small-machine safety guards."""

from __future__ import annotations

import io
import zipfile
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import duckdb
import pytest

from ukam_os_builder.api.settings import (
    OSDownloadSettings,
    PathSettings,
    ProcessingSettings,
    Settings,
    SourceSettings,
)
from ukam_os_builder.data_sources.ngd.to_flatfile import (
    _should_use_single_pass,
    run_flatfile_step,
)
from ukam_os_builder.os_builder import extract, os_hub


def _make_settings(work_dir: Path, downloads_dir: Path, **proc_overrides) -> Settings:
    return Settings(
        paths=PathSettings(
            work_dir=work_dir,
            downloads_dir=downloads_dir,
            extracted_dir=work_dir / "extracted",
            output_dir=work_dir / "output",
        ),
        source=SourceSettings(type="ngd"),
        os_downloads=OSDownloadSettings(package_id="16465", version_id="139199"),
        processing=ProcessingSettings(
            num_chunks=3,
            ngd_extract_to_disk=True,
            **proc_overrides,
        ),
        config_path=work_dir / "config.yaml",
    )


def test_flatfile_single_pass_auto_gates_on_memory_limit(tmp_path: Path) -> None:
    dl = tmp_path / "dl"
    dl.mkdir()
    with duckdb.connect() as con:
        con.execute("SET memory_limit = '12GB'")
        s_auto = _make_settings(tmp_path / "a", dl, flatfile_single_pass="auto")
        assert _should_use_single_pass(s_auto, con) is False

        s_always = _make_settings(tmp_path / "b", dl, flatfile_single_pass="always")
        assert _should_use_single_pass(s_always, con) is True

        con.execute("SET memory_limit = '64GiB'")
        assert _should_use_single_pass(s_auto, con) is True

        s_never = _make_settings(tmp_path / "c", dl, flatfile_single_pass="never")
        assert _should_use_single_pass(s_never, con) is False


def test_single_pass_and_chunked_flatfile_are_row_identical(tmp_path: Path) -> None:
    data_dir = Path(__file__).parent / "data"
    dl = tmp_path / "downloads"
    dl.mkdir()
    with zipfile.ZipFile(dl / "add_gb_builtaddress.zip", "w", zipfile.ZIP_DEFLATED) as zf:
        zf.write(data_dir / "add_gb_builtaddress.csv", "add_gb_builtaddress.csv")
        zf.write(data_dir / "add_gb_builtaddress_altadd.csv", "add_gb_builtaddress_altadd.csv")
    with zipfile.ZipFile(dl / "add_gb_prebuildaddress.zip", "w", zipfile.ZIP_DEFLATED) as zf:
        zf.write(data_dir / "add_gb_prebuildaddress.csv", "add_gb_prebuildaddress.csv")
    with zipfile.ZipFile(dl / "add_gb_royalmailaddress.zip", "w", zipfile.ZIP_DEFLATED) as zf:
        zf.write(data_dir / "add_gb_royalmailaddress.csv", "add_gb_royalmailaddress.csv")

    def run_mode(name: str, **proc_kw):
        s = _make_settings(tmp_path / name, dl, **proc_kw)
        extract.run_extract_step(s, force=True, convert_to_parquet=True)
        files = run_flatfile_step(s, force=True)
        assert len(files) == 3
        with duckdb.connect() as con:
            return sorted(
                con.execute("SELECT * FROM read_parquet(?)", [[str(p) for p in files]]).fetchall()
            )

    chunked_rows = run_mode(
        "chunked",
        flatfile_single_pass="never",
        intermediate_parquet_compression="zstd",
        intermediate_parquet_compression_level=1,
    )
    single_rows = run_mode(
        "single",
        flatfile_single_pass="always",
        intermediate_parquet_compression="lz4",
        duckdb_preserve_insertion_order=False,
        ngd_extract_pipeline=True,
    )
    assert len(chunked_rows) > 0
    assert chunked_rows == single_rows


def test_selective_remote_zip_skips_rltenty_and_refreshes_expired_redirect(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    data_dir = Path(__file__).parent / "data"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.write(data_dir / "add_gb_prebuildaddress.csv", "add_gb_prebuildaddress.csv")
        zf.writestr("add_gb_prebuildaddress_rltenty.csv", b"unused,data\n" * 5000)
    zip_bytes = buf.getvalue()

    refresh_calls = {"count": 0}

    def fake_resolve(url: str, timeout: tuple[int, int]) -> str:
        refresh_calls["count"] += 1
        return f"https://storage.example/signed-v{refresh_calls['count']}"

    monkeypatch.setattr(os_hub, "_resolve_redirect_url", fake_resolve)

    seen_expired_once = {"done": False}

    class FakeResponse:
        def __init__(self, status_code: int, content: bytes = b"", headers: dict | None = None):
            self.status_code = status_code
            self.content = content
            self.headers = headers or {}

        def iter_content(self, chunk_size: int = 1024):
            for i in range(0, len(self.content), chunk_size):
                yield self.content[i : i + chunk_size]

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

    class FakeSession:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def get(self, url: str, headers: dict, stream: bool = False, timeout=None):
            rng = headers["Range"].removeprefix("bytes=")
            start, end = (int(x) for x in rng.split("-"))
            # Simulate signed URL expiring on the first member data fetch (v1 -> 403 -> refresh to v2).
            if stream and url.endswith("signed-v1") and not seen_expired_once["done"]:
                seen_expired_once["done"] = True
                return FakeResponse(403)
            chunk = zip_bytes[start : end + 1]
            return FakeResponse(
                206,
                chunk,
                headers={
                    "Content-Range": f"bytes {start}-{end}/{len(zip_bytes)}",
                    "Content-Encoding": "identity",
                },
            )

    monkeypatch.setattr(os_hub.requests, "Session", FakeSession)

    dl = tmp_path / "dl"
    dl.mkdir()
    settings = _make_settings(tmp_path / "w", dl)
    item = os_hub.DownloadItem(
        filename="add_gb_prebuildaddress.zip",
        url="https://api.os.uk/downloads/v1/fake",
        size=len(zip_bytes),
        md5="0" * 32,
    )
    outputs = os_hub._download_selective_ngd_members(
        [item], dl, "fake-key", settings, parts_budget=4, timeout=(5, 5), force=True
    )
    assert len(outputs) == 1
    assert outputs[0].name == "add_gb_prebuildaddress.ngd_member.gz"
    assert not any("rltenty" in p.name for p in dl.iterdir())
    assert refresh_calls["count"] >= 2  # initial resolve + 403 refresh

    # Confirm extract.py reads the pre-framed .ngd_member.gz directly into Parquet.
    parquets = extract.run_extract_step(settings, force=True, convert_to_parquet=True)
    assert len(parquets) == 1
    assert parquets[0].name == "add_gb_prebuildaddress.parquet"


def test_pipelined_extraction_falls_back_when_disk_space_is_tight(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dl = tmp_path / "dl"
    dl.mkdir()
    data_dir = Path(__file__).parent / "data"
    with zipfile.ZipFile(dl / "add_gb_prebuildaddress.zip", "w", zipfile.ZIP_DEFLATED) as zf:
        zf.write(data_dir / "add_gb_prebuildaddress.csv", "add_gb_prebuildaddress.csv")

    settings = _make_settings(tmp_path / "w", dl, ngd_extract_pipeline=True)
    monkeypatch.setattr(extract, "_available_cpu_count", lambda: 64)
    # Report enough disk for single job, but pretend pipelined estimate is larger via a spy.
    pipelined_called = MagicMock()
    monkeypatch.setattr(extract, "_convert_ngd_via_disk_pipelined", pipelined_called)
    real_usage = extract.shutil.disk_usage(tmp_path)
    monkeypatch.setattr(
        extract.shutil,
        "disk_usage",
        lambda _: SimpleNamespace(total=real_usage.total, used=real_usage.used, free=10),
    )
    with pytest.raises(ValueError, match="ngd_extract_to_disk requires at least"):
        extract.run_extract_step(settings, force=True, convert_to_parquet=True)
    pipelined_called.assert_not_called()
