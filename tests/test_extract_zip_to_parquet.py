from __future__ import annotations

import csv
import errno
import io
import subprocess
import zipfile
from pathlib import Path
from threading import Barrier
from types import SimpleNamespace

import duckdb
import pytest

from ukam_os_builder.api.settings import (
    OSDownloadSettings,
    PathSettings,
    ProcessingSettings,
    Settings,
    SourceSettings,
)
from ukam_os_builder.data_sources.ngd import parallel_zip
from ukam_os_builder.data_sources.ngd.to_flatfile import run_flatfile_step
from ukam_os_builder.os_builder import extract


def _settings(tmp_path: Path, source: str = "ngd", exclusions: list[str] | None = None) -> Settings:
    downloads_dir = tmp_path / "downloads"
    extracted_dir = tmp_path / "extracted"
    downloads_dir.mkdir()

    return Settings(
        paths=PathSettings(
            work_dir=tmp_path,
            downloads_dir=downloads_dir,
            extracted_dir=extracted_dir,
            output_dir=tmp_path / "output",
        ),
        source=SourceSettings(type=source),
        os_downloads=OSDownloadSettings(package_id="test", version_id="test"),
        processing=ProcessingSettings(
            parquet_compression="zstd",
            parquet_compression_level=1,
            ngd_excluded_stems=exclusions or [],
        ),
        config_path=tmp_path / "config.yaml",
    )


def _write_zip(zip_path: Path, members: dict[str, str]) -> None:
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        for member_name, content in members.items():
            archive.writestr(member_name, content)


def _count_rows(parquet_path: Path) -> int:
    con = duckdb.connect()
    try:
        return con.execute(
            "SELECT COUNT(*) FROM read_parquet(?)",
            [parquet_path.as_posix()],
        ).fetchone()[0]
    finally:
        con.close()


@pytest.mark.parametrize("include_gb", [False, True], ids=["islands-only", "mixed"])
def test_ngd_islands_build(tmp_path: Path, include_gb: bool) -> None:
    settings = _settings(tmp_path)
    settings.processing.num_chunks = 1
    downloads = settings.paths.downloads_dir

    def make_csv(feature: str, *rows: dict[str, str]) -> str:
        fixture = Path(__file__).parent / "data" / f"add_gb_{feature}.csv"
        with fixture.open(newline="") as source:
            fieldnames = next(csv.reader(source))
        with io.StringIO(newline="") as result:
            writer = csv.DictWriter(result, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(rows)
            return result.getvalue()

    _write_zip(
        downloads / "add_isl_builtaddress.zip",
        {
            "add_isl_builtaddress.csv": make_csv(
                "builtaddress",
                {
                    "uprn": "1",
                    "fulladdress": "1 Test Road, Belfast, BT1 1AA",
                    "postcode": "BT1 1AA",
                    "classificationcode": "RD",
                    "description": "Built Address",
                },
            ),
            "add_isl_builtaddress_altadd.csv": make_csv(
                "builtaddress_altadd",
                {"uprn": "1", "fulladdress": "Test Road Alias", "postcode": "BT1 1AA"},
                {
                    "uprn": "1",
                    "fulladdress": "Test Road Alias",
                    "postcode": "BT1 1AA",
                    "floorlevel": "6TH AND 7TH LEVELS",
                },
            ),
        },
    )
    _write_zip(
        downloads / "add_isl_royalmailaddress.zip",
        {
            "add_isl_royalmailaddress.csv": make_csv(
                "royalmailaddress",
                {
                    "uprn": "1",
                    "postcode": "BT1 1AA",
                    "organisationname": "Test Office",
                    "matchedaddressfeaturetype": "Built Address",
                },
                {
                    "uprn": "3",
                    "postcode": "IM1 1AA",
                    "organisationname": "Delivery Point",
                    "matchedaddressfeaturetype": "Historic Address",
                },
                {
                    "uprn": "4",
                    "postcode": "BT1 1AA",
                    "organisationname": "Planned Office",
                    "matchedaddressfeaturetype": "Prebuild Address",
                },
                {
                    "uprn": "5",
                    "postcode": "BT1 1AA",
                    "organisationname": "Excluded Object",
                    "matchedaddressfeaturetype": "Non Addressable Object",
                },
                {
                    "uprn": "5",
                    "postcode": "BT1 1AA",
                    "organisationname": "Excluded Object Alias",
                    "matchedaddressfeaturetype": "Non-Addressable Object",
                },
            ),
        },
    )
    _write_zip(
        downloads / "add_isl_prebuildaddress.zip",
        {
            "add_isl_prebuildaddress.csv": make_csv(
                "prebuildaddress",
                {
                    "uprn": "4",
                    "fulladdress": "Planned Office",
                    "postcode": "BT1 1AA",
                    "classificationcode": "CO",
                    "description": "Prebuild Address",
                },
            ),
        },
    )
    _write_zip(
        downloads / "add_isl_nonaddressableobject.zip",
        {
            "add_isl_nonaddressableobject.csv": make_csv(
                "builtaddress",
                {
                    "uprn": "5",
                    "fulladdress": "Excluded Object",
                    "postcode": "BT1 1AA",
                    "description": "Non Addressable Object",
                    "floorlevel": "1",
                },
            ),
        },
    )
    _write_zip(
        downloads / "add_isl_historicaddress.zip",
        {
            "add_isl_historicaddress.csv": make_csv(
                "historicaddress",
                {
                    "uprn": "3",
                    "fulladdress": "Old Address",
                    "postcode": "IM1 1AA",
                    "classificationcode": "RD",
                    "description": "Historic Address",
                },
            ),
        },
    )
    if include_gb:
        _write_zip(
            downloads / "add_gb_builtaddress.zip",
            {
                "add_gb_builtaddress.csv": make_csv(
                    "builtaddress",
                    {
                        "uprn": "2",
                        "fulladdress": "2 Test Road, London, SW1A 1AA",
                        "postcode": "SW1A 1AA",
                        "classificationcode": "RD",
                        "description": "Built Address",
                        "lowertierlocalauthoritygsscode": "E09000033",
                    },
                ),
            },
        )

    # Leave a cached Islands historic parquet from before the exclusion changed.
    extracted = extract.run_extract_step(settings)
    historic = next(path for path in extracted if path.name == "add_isl_historicaddress.parquet")
    settings.processing.ngd_excluded_stems = ["historicaddress"]
    assert historic not in extract.run_extract_step(settings)
    assert historic.exists()

    output_files = run_flatfile_step(settings)
    assert len(output_files) == 1

    def comparable_rows(result: duckdb.DuckDBPyRelation) -> list[tuple[object, ...]]:
        rows = []
        for row in result.order("unique_id, address_concat").fetchall():
            if row[:2] == (1, "Test Road Alias"):
                # Either floor level is valid when the address priorities tie.
                assert row[-1] in (None, "6TH AND 7TH LEVELS")
                row = (*row[:-1], None)
            rows.append(row)
        return rows

    with duckdb.connect() as con:
        baseline = comparable_rows(con.read_parquet(str(output_files[0])))
    rows = [(row[0], row[3], row[4], row[6], row[7]) for row in baseline]
    expected = {
        (1, "add_isl_builtaddress.parquet", "RD", None, None),
        (1, "add_isl_builtaddress_altadd.parquet", "RD", None, None),
        (1, "add_isl_royalmailaddress.parquet", "RD", None, None),
        (3, "add_isl_royalmailaddress.parquet", None, None, None),
        (4, "add_isl_prebuildaddress.parquet", "CO", None, None),
    }
    if include_gb:
        expected.add((2, "add_gb_builtaddress.parquet", "RD", "E09000033", None))
    assert len(rows) == len(expected)
    assert set(rows) == expected

    settings.processing.num_chunks = 2
    chunk_files = run_flatfile_step(settings, force=True)
    assert len(chunk_files) == 2
    with duckdb.connect() as con:
        chunk_result = con.read_parquet([str(path) for path in chunk_files])
        assert comparable_rows(chunk_result) == baseline


@pytest.mark.parametrize("extract_to_disk", [False, True], ids=["streaming", "disk"])
def test_ngd_converts_only_selected_zip_members(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    extract_to_disk: bool,
) -> None:
    settings = _settings(tmp_path)
    assert settings.processing.ngd_extract_to_disk is True
    settings.processing.ngd_extract_to_disk = extract_to_disk
    _write_zip(
        settings.paths.downloads_dir / "add_gb_builtaddress.zip",
        {
            "nested/add_gb_builtaddress.csv": 'uprn,fulladdress\n1,"One\nStreet"\n2,Two Street\n',
            "nested/add_gb_builtaddress_altadd.csv": "uprn,fulladdress\n3,Three Street\n",
            "nested/add_gb_builtaddress_rltenty.csv": "uprn,related\n1,99\n",
        },
    )
    _write_zip(
        settings.paths.downloads_dir / "add_gb_streetaddress.zip",
        {"add_gb_streetaddress.csv": "streetid,name\n1,One Street\n"},
    )

    original_open = zipfile.ZipFile.open
    barrier = Barrier(2, timeout=5)
    archive_handles = []

    def open_consumed_member(archive, name, *args, **kwargs):
        member_name = name.filename if isinstance(name, zipfile.ZipInfo) else name
        assert not member_name.endswith(("_rltenty.csv", "streetaddress.csv"))
        if extract_to_disk:
            archive_handles.append(archive)
            barrier.wait()
        return original_open(archive, name, *args, **kwargs)

    def missing_rapidgzip() -> None:
        assert extract_to_disk, "ZIP streaming mode should not look up rapidgzip"

    monkeypatch.setattr(extract, "find_rapidgzip", missing_rapidgzip)
    monkeypatch.setattr(extract, "_available_cpu_count", lambda: 8)
    monkeypatch.setattr(zipfile.ZipFile, "open", open_consumed_member)
    with caplog.at_level("INFO"):
        outputs = extract.run_extract_step(settings, force=True)

    assert [path.name for path in outputs] == [
        "add_gb_builtaddress.parquet",
        "add_gb_builtaddress_altadd.parquet",
    ]
    with duckdb.connect() as con:
        assert con.read_parquet(str(outputs[0])).order("uprn").fetchall() == [
            (1, "One\nStreet"),
            (2, "Two Street"),
        ]
        assert con.read_parquet(str(outputs[1])).fetchall() == [(3, "Three Street")]
    if extract_to_disk:
        assert len(archive_handles) == 2
        assert archive_handles[0] is not archive_handles[1]
        assert "2 concurrent jobs and 4 DuckDB threads per job" in caplog.text
        assert any(
            record.levelname == "WARNING" and "rapidgzip" in record.message
            for record in caplog.records
        )
    else:
        assert "Streaming NGD ZIP members directly to Parquet" in caplog.text
        assert "processing.ngd_extract_to_disk" in caplog.text
        assert "substantially more temporary disk space" in caplog.text
    assert not list(settings.paths.extracted_dir.rglob("*.csv"))
    assert not list(settings.paths.extracted_dir.glob("tmp_ngd_extract_*"))


@pytest.mark.parametrize("decoder_fails", [False, True], ids=["rapidgzip", "decoder-retry"])
def test_ngd_disk_extraction_with_rapidgzip_and_decoder_fallback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    decoder_fails: bool,
) -> None:
    settings = _settings(tmp_path)
    settings.processing.ngd_extract_to_disk = True
    monkeypatch.setattr(extract, "_available_cpu_count", lambda: 32)
    stem = "add_isl_builtaddress"
    path = settings.paths.downloads_dir / f"{stem}.zip"
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as archive:
        archive.writestr("ignored.csv", "unused")
        with archive.open(f"{stem}.csv", "w", force_zip64=True) as member:
            member.write(b'uprn,fulladdress\n1,"First line\nSecond line"\n')

    command = parallel_zip.find_rapidgzip()
    if command is None and not decoder_fails:
        pytest.skip("rapidgzip CLI is unavailable")
    monkeypatch.setattr(extract, "find_rapidgzip", lambda: command or "rapidgzip")

    commands: list[list[str]] = []
    original_run = subprocess.run

    def run_decoder(args, **kwargs):
        commands.append(args)
        if decoder_fails:
            Path(args[args.index("--output") + 1]).write_bytes(b"incorrect prefix")
            return subprocess.CompletedProcess(args, 1, stderr=b"test decoder failed")
        return original_run(args, **kwargs)

    monkeypatch.setattr(parallel_zip.subprocess, "run", run_decoder)
    with caplog.at_level("WARNING"):
        [output] = extract.run_extract_step(settings)

    [args] = commands
    assert args[args.index("--decoder-parallelism") + 1] == "16"
    assert "--verify" in args
    csv_path = Path(args[args.index("--output") + 1])
    assert csv_path.is_relative_to(settings.paths.extracted_dir.resolve())
    assert Path(args[-1]).is_relative_to(settings.paths.extracted_dir.resolve())
    assert ("Retrying with the standard ZIP reader" in caplog.text) == decoder_fails
    with duckdb.connect() as con:
        assert con.read_parquet(str(output)).fetchall() == [(1, "First line\nSecond line")]
    assert not list(settings.paths.extracted_dir.rglob("*.csv"))
    assert not list(settings.paths.extracted_dir.glob("tmp_ngd_extract_*"))


def test_ngd_disk_extraction_throttles_and_rejects_insufficient_scratch_space(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    settings = _settings(tmp_path)
    settings.processing.ngd_extract_to_disk = True
    payload = "uprn,fulladdress\n" + "".join(f"{i},Address line {i}\n" for i in range(200))
    _write_zip(
        settings.paths.downloads_dir / "add_gb_builtaddress.zip",
        {
            "add_gb_builtaddress.csv": payload,
            "add_gb_builtaddress_altadd.csv": payload,
        },
    )
    monkeypatch.setattr(extract, "find_rapidgzip", lambda: None)
    monkeypatch.setattr(extract, "_available_cpu_count", lambda: 8)

    single_member_estimate = len(payload.encode()) + (len(payload.encode()) // 4)
    monkeypatch.setattr(
        extract.shutil,
        "disk_usage",
        lambda _: SimpleNamespace(
            total=single_member_estimate * 2, used=0, free=single_member_estimate + 100
        ),
    )
    with caplog.at_level("INFO"):
        outputs = extract.run_extract_step(settings, force=True)
    assert len(outputs) == 2
    assert "up to 1 concurrent jobs and 8 DuckDB threads per job" in caplog.text

    monkeypatch.setattr(
        extract.shutil,
        "disk_usage",
        lambda _: SimpleNamespace(
            total=single_member_estimate, used=single_member_estimate - 10, free=10
        ),
    )
    with pytest.raises(ValueError, match="ngd_extract_to_disk requires at least"):
        extract.run_extract_step(settings, force=True)


def test_ngd_rapidgzip_does_not_retry_unrecoverable_os_errors(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    archive_path = tmp_path / "add_gb_builtaddress.zip"
    _write_zip(archive_path, {"add_gb_builtaddress.csv": "uprn,fulladdress\n1,One Street\n"})
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    csv_path = scratch / "source.csv"

    def fail_run(args, **kwargs):
        Path(args[args.index("--output") + 1]).write_bytes(b"partial")
        raise OSError(errno.ENOSPC, "No space left on device")

    monkeypatch.setattr(parallel_zip.subprocess, "run", fail_run)
    with caplog.at_level("WARNING"), pytest.raises(OSError):
        parallel_zip.copy_zip_member(
            archive_path,
            "add_gb_builtaddress.csv",
            csv_path,
            "rapidgzip",
            scratch=scratch,
            decoder_threads=4,
        )

    assert "Retrying with the standard ZIP reader" not in caplog.text
    assert not csv_path.exists()
    assert not (scratch / "member.gz").exists()


def test_ngd_royal_mail_preserves_alphanumeric_po_box_numbers(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    settings.processing.ngd_keep_all_columns = True
    _write_zip(
        settings.paths.downloads_dir / "add_gb_royalmailaddress.zip",
        {
            "add_gb_royalmailaddress.csv": (
                "uprn,poboxnumber\n" + "1,123\n" * 1_100_000 + "2,A60\n3,00123\n"
            ),
        },
    )

    outputs = extract.run_extract_step(settings)

    assert len(outputs) == 1
    with duckdb.connect() as con:
        assert con.execute(
            "SELECT DISTINCT poboxnumber FROM read_parquet(?) ORDER BY poboxnumber",
            [str(outputs[0])],
        ).fetchall() == [("00123",), ("123",), ("A60",)]
    assert _count_rows(outputs[0]) == 1_100_002


@pytest.mark.parametrize("direct_zip", [True, False])
def test_ngd_uses_numeric_schema_and_preserves_other_columns_as_text(
    tmp_path: Path, direct_zip: bool
) -> None:
    settings = _settings(tmp_path)
    settings.processing.ngd_keep_all_columns = True
    content = (
        "UPRN,ParentUPRN,RootUPRN,HierarchyLevel,LowestFloorLevel,HighestFloorLevel,"
        "BuildingNumber,NewField\n"
        "123,100,100,2,-1,3.5,00123,00123\n"
        "124,,,,,,A60,A60\n"
    )
    if direct_zip:
        _write_zip(
            settings.paths.downloads_dir / "add_gb_builtaddress.zip",
            {"add_gb_builtaddress.csv": content},
        )
        outputs = extract.run_extract_step(settings)
    else:
        source = tmp_path / "add_gb_builtaddress.csv"
        source.write_text(content)
        outputs = [
            extract.convert_csv_to_parquet(
                source, tmp_path / "add_gb_builtaddress.parquet", settings=settings
            )
        ]

    with duckdb.connect() as con:
        result = con.read_parquet(str(outputs[0]))
        assert [str(dtype) for dtype in result.types] == [
            "BIGINT",
            "BIGINT",
            "BIGINT",
            "INTEGER",
            "DOUBLE",
            "DOUBLE",
            "VARCHAR",
            "VARCHAR",
        ]
        assert result.order("UPRN").fetchall() == [
            (123, 100, 100, 2, -1.0, 3.5, "00123", "00123"),
            (124, None, None, None, None, None, "A60", "A60"),
        ]


def test_ngd_rejects_invalid_numeric_metadata(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    source = tmp_path / "add_gb_builtaddress.csv"
    source.write_text("uprn,fulladdress,parentuprn\n1,One Road,invalid\n")

    with pytest.raises(duckdb.ConversionException, match="parentuprn"):
        extract.convert_csv_to_parquet(
            source, tmp_path / "add_gb_builtaddress.parquet", settings=settings
        )


def test_ngd_projected_sources_preserve_complete_fixture_build(tmp_path: Path) -> None:
    from ukam_os_builder.data_sources.ngd.to_flatfile import run_flatfile_step

    fixture_dir = Path(__file__).parent / "data"
    fixture_sources = {csv.stem: csv.read_text() for csv in fixture_dir.glob("*.csv")}
    # Exercise the remaining file families with the same synthetic source schemas.
    fixture_sources["add_gb_nonaddressableobject"] = fixture_sources["add_gb_prebuildaddress"]
    for stem in ("historicaddress", "nonaddressableobject", "prebuildaddress"):
        fixture_sources[f"add_gb_{stem}_altadd"] = fixture_sources["add_gb_builtaddress_altadd"]

    outputs = []
    for keep_all in (True, False):
        work = tmp_path / str(keep_all)
        work.mkdir()
        settings = _settings(work)
        settings.processing.ngd_keep_all_columns = keep_all
        settings.processing.num_chunks = 2
        for stem, content in sorted(fixture_sources.items()):
            _write_zip(
                settings.paths.downloads_dir / f"{stem}.zip",
                {f"nested/{stem}.csv": content},
            )
        extract.run_extract_step(settings)
        outputs.append(run_flatfile_step(settings))

    with duckdb.connect() as con:
        # The two chunks preserve all canonical values and multiplicities.
        for full, narrow in zip(outputs[0], outputs[1], strict=True):
            left = con.read_parquet(str(full))
            right = con.read_parquet(str(narrow))
            assert left.columns == right.columns and left.types == right.types
            left.create_view("l", replace=True)
            right.create_view("r", replace=True)
            assert con.sql("FROM l EXCEPT ALL FROM r").fetchall() == []
            assert con.sql("FROM r EXCEPT ALL FROM l").fetchall() == []


def test_ngd_raw_csv_extraction_keeps_side_members(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    members = {
        "add_gb_builtaddress.csv": "uprn,fulladdress\n1,One Street\n",
        "add_gb_builtaddress_rltenty.csv": "uprn,related\n1,99\n",
    }
    _write_zip(settings.paths.downloads_dir / "add_gb_builtaddress.zip", members)

    outputs = extract.run_extract_step(settings, force=True, convert_to_parquet=False)

    assert {path.name for path in outputs} == set(members)
    assert all(path.read_text() == members[path.name] for path in outputs)


def test_ngd_zip_member_exclusions_are_applied_before_conversion(tmp_path: Path) -> None:
    settings = _settings(tmp_path, exclusions=["historicaddress"])
    _write_zip(
        settings.paths.downloads_dir / "add_gb_builtaddress.zip",
        {
            "add_gb_builtaddress.csv": "uprn,fulladdress\n1,One Street\n",
            "add_gb_historicaddress.csv": "uprn,fulladdress\n2,Old Street\n",
        },
    )

    outputs = extract.run_extract_step(settings, force=True)

    assert [path.name for path in outputs] == ["add_gb_builtaddress.parquet"]


def test_abp_extract_still_materialises_csv(tmp_path: Path) -> None:
    settings = _settings(tmp_path, source="abp")
    _write_zip(
        settings.paths.downloads_dir / "AddressBasePremium_FULL_test.zip",
        {"AddressBasePremium_FULL_test.csv": "24,value\n"},
    )

    outputs = extract.run_extract_step(settings, force=True, convert_to_parquet=False)

    assert len(outputs) == 1
    assert outputs[0].suffix == ".csv"
    assert outputs[0].read_text() == "24,value\n"


def test_ngd_falls_back_to_csv_extraction_when_zip_filesystem_fails(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    settings = _settings(tmp_path)
    settings.processing.ngd_extract_to_disk = False
    _write_zip(
        settings.paths.downloads_dir / "add_gb_builtaddress.zip",
        {
            "add_gb_builtaddress.csv": "uprn,fulladdress,unused\n1,One Street,drop\n",
            "add_gb_builtaddress_rltenty.csv": "uprn,related\n1,99\n",
        },
    )

    def fail_filesystem(*args: object, **kwargs: object) -> object:
        raise OSError("ZIP filesystem unavailable")

    monkeypatch.setattr(extract.fsspec, "filesystem", fail_filesystem)

    with caplog.at_level("WARNING"):
        outputs = extract.run_extract_step(settings, force=True)

    assert [_count_rows(path) for path in outputs] == [1]
    with duckdb.connect() as con:
        assert con.read_parquet(str(outputs[0])).columns == ["uprn", "fulladdress"]
    assert not list(settings.paths.extracted_dir.rglob("*.csv"))
    assert not list(settings.paths.extracted_dir.glob("tmp_ngd_extract_*"))
    assert "falling back to temporary single-member CSV extraction" in caplog.text


def test_ngd_does_not_fallback_for_conversion_errors(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = _settings(tmp_path)
    settings.processing.ngd_extract_to_disk = False
    _write_zip(
        settings.paths.downloads_dir / "add_gb_builtaddress.zip",
        {"add_gb_builtaddress.csv": "uprn,fulladdress\n1,One Street\n"},
    )

    def fail_conversion(*args: object, **kwargs: object) -> list[Path]:
        raise duckdb.ConversionException("bad CSV conversion")

    monkeypatch.setattr(extract, "_convert_zip_to_parquet_direct", fail_conversion)

    with pytest.raises(duckdb.ConversionException, match="bad CSV conversion"):
        extract.run_extract_step(settings, force=True)

    assert not list(settings.paths.extracted_dir.rglob("*.csv"))


def test_ngd_does_not_fallback_for_output_errors(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = _settings(tmp_path)
    _write_zip(
        settings.paths.downloads_dir / "add_gb_builtaddress.zip",
        {"add_gb_builtaddress.csv": "uprn,fulladdress\n1,One Street\n"},
    )

    def fail_output(*args: object, **kwargs: object) -> Path:
        raise duckdb.IOException("output directory unavailable")

    monkeypatch.setattr(extract, "_copy_csv_source_to_parquet", fail_output)

    with pytest.raises(duckdb.IOException, match="output directory unavailable"):
        extract.run_extract_step(settings, force=True)

    assert not list(settings.paths.extracted_dir.rglob("*.csv"))


def test_ngd_reuses_direct_parquet_outputs_without_extracting_csv(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    _write_zip(
        settings.paths.downloads_dir / "add_gb_builtaddress.zip",
        {"add_gb_builtaddress.csv": 'FullAddress,Unused,UPRN\n"One, Street",keep,1\n,keep,2\n'},
    )

    first_outputs = extract.run_extract_step(settings, force=True)
    settings.processing.ngd_keep_all_columns = True
    second_outputs = extract.run_extract_step(settings, force=False)

    assert second_outputs == first_outputs
    assert not list(settings.paths.extracted_dir.rglob("*.csv"))
    with duckdb.connect() as con:
        actual = con.read_parquet(str(first_outputs[0]))
        assert actual.columns == ["FullAddress", "UPRN"]
        assert actual.order("UPRN").fetchall() == [("One, Street", 1), (None, 2)]

    assert extract.run_extract_step(settings, force=True) == first_outputs
    with duckdb.connect() as con:
        actual = con.read_parquet(str(first_outputs[0]))
        assert actual.columns == ["FullAddress", "Unused", "UPRN"]
        assert actual.order("UPRN").fetchall() == [("One, Street", "keep", 1), (None, "keep", 2)]


def test_ngd_rejects_duplicate_member_output_names(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    _write_zip(
        settings.paths.downloads_dir / "add_gb_builtaddress.zip",
        {
            "first/add_gb_builtaddress.csv": "uprn,fulladdress\n1,One Street\n",
            "second/add_gb_builtaddress.csv": "uprn,fulladdress\n2,Two Street\n",
        },
    )

    with pytest.raises(ValueError, match="same Parquet output"):
        extract.run_extract_step(settings, force=True)

    assert not list(settings.paths.extracted_dir.rglob("*.parquet"))
    assert not list(settings.paths.extracted_dir.rglob("*.csv"))


def test_ngd_rejects_duplicate_outputs_across_archives(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    _write_zip(
        settings.paths.downloads_dir / "add_gb_builtaddress.zip",
        {"add_gb_builtaddress.csv": "uprn,fulladdress\n1,One Street\n"},
    )
    _write_zip(
        settings.paths.downloads_dir / "add_gb_builtaddress_alt.zip",
        {"add_gb_builtaddress.csv": "uprn,fulladdress\n2,Two Street\n"},
    )

    with pytest.raises(ValueError, match="same Parquet output"):
        extract.run_extract_step(settings, force=True)

    assert not list(settings.paths.extracted_dir.rglob("*.parquet"))
    assert not list(settings.paths.extracted_dir.rglob("*.csv"))


@pytest.mark.parametrize("extract_to_disk", [False, True], ids=["streaming", "disk"])
def test_large_zip_csv_is_exact_with_multiple_writer_threads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, extract_to_disk: bool
) -> None:
    settings = _settings(tmp_path)
    settings.processing.ngd_extract_to_disk = extract_to_disk
    csv_path = tmp_path / "source.csv"
    expected_sql = (
        "SELECT i AS uprn, repeat('ADDRESS ', 20) || i::VARCHAR AS fulladdress "
        "FROM range(150000) AS t(i)"
    )
    with duckdb.connect() as con:
        con.execute(f"COPY ({expected_sql}) TO '{csv_path}' (HEADER)")
    with zipfile.ZipFile(
        settings.paths.downloads_dir / "add_gb_builtaddress.zip", "w", zipfile.ZIP_DEFLATED
    ) as archive:
        archive.write(csv_path, "add_gb_builtaddress.csv")

    original_connect = extract.create_duckdb_connection

    def parallel_connection(settings: Settings, **kwargs) -> duckdb.DuckDBPyConnection:
        con = original_connect(settings, **kwargs)
        con.execute("SET threads=8")
        return con

    monkeypatch.setattr(extract, "create_duckdb_connection", parallel_connection)
    [output] = extract.run_extract_step(settings)
    with duckdb.connect() as con:
        actual = con.read_parquet(str(output))
        assert actual.columns == ["uprn", "fulladdress"]
        assert [str(t) for t in actual.types] == ["BIGINT", "VARCHAR"]
        actual.create_view("actual")
        con.sql(expected_sql).create_view("expected")
        assert con.execute(
            "SELECT count(*) FROM ((FROM actual EXCEPT ALL FROM expected) "
            "UNION ALL (FROM expected EXCEPT ALL FROM actual))"
        ).fetchone() == (0,)
    assert not list(settings.paths.extracted_dir.rglob("*.csv"))
