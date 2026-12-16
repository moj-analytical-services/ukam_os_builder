import duckdb
import pytest

from ukam_os_builder.os_builder import extract


@pytest.mark.parametrize(
    "source,codec,expected",
    [
        ("ngd", "zstd", "SNAPPY"),
        ("ngd", "gzip", "SNAPPY"),
        ("abp", "zstd", "ZSTD"),
        ("abp", "gzip", "GZIP"),
    ],
)
def test_only_ngd_intermediates_always_use_snappy(temp_settings, source, codec, expected):
    temp_settings.source.type = source
    temp_settings.processing.parquet_compression = codec
    temp_settings.processing.parquet_compression_level = 6
    folder = temp_settings.paths.extracted_dir
    csv_path = folder / "input.csv"
    csv_path.write_text("uprn,postcode\n2,AB1\n1,AB2\n2,AB1\n")
    output = folder / "add_gb_builtaddress.parquet"

    with duckdb.connect() as con:
        con.execute("SET preserve_insertion_order = true")
        extract._copy_csv_source_to_parquet(con, str(csv_path), output, False, temp_settings)
        assert con.execute(
            "SELECT DISTINCT compression FROM parquet_metadata(?)", [str(output)]
        ).fetchall() == [(expected,)]
        assert con.execute("SELECT current_setting('preserve_insertion_order')").fetchone() == (
            source != "ngd",
        )
        assert con.execute(
            "SELECT * FROM read_parquet(?) ORDER BY uprn", [str(output)]
        ).fetchall() == [(1, "AB2"), (2, "AB1"), (2, "AB1")]
    assert temp_settings.processing.parquet_compression == codec
    assert temp_settings.processing.parquet_compression_level == 6
