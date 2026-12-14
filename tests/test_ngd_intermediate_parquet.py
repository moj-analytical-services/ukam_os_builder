import duckdb
import pytest

from ukam_os_builder.os_builder import extract


@pytest.mark.parametrize(
    "source,codec,level", [("ngd", "zstd", 1), ("ngd", "gzip", None), ("abp", "zstd", 6)]
)
def test_only_ngd_zstd_intermediates_use_fast_compression(temp_settings, source, codec, level):
    temp_settings.source.type = source
    temp_settings.processing.parquet_compression = codec
    temp_settings.processing.parquet_compression_level = 6
    folder = temp_settings.paths.extracted_dir
    csv_path = folder / "input.csv"
    csv_path.write_text("uprn,postcode\n2,AB1\n1,AB2\n2,AB1\n")
    output = folder / "add_gb_builtaddress.parquet"
    queries = []

    class RecordingConnection:
        def execute(self, query, *args):
            queries.append(query)
            return con.execute(query, *args)

    with duckdb.connect() as con:
        con.execute("SET preserve_insertion_order = true")
        extract._copy_csv_source_to_parquet(
            RecordingConnection(), str(csv_path), output, False, temp_settings
        )
        if level is None:
            assert "COMPRESSION_LEVEL" not in queries[-1]
        else:
            assert f"COMPRESSION_LEVEL {level}" in queries[-1]
        assert con.execute("SELECT current_setting('preserve_insertion_order')").fetchone() == (
            source != "ngd",
        )
        assert con.execute(
            "SELECT * FROM read_parquet(?) ORDER BY uprn", [str(output)]
        ).fetchall() == [(1, "AB2"), (2, "AB1"), (2, "AB1")]
    assert temp_settings.processing.parquet_compression_level == 6
