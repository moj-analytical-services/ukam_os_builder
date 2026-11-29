"""Transform NGD data to flatfile module.

Transforms the extracted parquet files into a single flatfile suitable for
UK address matching. This includes:
- Processing core feature types (Built Address, Historic Address, etc.)
- Processing alternate address records
- Processing Royal Mail addresses
- Handling Welsh language variants
- Deduplication with priority rules
"""

from __future__ import annotations

import logging
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from time import perf_counter

import duckdb

from ukam_os_builder._exceptions import ToFlatfileError
from ukam_os_builder.api.settings import Settings
from ukam_os_builder.data_sources.ngd.ngd_exclusions import (
    NGD_ADDRESS_PREFIXES,
    get_configured_ngd_excluded_stems,
    ngd_file_matches_excluded_stem,
)
from ukam_os_builder.os_builder.extract import _parse_duckdb_memory_limit_bytes
from ukam_os_builder.os_builder.output import Writer, build_writer

logger = logging.getLogger(__name__)

# Single-pass flatfile materialises all ~69M national addresses in memory (~20-25 GiB)
# and exports chunks concurrently. Require at least 64 GiB effective DuckDB memory so
# small machines (16-64 GiB host RAM) automatically remain on the low-RAM chunked loop.
SINGLE_PASS_MIN_MEMORY_BYTES = 64 * (1 << 30)


# Core features in metadata lookup priority order.
CORE_FEATURE_TYPES = {
    "builtaddress": "Built Address",
    "prebuildaddress": "Pre-Build Address",
    "nonaddressableobject": "Non-Addressable Object",
    "historicaddress": "Historic Address",
}
CORE_FEATURE_TYPE_BY_STEM = {
    f"{prefix}{feature}": label
    for prefix in NGD_ADDRESS_PREFIXES
    for feature, label in CORE_FEATURE_TYPES.items()
}
ALTADD_FEATURE_TYPE_BY_STEM = {
    f"{stem}_altadd": label for stem, label in CORE_FEATURE_TYPE_BY_STEM.items()
}
ROYAL_MAIL_STEMS = {f"{prefix}royalmailaddress" for prefix in NGD_ADDRESS_PREFIXES}
BUILT_ADDRESS_STEMS = {f"{prefix}builtaddress" for prefix in NGD_ADDRESS_PREFIXES}
FEATURE_TYPE_BY_STEM = {
    **CORE_FEATURE_TYPE_BY_STEM,
    **ALTADD_FEATURE_TYPE_BY_STEM,
    **dict.fromkeys(ROYAL_MAIL_STEMS, "Royal Mail Address"),
}

# Source fields consumed by the address and metadata views below. Keep names
# case-insensitive and preserve source column order when projecting during COPY.
CORE_SOURCE_COLUMNS = (
    "uprn",
    "fulladdress",
    "postcode",
    "classificationcode",
    "parentuprn",
    "rootuprn",
    "hierarchylevel",
    "floorlevel",
    "lowestfloorlevel",
    "highestfloorlevel",
    "addressstatus",
    "buildstatus",
    "alternatelanguage",
    "alternatelanguagefulladdress",
    "alternatelanguagesubname",
    "alternatelanguagename",
    "alternatelanguagenumber",
    "alternatelanguagestreetname",
    "alternatelanguagelocality",
    "alternatelanguagetownname",
    "alternatelanguageislandname",
    "lowertierlocalauthoritygsscode",
)
ALTADD_SOURCE_COLUMNS = (
    "uprn",
    "fulladdress",
    "postcode",
    "floorlevel",
    "lowestfloorlevel",
    "highestfloorlevel",
    "addressstatus",
)
ROYAL_MAIL_SOURCE_COLUMNS = (
    "uprn",
    "matchedaddressfeaturetype",
    "organisationname",
    "departmentname",
    "subbuildingname",
    "buildingname",
    "buildingnumber",
    "dependentthoroughfare",
    "thoroughfare",
    "doubledependentlocality",
    "dependentlocality",
    "posttown",
    "postcode",
    "welshdependentthoroughfare",
    "welshthoroughfare",
    "welshdoubledependentlocality",
    "welshdependentlocality",
    "welshposttown",
)
SOURCE_COLUMNS_BY_STEM = {
    **dict.fromkeys(CORE_FEATURE_TYPE_BY_STEM, CORE_SOURCE_COLUMNS),
    **dict.fromkeys(ALTADD_FEATURE_TYPE_BY_STEM, ALTADD_SOURCE_COLUMNS),
    **dict.fromkeys(ROYAL_MAIL_STEMS, ROYAL_MAIL_SOURCE_COLUMNS),
}

SOURCE_NUMERIC_TYPES = {
    "uprn": "BIGINT",
    "parentuprn": "BIGINT",
    "rootuprn": "BIGINT",
    "hierarchylevel": "INTEGER",
    "lowestfloorlevel": "DOUBLE",
    "highestfloorlevel": "DOUBLE",
}

# Priority order for metadata lookup (lower = higher priority)
CORE_FEATURE_PRIORITY = {
    f"{prefix}{feature}": priority
    for priority, feature in enumerate(CORE_FEATURE_TYPES, start=1)
    for prefix in NGD_ADDRESS_PREFIXES
}


def _create_metadata_lookup_view(
    con: duckdb.DuckDBPyConnection,
    parquet_files: list[Path],
    uprn_predicate: str | None = None,
) -> None:
    """Create a lookup view with metadata from all core feature files.

    This view is used to enrich Royal Mail and alternate address records
    with metadata (classificationcode, parentuprn, etc.) by UPRN lookup.

    Uses priority ranking (Built > Pre-Build > Non-Addressable > Historic)
    to dedupe when a UPRN exists in multiple core files.

    Args:
        con: DuckDB connection.
        parquet_files: Eligible parquet files for this build.
        uprn_predicate: Optional predicate for hash-based chunking.
    """
    where_clause = f"WHERE {uprn_predicate}" if uprn_predicate else ""

    # Build UNION ALL of all core files that exist
    union_parts = []
    built_parts = []
    for parquet_path in parquet_files:
        stem = parquet_path.stem.lower()
        if stem not in CORE_FEATURE_PRIORITY:
            continue
        union_parts.append(f"""
            SELECT
                CAST(uprn AS BIGINT) AS uprn,
                CAST(classificationcode AS VARCHAR) AS classificationcode,
                CAST(parentuprn AS BIGINT) AS parentuprn,
                CAST(rootuprn AS BIGINT) AS rootuprn,
                CAST(hierarchylevel AS INTEGER) AS hierarchylevel,
                CAST(floorlevel AS VARCHAR) AS floorlevel,
                CAST(lowestfloorlevel AS DOUBLE) AS lowestfloorlevel,
                CAST(highestfloorlevel AS DOUBLE) AS highestfloorlevel,
                {CORE_FEATURE_PRIORITY[stem]} AS source_priority
            FROM read_parquet('{parquet_path.as_posix()}')
            {where_clause}
        """)
        if stem in BUILT_ADDRESS_STEMS:
            built_parts.append(f"""
                SELECT
                    CAST(uprn AS BIGINT) AS uprn,
                    CAST(lowertierlocalauthoritygsscode AS VARCHAR) AS lowertierlocalauthoritygsscode
                FROM read_parquet('{parquet_path.as_posix()}')
                {where_clause}
            """)

    if not union_parts:
        logger.warning("No core feature files found. Metadata lookup will be empty.")
        con.execute("""
            CREATE OR REPLACE TEMP VIEW uprn_metadata_lookup AS
            SELECT
                CAST(NULL AS BIGINT) AS uprn,
                CAST(NULL AS VARCHAR) AS classificationcode,
                CAST(NULL AS BIGINT) AS parentuprn,
                CAST(NULL AS BIGINT) AS rootuprn,
                CAST(NULL AS INTEGER) AS hierarchylevel,
                CAST(NULL AS VARCHAR) AS floorlevel,
                CAST(NULL AS DOUBLE) AS lowestfloorlevel,
                CAST(NULL AS DOUBLE) AS highestfloorlevel
            WHERE 1=0
        """)
    else:
        union_sql = "\nUNION ALL\n".join(union_parts)

        sql = f"""
            CREATE OR REPLACE TEMP VIEW uprn_metadata_lookup AS
            WITH core_data AS (
                {union_sql}
            ),
            ranked AS (
                SELECT
                    *,
                    ROW_NUMBER() OVER (
                        PARTITION BY uprn
                        ORDER BY source_priority
                    ) AS rn
                FROM core_data
            )
            SELECT
                uprn,
                classificationcode,
                parentuprn,
                rootuprn,
                hierarchylevel,
                floorlevel,
                lowestfloorlevel,
                highestfloorlevel
            FROM ranked
            WHERE rn = 1;
        """
        con.execute(sql)

    if not built_parts:
        logger.warning("Built Address file not found. LTLA lookup will be empty.")
        con.execute("""
            CREATE OR REPLACE TEMP VIEW builtaddress_ltla_lookup AS
            SELECT
                CAST(NULL AS BIGINT) AS uprn,
                CAST(NULL AS VARCHAR) AS lowertierlocalauthoritygsscode
            WHERE 1=0
        """)
        return

    built_union_sql = "\nUNION ALL\n".join(built_parts)
    built_sql = f"""
        CREATE OR REPLACE TEMP VIEW builtaddress_ltla_lookup AS
        SELECT
            uprn,
            MAX(lowertierlocalauthoritygsscode) AS lowertierlocalauthoritygsscode
        FROM ({built_union_sql})
        GROUP BY uprn
    """
    con.execute(built_sql)


def _create_core_feature_view(
    con: duckdb.DuckDBPyConnection,
    view_name: str,
    parquet_path: Path,
    feature_type: str,
    uprn_predicate: str | None = None,
) -> None:
    """Create view for core feature types (Built, Historic, Pre-Build, Non-Addressable).

    These tables have fulladdress, classification fields, and Welsh language columns.
    Produces both English and Welsh (where available) address records.
    """
    where_clause = f"WHERE {uprn_predicate}" if uprn_predicate else ""
    sql = f"""
        CREATE OR REPLACE TEMP VIEW {view_name} AS
        WITH src AS (
            SELECT * FROM read_parquet('{parquet_path.as_posix()}')
            {where_clause}
        )
        -- English track
        SELECT
            CAST(uprn AS BIGINT) AS uprn,
            -- Strip postcode from end of fulladdress (format: "..., POSTCODE")
            CAST(
              CASE
                WHEN postcode IS NOT NULL AND fulladdress LIKE '%, ' || postcode
                THEN RTRIM(SUBSTR(fulladdress, 1, LENGTH(fulladdress) - LENGTH(postcode)), ', ')
                ELSE fulladdress
              END AS VARCHAR
            ) AS address_concat,
            CAST(postcode AS VARCHAR) AS postcode,
            '{parquet_path.name}' AS filename,
            CAST(classificationcode AS VARCHAR) AS classificationcode,
            CAST(parentuprn AS BIGINT) AS parentuprn,
            CAST(rootuprn AS BIGINT) AS rootuprn,
            CAST(hierarchylevel AS INTEGER) AS hierarchylevel,
            CAST(floorlevel AS VARCHAR) AS floorlevel,
            CAST(lowestfloorlevel AS DOUBLE) AS lowestfloorlevel,
            CAST(highestfloorlevel AS DOUBLE) AS highestfloorlevel,
            CAST(NULL AS VARCHAR) AS lowertierlocalauthoritygsscode,
            -- Internal columns for deduplication (not in final output)
            '{feature_type}' AS feature_type,
            CAST(addressstatus AS VARCHAR) AS address_status,
            CAST(buildstatus AS VARCHAR) AS build_status
        FROM src
        UNION ALL
        -- Welsh (if present) track
        SELECT
            CAST(uprn AS BIGINT) AS uprn,
            CAST(
              CASE
                -- For alternatelanguagefulladdress, strip postcode from end
                WHEN alternatelanguagefulladdress IS NOT NULL AND postcode IS NOT NULL
                     AND alternatelanguagefulladdress LIKE '%, ' || postcode
                THEN RTRIM(SUBSTR(alternatelanguagefulladdress, 1,
                     LENGTH(alternatelanguagefulladdress) - LENGTH(postcode)), ', ')
                WHEN alternatelanguagefulladdress IS NOT NULL
                THEN alternatelanguagefulladdress
                -- For component-based address, exclude postcode
                ELSE TRIM(BOTH ', ' FROM
                  COALESCE(alternatelanguagesubname || ', ', '') ||
                  COALESCE(alternatelanguagename || ', ', '') ||
                  COALESCE(alternatelanguagenumber || ', ', '') ||
                  COALESCE(alternatelanguagestreetname || ', ', '') ||
                  COALESCE(alternatelanguagelocality || ', ', '') ||
                  COALESCE(alternatelanguagetownname || ', ', '') ||
                  COALESCE(alternatelanguageislandname, '')
                )
              END AS VARCHAR
            ) AS address_concat,
            CAST(postcode AS VARCHAR) AS postcode,
            '{parquet_path.name}' AS filename,
            CAST(classificationcode AS VARCHAR) AS classificationcode,
            CAST(parentuprn AS BIGINT) AS parentuprn,
            CAST(rootuprn AS BIGINT) AS rootuprn,
            CAST(hierarchylevel AS INTEGER) AS hierarchylevel,
            CAST(floorlevel AS VARCHAR) AS floorlevel,
            CAST(lowestfloorlevel AS DOUBLE) AS lowestfloorlevel,
            CAST(highestfloorlevel AS DOUBLE) AS highestfloorlevel,
            CAST(NULL AS VARCHAR) AS lowertierlocalauthoritygsscode,
            -- Internal columns for deduplication (not in final output)
            '{feature_type}' AS feature_type,
            CAST(addressstatus AS VARCHAR) AS address_status,
            CAST(buildstatus AS VARCHAR) AS build_status
        FROM src
        WHERE lower(coalesce(alternatelanguage,'')) IN ('wel','cym','welsh','cymraeg')
          AND (
                alternatelanguagefulladdress IS NOT NULL
             OR alternatelanguagesubname IS NOT NULL
             OR alternatelanguagename IS NOT NULL
             OR alternatelanguagenumber IS NOT NULL
             OR alternatelanguagestreetname IS NOT NULL
             OR alternatelanguagelocality IS NOT NULL
             OR alternatelanguagetownname IS NOT NULL
             OR alternatelanguageislandname IS NOT NULL
          );
    """
    con.execute(sql)


def _create_altadd_view(
    con: duckdb.DuckDBPyConnection,
    view_name: str,
    parquet_path: Path,
    feature_type: str,
    uprn_predicate: str | None = None,
) -> None:
    """Create view for alternate address records.

    These tables have fewer fields - no classification columns.
    Metadata columns (classificationcode, parentuprn, etc.) are NULL here
    and will be enriched via UPRN lookup from core files.
    """
    where_clause = f"WHERE {uprn_predicate}" if uprn_predicate else ""
    sql = f"""
        CREATE OR REPLACE TEMP VIEW {view_name} AS
        SELECT
            CAST(uprn AS BIGINT) AS uprn,
            -- Strip postcode from end of fulladdress (format: "..., POSTCODE")
            CAST(
              CASE
                WHEN postcode IS NOT NULL AND fulladdress LIKE '%, ' || postcode
                THEN RTRIM(SUBSTR(fulladdress, 1, LENGTH(fulladdress) - LENGTH(postcode)), ', ')
                ELSE fulladdress
              END AS VARCHAR
            ) AS address_concat,
            CAST(postcode AS VARCHAR) AS postcode,
            '{parquet_path.name}' AS filename,
            CAST(NULL AS VARCHAR) AS classificationcode,
            CAST(NULL AS BIGINT) AS parentuprn,
            CAST(NULL AS BIGINT) AS rootuprn,
            CAST(NULL AS INTEGER) AS hierarchylevel,
            CAST(floorlevel AS VARCHAR) AS floorlevel,
            CAST(lowestfloorlevel AS DOUBLE) AS lowestfloorlevel,
            CAST(highestfloorlevel AS DOUBLE) AS highestfloorlevel,
            CAST(NULL AS VARCHAR) AS lowertierlocalauthoritygsscode,
            -- Internal columns for deduplication (not in final output)
            '{feature_type}' AS feature_type,
            CAST(addressstatus AS VARCHAR) AS address_status,
            CAST(NULL AS VARCHAR) AS build_status
        FROM read_parquet('{parquet_path.as_posix()}')
        {where_clause};
    """
    con.execute(sql)


def _create_royal_mail_view(
    con: duckdb.DuckDBPyConnection,
    view_name: str,
    parquet_path: Path,
    uprn_predicate: str | None = None,
) -> None:
    """Create view for Royal Mail Address records.

    Builds address from component fields. Produces both English and Welsh variants.
    Excludes records matched to non-addressable objects.
    All metadata columns are NULL here and will be enriched via UPRN lookup.
    """
    conditions = [
        "matchedaddressfeaturetype NOT IN ('Non-Addressable Object', 'Non Addressable Object')"
    ]
    if uprn_predicate:
        conditions.insert(0, uprn_predicate)
    where_clause = "WHERE " + " AND ".join(conditions)
    sql = f"""
        CREATE OR REPLACE TEMP VIEW {view_name} AS
        WITH src AS (
            SELECT * FROM read_parquet('{parquet_path.as_posix()}')
            {where_clause}
        )
        -- English
        SELECT
            CAST(uprn AS BIGINT) AS uprn,
            TRIM(BOTH ', ' FROM
                COALESCE(organisationname || ', ', '') ||
                COALESCE(departmentname   || ', ', '') ||
                COALESCE(subbuildingname  || ', ', '') ||
                COALESCE(buildingname     || ', ', '') ||
                COALESCE(CAST(buildingnumber AS VARCHAR) || ', ', '') ||
                COALESCE(dependentthoroughfare || ', ', '') ||
                COALESCE(thoroughfare     || ', ', '') ||
                COALESCE(doubledependentlocality || ', ', '') ||
                COALESCE(dependentlocality || ', ', '') ||
                COALESCE(posttown, '')
            ) AS address_concat,
            CAST(postcode AS VARCHAR) AS postcode,
            '{parquet_path.name}' AS filename,
            CAST(NULL AS VARCHAR) AS classificationcode,
            CAST(NULL AS BIGINT) AS parentuprn,
            CAST(NULL AS BIGINT) AS rootuprn,
            CAST(NULL AS INTEGER) AS hierarchylevel,
            CAST(NULL AS VARCHAR) AS floorlevel,
            CAST(NULL AS DOUBLE) AS lowestfloorlevel,
            CAST(NULL AS DOUBLE) AS highestfloorlevel,
            CAST(NULL AS VARCHAR) AS lowertierlocalauthoritygsscode,
            -- Internal columns for deduplication (not in final output)
            'Royal Mail Address' AS feature_type,
            CAST(NULL AS VARCHAR) AS address_status,
            CAST(NULL AS VARCHAR) AS build_status
        FROM src
        UNION ALL
        -- Welsh
        SELECT
            CAST(uprn AS BIGINT) AS uprn,
            TRIM(BOTH ', ' FROM
                COALESCE(organisationname || ', ', '') ||
                COALESCE(departmentname   || ', ', '') ||
                COALESCE(subbuildingname  || ', ', '') ||
                COALESCE(buildingname     || ', ', '') ||
                COALESCE(CAST(buildingnumber AS VARCHAR) || ', ', '') ||
                COALESCE(welshdependentthoroughfare || ', ', '') ||
                COALESCE(welshthoroughfare     || ', ', '') ||
                COALESCE(welshdoubledependentlocality || ', ', '') ||
                COALESCE(welshdependentlocality || ', ', '') ||
                COALESCE(welshposttown, '')
            ) AS address_concat,
            CAST(postcode AS VARCHAR) AS postcode,
            '{parquet_path.name}' AS filename,
            CAST(NULL AS VARCHAR) AS classificationcode,
            CAST(NULL AS BIGINT) AS parentuprn,
            CAST(NULL AS BIGINT) AS rootuprn,
            CAST(NULL AS INTEGER) AS hierarchylevel,
            CAST(NULL AS VARCHAR) AS floorlevel,
            CAST(NULL AS DOUBLE) AS lowestfloorlevel,
            CAST(NULL AS DOUBLE) AS highestfloorlevel,
            CAST(NULL AS VARCHAR) AS lowertierlocalauthoritygsscode,
            -- Internal columns for deduplication (not in final output)
            'Royal Mail Address' AS feature_type,
            CAST(NULL AS VARCHAR) AS address_status,
            CAST(NULL AS VARCHAR) AS build_status
        FROM src
        WHERE welshdependentthoroughfare IS NOT NULL
           OR welshthoroughfare IS NOT NULL
           OR welshdoubledependentlocality IS NOT NULL
           OR welshdependentlocality IS NOT NULL
           OR welshposttown IS NOT NULL;
    """
    con.execute(sql)


def _enrich_with_metadata(con: duckdb.DuckDBPyConnection) -> None:
    """Enrich all_full_addresses with metadata from core files.

    Uses COALESCE to preserve existing values (from core files)
    and fill in NULLs (from altadd and Royal Mail files) via
    the uprn_metadata_lookup table.
    """
    sql = """
        CREATE OR REPLACE TABLE all_full_addresses_enriched AS
        SELECT
            a.uprn,
            a.address_concat,
            a.postcode,
            a.filename,
            COALESCE(a.classificationcode, m.classificationcode) AS classificationcode,
            COALESCE(a.parentuprn, m.parentuprn) AS parentuprn,
            COALESCE(a.rootuprn, m.rootuprn) AS rootuprn,
            COALESCE(a.hierarchylevel, m.hierarchylevel) AS hierarchylevel,
            COALESCE(a.floorlevel, m.floorlevel) AS floorlevel,
            COALESCE(a.lowestfloorlevel, m.lowestfloorlevel) AS lowestfloorlevel,
            COALESCE(a.highestfloorlevel, m.highestfloorlevel) AS highestfloorlevel,
            b.lowertierlocalauthoritygsscode AS lowertierlocalauthoritygsscode,
            -- Internal columns for deduplication
            a.feature_type,
            a.address_status,
            a.build_status
        FROM all_full_addresses a
        LEFT JOIN uprn_metadata_lookup m ON a.uprn = m.uprn
        LEFT JOIN builtaddress_ltla_lookup b ON a.uprn = b.uprn;
    """
    con.execute(sql)


def _create_custom_level_rows(con: duckdb.DuckDBPyConnection) -> None:
    """Generate custom level-based address variants and insert into enriched table.

    Parses the ``floorlevel`` column (VARCHAR) from the enriched address table,
    maps integer floor levels to words (-1=BASEMENT … 6=SIXTH), and prepends the
    word to the existing ``address_concat`` to create additional address variants.

    These rows use ``feature_type='Custom Level'`` so they receive the lowest
    dedup priority and never override official address data.
    """
    sql = """
        INSERT INTO all_full_addresses_enriched (
            uprn,
            address_concat,
            postcode,
            filename,
            classificationcode,
            parentuprn,
            rootuprn,
            hierarchylevel,
            floorlevel,
            lowestfloorlevel,
            highestfloorlevel,
            lowertierlocalauthoritygsscode,
            feature_type,
            address_status,
            build_status
        )
        WITH level_parsed AS (
            SELECT
                uprn, address_concat, postcode, filename,
                classificationcode, parentuprn, rootuprn,
                lowertierlocalauthoritygsscode,
                hierarchylevel, floorlevel, lowestfloorlevel, highestfloorlevel,
                address_status, build_status,
                CASE
                    WHEN split_part(floorlevel, ',', 1) ~ '^-?[0-9]+$'
                        THEN CAST(split_part(floorlevel, ',', 1) AS INTEGER)
                    ELSE NULL
                END AS level_int
            FROM all_full_addresses_enriched
            WHERE floorlevel IS NOT NULL
              AND address_concat IS NOT NULL
              AND address_concat <> ''
              AND feature_type <> 'Non-Addressable Object'
        ),
        level_words AS (
            SELECT
                *,
                CASE level_int
                    WHEN -1 THEN 'BASEMENT'
                    WHEN 0 THEN 'GROUND'
                    WHEN 1 THEN 'FIRST'
                    WHEN 2 THEN 'SECOND'
                    WHEN 3 THEN 'THIRD'
                    WHEN 4 THEN 'FOURTH'
                    WHEN 5 THEN 'FIFTH'
                    WHEN 6 THEN 'SIXTH'
                END AS level_word
            FROM level_parsed
            WHERE level_int BETWEEN -1 AND 6
        )
        SELECT
            uprn,
            TRIM(concat(level_word, ' ', address_concat)) AS address_concat,
            postcode,
            'CUSTOM_LEVEL' AS filename,
            classificationcode,
            parentuprn,
            rootuprn,
            hierarchylevel,
            floorlevel,
            lowestfloorlevel,
            highestfloorlevel,
            lowertierlocalauthoritygsscode,
            'Custom Level' AS feature_type,
            address_status,
            build_status
        FROM level_words
        WHERE level_word IS NOT NULL;
    """
    con.execute(sql)


def _create_dedup_view(con: duckdb.DuckDBPyConnection) -> None:
    """Create deduplicated view of all addresses.

    Priority rules for deduplication:
    - Feature type: Built Address -> Pre-Build -> Royal Mail -> Historic -> Non-Addressable
    - Address status: Approved -> Provisional -> Alternative -> Historical
    - Build status: Built Complete -> Under Construction -> Prebuild -> Historic -> Demolished

    Excludes Non-Addressable Objects from output.
    Selects only target output columns (drops internal ranking columns).
    """
    dedup_sql = """
        CREATE OR REPLACE TEMP VIEW all_full_addresses_dedup AS
        WITH ranked AS (
          SELECT
            *,
            CASE feature_type
              WHEN 'Built Address' THEN 1
              WHEN 'Pre-Build Address' THEN 2
              WHEN 'Royal Mail Address' THEN 3
              WHEN 'Historic Address' THEN 4
              WHEN 'Non-Addressable Object' THEN 5
              WHEN 'Custom Level' THEN 6
              ELSE 9
            END AS feature_type_rank,
            CASE
              WHEN lower(coalesce(address_status, '')) = 'approved' THEN 1
              WHEN lower(coalesce(address_status, '')) = 'provisional' THEN 2
              WHEN lower(coalesce(address_status, '')) = 'alternative' THEN 3
              WHEN lower(coalesce(address_status, '')) = 'historical' THEN 9
              ELSE 5
            END AS address_status_rank,
            CASE
              WHEN lower(coalesce(build_status, '')) = 'built complete' THEN 1
              WHEN lower(coalesce(build_status, '')) = 'under construction' THEN 2
              WHEN lower(coalesce(build_status, '')) = 'prebuild' THEN 3
              WHEN lower(coalesce(build_status, '')) = 'historic' THEN 8
              WHEN lower(coalesce(build_status, '')) = 'demolished' THEN 9
              ELSE 5
            END AS build_status_rank,
            ROW_NUMBER() OVER (
              PARTITION BY uprn, address_concat
              ORDER BY
                feature_type_rank,
                address_status_rank,
                build_status_rank
            ) AS rn
          FROM all_full_addresses_enriched
          WHERE feature_type NOT IN ('Non-Addressable Object')
        )
        SELECT
          uprn AS unique_id,
          address_concat,
          postcode,
          filename,
          classificationcode,
          parentuprn,
          lowertierlocalauthoritygsscode,
                    floorlevel
        FROM ranked
        WHERE rn = 1;
    """
    con.execute(dedup_sql)


def _hash_partition_predicate(num_chunks: int, chunk_index: int) -> str:
    """Build a hash partition predicate for UPRN.

    Args:
        num_chunks: Total number of chunks.
        chunk_index: Zero-based chunk index.

    Returns:
        SQL predicate string for the partition.
    """
    return f"abs(hash(uprn)) % {num_chunks} = {chunk_index}"


def _ensure_uprn_column(con: duckdb.DuckDBPyConnection, parquet_paths: list[Path]) -> None:
    """Verify that UPRN exists in all required parquet schemas."""
    missing_uprn: list[str] = []

    for path in parquet_paths:
        columns = con.execute(
            f"DESCRIBE SELECT * FROM read_parquet('{path.as_posix()}')"
        ).fetchall()
        column_names = {row[0].lower() for row in columns}
        if "uprn" not in column_names:
            missing_uprn.append(path.name)

    if missing_uprn:
        missing_list = ", ".join(sorted(missing_uprn))
        raise ToFlatfileError("UPRN column missing from required parquet files: " + missing_list)


def run_flatfile_step(settings: Settings, force: bool = False) -> list[Path | str]:
    """Run the flatfile step of the pipeline.

    Transforms extracted parquet files into the final flatfile format
    suitable for UK address matching.

    Args:
        settings: Application settings.
        force: Force recreation even if output exists.

    Returns:
        List of output parquet file paths.

    Raises:
        ToFlatfileError: If transformation fails.
    """
    t0 = perf_counter()

    parquet_dir = settings.paths.extracted_dir / "parquet"
    destination = build_writer(settings, "ngd")
    existing_outputs = destination.existing_outputs(force)
    if existing_outputs:
        logger.info(
            "Output files already exist (%d files). Use --overwrite to regenerate.",
            len(existing_outputs),
        )
        return existing_outputs

    # Check parquet directory exists
    if not parquet_dir.exists():
        raise ToFlatfileError(
            f"Parquet directory not found: {parquet_dir}. Run --step extract first."
        )

    parquet_files = list(parquet_dir.glob("*.parquet"))
    ngd_excluded_stems = get_configured_ngd_excluded_stems(settings)
    if ngd_excluded_stems:
        original_count = len(parquet_files)
        parquet_files = [
            path
            for path in parquet_files
            if not ngd_file_matches_excluded_stem(path.name, ngd_excluded_stems)
        ]
        if len(parquet_files) != original_count:
            logger.info(
                "Skipped %d excluded NGD parquet file(s)",
                original_count - len(parquet_files),
            )
    if not parquet_files:
        raise ToFlatfileError(f"No parquet files found in {parquet_dir}. Run --step extract first.")

    logger.info("Processing %d parquet files from %s", len(parquet_files), parquet_dir)

    # Validate UPRN availability in all address parquet files
    address_parquet_files = [
        path for path in sorted(parquet_files) if path.stem.lower() in FEATURE_TYPE_BY_STEM
    ]

    if not address_parquet_files:
        raise ToFlatfileError("No valid address parquet files found to process.")

    logger.info("Checking UPRN availability in %d parquet files", len(address_parquet_files))
    with destination.connection() as con:
        _ensure_uprn_column(con, address_parquet_files)
        destination.prepare(con, force)
        output_files = _write_flatfiles(settings, destination, con, address_parquet_files)
        destination.finish()

    elapsed = perf_counter() - t0
    logger.info(
        "Flatfile step completed in %.2f seconds. Output: %d file(s)", elapsed, len(output_files)
    )
    return output_files


def _dedup_query_sql(*, chunk_expr: str | None = None) -> str:
    """Build SQL that appends custom floor-level variants via UNION ALL and deduplicates."""
    extra_col = f",\n            {chunk_expr} AS _chunk_id" if chunk_expr is not None else ""
    return f"""
        WITH base AS (
            SELECT
                uprn, address_concat, postcode, filename,
                classificationcode, parentuprn, rootuprn,
                hierarchylevel, floorlevel, lowestfloorlevel, highestfloorlevel,
                lowertierlocalauthoritygsscode,
                feature_type, address_status, build_status
            FROM all_full_addresses_enriched
            WHERE feature_type <> 'Non-Addressable Object'
        ),
        level_parsed AS (
            SELECT
                uprn, address_concat, postcode,
                classificationcode, parentuprn, rootuprn,
                hierarchylevel, floorlevel, lowestfloorlevel, highestfloorlevel,
                lowertierlocalauthoritygsscode,
                address_status, build_status,
                CASE
                    WHEN split_part(floorlevel, ',', 1) ~ '^-?[0-9]+$'
                        THEN CAST(split_part(floorlevel, ',', 1) AS INTEGER)
                    ELSE NULL
                END AS level_int
            FROM base
            WHERE floorlevel IS NOT NULL
              AND address_concat IS NOT NULL
              AND address_concat <> ''
        ),
        custom_levels AS (
            SELECT
                uprn,
                TRIM(concat(
                    CASE level_int
                        WHEN -1 THEN 'BASEMENT'
                        WHEN 0 THEN 'GROUND'
                        WHEN 1 THEN 'FIRST'
                        WHEN 2 THEN 'SECOND'
                        WHEN 3 THEN 'THIRD'
                        WHEN 4 THEN 'FOURTH'
                        WHEN 5 THEN 'FIFTH'
                        WHEN 6 THEN 'SIXTH'
                    END,
                    ' ',
                    address_concat
                )) AS address_concat,
                postcode,
                'CUSTOM_LEVEL' AS filename,
                classificationcode, parentuprn, rootuprn,
                hierarchylevel, floorlevel, lowestfloorlevel, highestfloorlevel,
                lowertierlocalauthoritygsscode,
                'Custom Level' AS feature_type,
                address_status, build_status
            FROM level_parsed
            WHERE level_int BETWEEN -1 AND 6
        ),
        combined AS (
            SELECT * FROM base
            UNION ALL
            SELECT * FROM custom_levels
        )
        SELECT
            uprn AS unique_id,
            address_concat,
            postcode,
            filename,
            classificationcode,
            parentuprn,
            lowertierlocalauthoritygsscode,
            floorlevel{extra_col}
        FROM combined
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY uprn, address_concat
            ORDER BY
                CASE feature_type
                    WHEN 'Built Address' THEN 1
                    WHEN 'Pre-Build Address' THEN 2
                    WHEN 'Royal Mail Address' THEN 3
                    WHEN 'Historic Address' THEN 4
                    WHEN 'Non-Addressable Object' THEN 5
                    WHEN 'Custom Level' THEN 6
                    ELSE 9
                END,
                CASE
                    WHEN lower(coalesce(address_status, '')) = 'approved' THEN 1
                    WHEN lower(coalesce(address_status, '')) = 'provisional' THEN 2
                    WHEN lower(coalesce(address_status, '')) = 'alternative' THEN 3
                    WHEN lower(coalesce(address_status, '')) = 'historical' THEN 9
                    ELSE 5
                END,
                CASE
                    WHEN lower(coalesce(build_status, '')) = 'built complete' THEN 1
                    WHEN lower(coalesce(build_status, '')) = 'under construction' THEN 2
                    WHEN lower(coalesce(build_status, '')) = 'prebuild' THEN 3
                    WHEN lower(coalesce(build_status, '')) = 'historic' THEN 8
                    WHEN lower(coalesce(build_status, '')) = 'demolished' THEN 9
                    ELSE 5
                END,
                filename,
                classificationcode NULLS LAST,
                floorlevel NULLS LAST,
                parentuprn NULLS LAST
        ) = 1
    """


def _should_use_single_pass(
    settings: Settings,
    con: duckdb.DuckDBPyConnection,
) -> bool:
    """Gate single-pass flatfile mode on effective DuckDB memory to protect small machines."""
    mode = settings.processing.flatfile_single_pass
    if mode == "never":
        return False
    if mode == "always":
        return True
    row = con.execute("SELECT current_setting('memory_limit')").fetchone()
    if not row or not isinstance(row[0], str):
        return False
    limit_bytes = _parse_duckdb_memory_limit_bytes(row[0])
    if limit_bytes is None:
        return False
    use_single = limit_bytes >= SINGLE_PASS_MIN_MEMORY_BYTES
    logger.info(
        "Flatfile mode auto-selection: DuckDB memory_limit=%s (%d bytes) -> %s",
        row[0],
        limit_bytes,
        "single-pass" if use_single else "low-RAM chunked",
    )
    return use_single


def _parquet_row_count(con: duckdb.DuckDBPyConnection, parquet_path: Path) -> int:
    row = con.execute(
        "SELECT COALESCE(SUM(row_group_num_rows), 0) FROM parquet_metadata(?)",
        [parquet_path.as_posix()],
    ).fetchone()
    return int(row[0]) if row else 0


def _write_flatfiles_single_pass(
    settings: Settings,
    destination: Writer,
    con: duckdb.DuckDBPyConnection,
    parquet_files: list[Path],
) -> list[Path | str]:
    """Single-pass NGD flatfile transform + parallel chunk export for high-RAM machines."""
    num_chunks = settings.processing.num_chunks
    con.execute("SET preserve_insertion_order = false")

    logger.info("Single-pass flatfile transformation (%d output chunk(s))...", num_chunks)
    _create_metadata_lookup_view(con, parquet_files, uprn_predicate=None)

    created_views: list[str] = []
    for path in parquet_files:
        stem = path.stem.lower()
        view_name = f"addr_{stem.replace('-', '_')}"
        if stem in CORE_FEATURE_TYPE_BY_STEM:
            _create_core_feature_view(con, view_name, path, CORE_FEATURE_TYPE_BY_STEM[stem], None)
        elif stem in ALTADD_FEATURE_TYPE_BY_STEM:
            _create_altadd_view(con, view_name, path, ALTADD_FEATURE_TYPE_BY_STEM[stem], None)
        else:
            _create_royal_mail_view(con, view_name, path, None)
        created_views.append(view_name)

    union_sql = " \nUNION ALL\n".join(f"SELECT * FROM {v}" for v in created_views)
    logger.info(
        "Enriching all addresses in a single pass across %d source views...", len(created_views)
    )
    con.execute(
        f"""
        CREATE OR REPLACE TABLE all_full_addresses_enriched AS
        SELECT
            a.uprn,
            a.address_concat,
            a.postcode,
            a.filename,
            COALESCE(a.classificationcode, m.classificationcode) AS classificationcode,
            COALESCE(a.parentuprn, m.parentuprn) AS parentuprn,
            COALESCE(a.rootuprn, m.rootuprn) AS rootuprn,
            COALESCE(a.hierarchylevel, m.hierarchylevel) AS hierarchylevel,
            COALESCE(a.floorlevel, m.floorlevel) AS floorlevel,
            COALESCE(a.lowestfloorlevel, m.lowestfloorlevel) AS lowestfloorlevel,
            COALESCE(a.highestfloorlevel, m.highestfloorlevel) AS highestfloorlevel,
            b.lowertierlocalauthoritygsscode AS lowertierlocalauthoritygsscode,
            a.feature_type,
            a.address_status,
            a.build_status
        FROM ({union_sql}) a
        LEFT JOIN uprn_metadata_lookup m ON a.uprn = m.uprn
        LEFT JOIN builtaddress_ltla_lookup b ON a.uprn = b.uprn;
        """
    )

    chunk_expr = "0" if num_chunks <= 1 else f"abs(hash(uprn)) % {num_chunks}"
    logger.info("Generating custom level variants and deduplicating in a single pass...")
    con.execute(
        f"CREATE OR REPLACE TABLE all_full_addresses_dedup_mat AS {_dedup_query_sql(chunk_expr=chunk_expr)};"
    )
    con.execute("DROP TABLE all_full_addresses_enriched;")

    counts = {
        int(cid): int(cnt)
        for cid, cnt in con.execute(
            "SELECT _chunk_id, COUNT(*) FROM all_full_addresses_dedup_mat GROUP BY _chunk_id"
        ).fetchall()
    }
    total_count = sum(counts.values())
    order_clause = (
        "ORDER BY postcode, unique_id" if settings.processing.sort_output_by_postcode else ""
    )

    def export_one(chunk_index: int, cursor: duckdb.DuckDBPyConnection) -> Path | str:
        chunk_count = counts.get(chunk_index, 0)
        where = "" if num_chunks <= 1 else f"WHERE _chunk_id = {chunk_index}"
        query = (
            "SELECT unique_id, address_concat, postcode, filename, "
            "classificationcode, parentuprn, lowertierlocalauthoritygsscode, floorlevel "
            f"FROM all_full_addresses_dedup_mat {where} {order_clause}"
        )
        return destination.write_query(
            cursor,
            query,
            chunk_index,
            chunk_count,
            compression=settings.processing.parquet_compression,
            compression_level=settings.processing.parquet_compression_level,
        )

    if num_chunks > 1 and not destination.is_remote:
        logger.info("Exporting %d chunks in parallel...", num_chunks)

        def export_with_cursor(idx: int) -> Path | str:
            cursor = con.cursor()
            try:
                return export_one(idx, cursor)
            finally:
                cursor.close()

        with ThreadPoolExecutor(max_workers=min(num_chunks, 10)) as pool:
            futures = [pool.submit(export_with_cursor, idx) for idx in range(num_chunks)]
            output_files = [f.result() for f in futures]
    else:
        output_files = [export_one(idx, con) for idx in range(num_chunks)]

    con.execute("DROP TABLE all_full_addresses_dedup_mat;")
    logger.info("Total addresses after deduplication: %d", total_count)
    return output_files


def _write_flatfiles(
    settings: Settings,
    destination: Writer,
    con: duckdb.DuckDBPyConnection,
    parquet_files: list[Path],
) -> list[Path | str]:
    if _should_use_single_pass(settings, con):
        return _write_flatfiles_single_pass(settings, destination, con, parquet_files)

    num_chunks = settings.processing.num_chunks

    # Export to parquet file(s)
    output_files: list[Path | str] = []
    total_count = 0

    def process_chunk(chunk_index: int, chunk_total: int) -> tuple[Path | str, int]:
        uprn_predicate = (
            None if chunk_total <= 1 else _hash_partition_predicate(chunk_total, chunk_index)
        )
        if uprn_predicate:
            logger.info("Applying chunk predicate: %s", uprn_predicate)

        # Create metadata lookup view (for enriching Royal Mail and altadd records)
        logger.debug("Creating metadata lookup view...")
        _create_metadata_lookup_view(con, parquet_files, uprn_predicate)

        created_views: list[str] = []

        for path in parquet_files:
            stem = path.stem.lower()
            view_name = f"addr_{stem.replace('-', '_')}"

            if stem in CORE_FEATURE_TYPE_BY_STEM:
                logger.debug("Creating core feature view for %s", path.name)
                _create_core_feature_view(
                    con, view_name, path, CORE_FEATURE_TYPE_BY_STEM[stem], uprn_predicate
                )

            elif stem in ALTADD_FEATURE_TYPE_BY_STEM:
                feature_type = ALTADD_FEATURE_TYPE_BY_STEM[stem]
                logger.debug("Creating alternate address view for %s", path.name)
                _create_altadd_view(con, view_name, path, feature_type, uprn_predicate)

            else:
                logger.debug("Creating Royal Mail view for %s", path.name)
                _create_royal_mail_view(con, view_name, path, uprn_predicate)
            created_views.append(view_name)

        logger.info("Created %d address views", len(created_views))

        # Union + enrich directly into all_full_addresses_enriched (avoids double table copy).
        union_sql = " \nUNION ALL\n".join(f"SELECT * FROM {v}" for v in created_views)
        logger.info("Enriching addresses with metadata from core files...")
        con.execute(
            f"""
            CREATE OR REPLACE TABLE all_full_addresses_enriched AS
            SELECT
                a.uprn,
                a.address_concat,
                a.postcode,
                a.filename,
                COALESCE(a.classificationcode, m.classificationcode) AS classificationcode,
                COALESCE(a.parentuprn, m.parentuprn) AS parentuprn,
                COALESCE(a.rootuprn, m.rootuprn) AS rootuprn,
                COALESCE(a.hierarchylevel, m.hierarchylevel) AS hierarchylevel,
                COALESCE(a.floorlevel, m.floorlevel) AS floorlevel,
                COALESCE(a.lowestfloorlevel, m.lowestfloorlevel) AS lowestfloorlevel,
                COALESCE(a.highestfloorlevel, m.highestfloorlevel) AS highestfloorlevel,
                b.lowertierlocalauthoritygsscode AS lowertierlocalauthoritygsscode,
                a.feature_type,
                a.address_status,
                a.build_status
            FROM ({union_sql}) a
            LEFT JOIN uprn_metadata_lookup m ON a.uprn = m.uprn
            LEFT JOIN builtaddress_ltla_lookup b ON a.uprn = b.uprn;
            """
        )

        # Fold custom level rows via UNION ALL and deduplicate in one view.
        logger.info("Creating deduplicated view...")
        con.execute(
            f"CREATE OR REPLACE TEMP VIEW all_full_addresses_dedup AS {_dedup_query_sql()};"
        )

        # For local writers, avoid executing the dedup WINDOW twice just to log COUNT(*);
        # read the exact row count from Parquet footer metadata after COPY instead.
        chunk_count = 0
        if destination.is_remote:
            count_result = con.execute("SELECT COUNT(*) FROM all_full_addresses_dedup").fetchone()
            chunk_count = count_result[0] if count_result else 0

        # Export chunk
        chunk_name = destination.chunk_name(chunk_index)

        logger.info("Exporting chunk %d/%d: %s", chunk_index + 1, chunk_total, chunk_name)

        order_clause = (
            "ORDER BY postcode, unique_id" if settings.processing.sort_output_by_postcode else ""
        )
        output_path = destination.write_query(
            con,
            f"SELECT * FROM all_full_addresses_dedup {order_clause}",
            chunk_index,
            chunk_count,
            compression=settings.processing.parquet_compression,
            compression_level=settings.processing.parquet_compression_level,
        )
        if not destination.is_remote and isinstance(output_path, Path):
            chunk_count = _parquet_row_count(con, output_path)
        logger.info(
            "Chunk %d/%d addresses after deduplication: %d",
            chunk_index + 1,
            chunk_total,
            chunk_count,
        )
        return output_path, chunk_count

    if num_chunks <= 1:
        output_path, chunk_count = process_chunk(0, 1)
        output_files.append(output_path)
        total_count = chunk_count
    else:
        logger.info("Splitting output into %d chunks...", num_chunks)

        for i in range(num_chunks):
            output_path, chunk_count = process_chunk(i, num_chunks)
            output_files.append(output_path)
            total_count += chunk_count

    logger.info("Total addresses after deduplication: %d", total_count)

    return output_files
