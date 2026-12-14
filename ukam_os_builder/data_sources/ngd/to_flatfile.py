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
from contextlib import closing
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
                        ORDER BY source_priority, classificationcode NULLS LAST,
                                 floorlevel NULLS LAST, parentuprn NULLS LAST,
                                 rootuprn NULLS LAST, hierarchylevel NULLS LAST,
                                 lowestfloorlevel NULLS LAST, highestfloorlevel NULLS LAST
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


def _enrich_with_metadata(con: duckdb.DuckDBPyConnection, union_sql: str) -> None:
    """Enrich the union of source views with metadata from core files.

    Uses COALESCE to preserve existing values (from core files)
    and fill in NULLs (from altadd and Royal Mail files) via
    the uprn_metadata_lookup table.
    """
    sql = f"""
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
        FROM ({union_sql}) a
        LEFT JOIN uprn_metadata_lookup m ON a.uprn = m.uprn
        LEFT JOIN builtaddress_ltla_lookup b ON a.uprn = b.uprn;
    """
    con.execute(sql)


def _create_variants_view(con: duckdb.DuckDBPyConnection) -> None:
    """Include floor-level variants without inserting them into the source table."""
    con.execute("""
        CREATE OR REPLACE TEMP VIEW address_variants AS
        WITH level_parsed AS (
            SELECT *,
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
        SELECT * FROM all_full_addresses_enriched
        UNION ALL
        SELECT * EXCLUDE (level_int, level_word) REPLACE (
            TRIM(concat(level_word, ' ', address_concat)) AS address_concat,
            'CUSTOM_LEVEL' AS filename,
            'Custom Level' AS feature_type
        )
        FROM level_words
    """)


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
                build_status_rank,
                -- Resolve equal priorities independently of scan and worker order.
                filename, classificationcode NULLS LAST, floorlevel NULLS LAST,
                parentuprn NULLS LAST, postcode NULLS LAST, lowertierlocalauthoritygsscode NULLS LAST
            ) AS rn
          FROM address_variants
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
    return f"abs(hash(CAST(uprn AS BIGINT))) % {num_chunks} = {chunk_index}"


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


def _prepare_addresses(
    con: duckdb.DuckDBPyConnection, parquet_files: list[Path], uprn_predicate: str | None
) -> None:
    """Build the same address and ranking views for a partition or the whole supply."""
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

    union_sql = "\nUNION ALL\n".join(f"SELECT * FROM {view}" for view in created_views)
    _enrich_with_metadata(con, union_sql)
    _create_variants_view(con)
    _create_dedup_view(con)


# The national build needs room for the enriched and deduplicated tables,
# the ranking window and concurrent postcode sorts.
SINGLE_PASS_MIN_MEMORY = 64 * 1024**3


def _should_use_single_pass(con: duckdb.DuckDBPyConnection) -> bool:
    limit = con.execute("SELECT current_setting('memory_limit')").fetchone()[0]
    return (_parse_duckdb_memory_limit_bytes(limit) or 0) >= SINGLE_PASS_MIN_MEMORY


def _write_flatfiles(
    settings: Settings,
    destination: Writer,
    con: duckdb.DuckDBPyConnection,
    parquet_files: list[Path],
) -> list[Path | str]:
    processing = settings.processing
    count = processing.num_chunks
    order = "ORDER BY postcode, unique_id" if processing.sort_output_by_postcode else ""

    def export(cursor: duckdb.DuckDBPyConnection, index: int, query: str) -> tuple[Path | str, int]:
        path, rows = destination.write_query(
            cursor,
            f"{query} {order}",
            index,
            compression=processing.parquet_compression,
            compression_level=processing.parquet_compression_level,
        )
        logger.info("Chunk %d/%d addresses after deduplication: %d", index + 1, count, rows)
        return path, rows

    if count > 1 and _should_use_single_pass(con):
        logger.info("Building all %d chunks in one pass", count)
        _prepare_addresses(con, parquet_files, None)
        # Worker cursors can see ordinary tables but not the parent cursor's temporary views.
        con.execute(f"""
            CREATE TABLE ranked_addresses AS
            SELECT *, abs(hash(unique_id)) % {count} AS chunk_id
            FROM all_full_addresses_dedup
        """)
        con.execute("DROP TABLE all_full_addresses_enriched")

        def export_chunk(index: int) -> tuple[Path | str, int]:
            query = f"SELECT * EXCLUDE (chunk_id) FROM ranked_addresses WHERE chunk_id = {index}"
            if destination.is_remote:
                return export(con, index, query)
            with closing(con.cursor()) as cursor:
                return export(cursor, index, query)

        # Cloud writers use the configured connection and record chunks in manifest order.
        if destination.is_remote:
            results = [export_chunk(i) for i in range(count)]
        else:
            with ThreadPoolExecutor(max_workers=min(count, 10)) as pool:
                results = list(pool.map(export_chunk, range(count)))
    else:
        logger.info("Building %d chunk(s) individually", count)
        results = []
        for i in range(count):
            predicate = _hash_partition_predicate(count, i) if count > 1 else None
            _prepare_addresses(con, parquet_files, predicate)
            results.append(export(con, i, "SELECT * FROM all_full_addresses_dedup"))

    logger.info("Total addresses after deduplication: %d", sum(rows for _, rows in results))
    return [path for path, _ in results]
