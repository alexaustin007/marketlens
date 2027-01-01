import os

import snowflake.connector
from prefect import flow, get_run_logger, task


def connect_to_snowflake():
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["DBT_ENV_SECRET_MARKETLENS_PASSWORD"],
    )


@task(name="Download PDF", retries=2, retry_delay_seconds=10)
def download_document() -> None:
    logger = get_run_logger()

    with connect_to_snowflake() as conn, conn.cursor() as cursor:
        cursor.execute(
            "CALL MARKETLENS.STAGING.PROCESS_DOCUMENTS()"
        )
        result = cursor.fetchone()

    if not result or not str(result[0]).startswith(
        ("UPLOADED:", "SKIPPED:")
    ):
        raise RuntimeError("PDF download failed")

    logger.info("Download result: %s", result[0])


@task(name="Refresh document stage", retries=2, retry_delay_seconds=10)
def refresh_document_stage() -> None:
    logger = get_run_logger()

    with connect_to_snowflake() as conn, conn.cursor() as cursor:
        cursor.execute(
            """
            ALTER STAGE MARKETLENS.STAGING.DOCUMENT_STAGE
            REFRESH
            """
        )

    logger.info("Document stage refreshed successfully")


@task(name="Build document pages", retries=2, retry_delay_seconds=10)
def build_document_pages() -> None:
    logger = get_run_logger()

    with connect_to_snowflake() as conn, conn.cursor() as cursor:
        cursor.execute(
            "CALL MARKETLENS.STAGING.BUILD_DOCUMENT_PAGES()"
        )
        result = cursor.fetchone()

    if not result or not result[0]:
        raise RuntimeError("Document processing returned no result")

    logger.info("Processing result: %s", result[0])


@task(name="Validate document pages")
def validate_document_pages() -> None:
    logger = get_run_logger()

    with connect_to_snowflake() as conn, conn.cursor() as cursor:
        cursor.execute(
            """
            SELECT
                d.relative_path,
                MAX(p.page_count) AS expected_pages,
                COUNT(p.page_number) AS actual_pages,
                COUNT(DISTINCT p.page_number) AS unique_pages,
                COUNT(p.page_vector) AS embedded_pages,
                COUNT(NULLIF(TRIM(p.page_text), '')) AS text_pages,
                MIN(p.page_number) AS first_page,
                MAX(p.page_number) AS last_page,
                MIN(p.page_count) AS minimum_page_count,
                COUNT(p.page_count) AS populated_counts
            FROM DIRECTORY(
                @MARKETLENS.STAGING.DOCUMENT_STAGE
            ) AS d
            LEFT JOIN MARKETLENS.STAGING.DOCUMENT_PAGES AS p
                ON d.relative_path = p.source_file
                AND d.md5 = p.file_hash
                AND p.embedding_model =
                    'snowflake-arctic-embed-l-v2.0-8k'
                AND p.parse_version = 'layout-v1'
            WHERE d.relative_path ILIKE '%.pdf'
            GROUP BY d.relative_path
            """
        )

        results = cursor.fetchall()

    if not results:
        raise RuntimeError("No PDF files found in the stage")

    for row in results:
        (
            source_file,
            expected_pages,
            actual_pages,
            unique_pages,
            embedded_pages,
            text_pages,
            first_page,
            last_page,
            minimum_page_count,
            populated_counts,
        ) = row

        if (
            not expected_pages
            or expected_pages != actual_pages
            or expected_pages != unique_pages
            or expected_pages != embedded_pages
            or expected_pages != text_pages
            or expected_pages != minimum_page_count
            or expected_pages != populated_counts
            or first_page != 1
            or last_page != expected_pages
        ):
            raise ValueError(
                f"Validation failed for {source_file}. "
                f"Expected {expected_pages}, "
                f"found {actual_pages}, "
                f"unique {unique_pages}, "
                f"embedded {embedded_pages}"
            )

        logger.info(
            "Validated %s: %s pages and %s embeddings",
            source_file,
            actual_pages,
            embedded_pages,
        )

    logger.info("Validated %s documents successfully", len(results))


@flow(name="document-intelligence")
def document_intelligence(download_pdf: bool = False) -> None:

    if download_pdf:
        download_document()

    refresh_document_stage()
    build_document_pages()
    validate_document_pages()


if __name__ == "__main__":
    document_intelligence()