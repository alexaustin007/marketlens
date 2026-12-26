CREATE OR REPLACE PROCEDURE MARKETLENS.STAGING.PROCESS_DOCUMENTS()
RETURNS VARCHAR
LANGUAGE PYTHON
RUNTIME_VERSION = '3.12'
PACKAGES = ('snowflake-snowpark-python', 'requests')
HANDLER = 'run'
EXTERNAL_ACCESS_INTEGRATIONS = (MARKETLENS_WORLD_BANK_ACCESS)
EXECUTE AS OWNER
AS
$$
import hashlib
import io
import requests

URL = "https://documents1.worldbank.org/curated/en/223241468305937132/pdf/FA01Conformed1.pdf"
STAGE = "@MARKETLENS.STAGING.DOCUMENT_STAGE/agreements/"

def run(session):
    response = requests.get(URL, timeout=30, allow_redirects=False)
    response.raise_for_status()
    pdf = response.content

    if response.status_code != 200 or not pdf.startswith(b"%PDF-"):
        raise ValueError("Expected a PDF from the World Bank")

    fingerprint = hashlib.sha256(pdf).hexdigest()
    filename = f"world-bank-4683-ta_{fingerprint}.pdf"

    result = session.file.put_stream(
        io.BytesIO(pdf),
        STAGE + filename,
        auto_compress=False,
        overwrite=False,
    )

    if result.status not in ("UPLOADED", "SKIPPED"):
        raise RuntimeError(f"Upload failed: {result.status}")

    return f"{result.status}: {filename}"
$$;

CREATE OR REPLACE PROCEDURE MARKETLENS.STAGING.BUILD_DOCUMENT_PAGES()
RETURNS VARCHAR
LANGUAGE PYTHON
RUNTIME_VERSION = '3.12'
PACKAGES = ('snowflake-snowpark-python')
HANDLER = 'run'
EXECUTE AS OWNER
AS
$$
MODEL = "snowflake-arctic-embed-l-v2.0-8k"
VERSION = "layout-v1"

def run(session):
    files = session.sql("""
        SELECT RELATIVE_PATH, MD5
        FROM DIRECTORY(@MARKETLENS.STAGING.DOCUMENT_STAGE)
        WHERE RELATIVE_PATH ILIKE '%.pdf'
    """).collect()

    added = 0
    reused = 0

    for path, checksum in files:
        if not checksum:
            raise ValueError(f"Missing checksum for {path}")

        key = [path, checksum, MODEL, VERSION]

        saved = session.sql("""
            SELECT PAGE_NUMBER, PAGE_COUNT
            FROM MARKETLENS.STAGING.DOCUMENT_PAGES
            WHERE SOURCE_FILE = ? AND FILE_HASH = ?
              AND EMBEDDING_MODEL = ? AND PARSE_VERSION = ?
            ORDER BY PAGE_NUMBER
        """, params=key).collect()

        if saved:
            if not all(row[0] == n and row[1] == len(saved)
                       for n, row in enumerate(saved, start=1)):
                raise RuntimeError(f"Incomplete saved pages for {path}")
            reused += 1
            continue

        count = session.sql(f"""
            INSERT INTO MARKETLENS.STAGING.DOCUMENT_PAGES
                (SOURCE_FILE, FILE_HASH, EMBEDDING_MODEL, PARSE_VERSION,
                 PAGE_NUMBER, PAGE_COUNT, PAGE_TEXT, PAGE_VECTOR)
            WITH parsed AS (
                SELECT PARSE_JSON(TO_VARCHAR(
                    AI_PARSE_DOCUMENT(
                        TO_FILE('@MARKETLENS.STAGING.DOCUMENT_STAGE', ?),
                        {{'mode': 'LAYOUT', 'page_split': TRUE}}
                    )
                )) AS doc
            ),
            pages AS (
                SELECT p.value:index::INT + 1 AS page_number,
                       doc:metadata:pageCount::INT AS page_count,
                       p.value:content::STRING AS page_text
                FROM parsed, LATERAL FLATTEN(INPUT => doc:pages) AS p
            ),
            checked AS (
                SELECT page_number, page_count, page_text
                FROM pages
                QUALIFY COUNT(*) OVER () = page_count
                    AND COUNT(DISTINCT page_number) OVER () = page_count
                    AND MIN(page_number) OVER () = 1
                    AND MAX(page_number) OVER () = page_count
                    AND COUNT(NULLIF(TRIM(page_text), '')) OVER () = page_count
            )
            SELECT ?, ?, ?, ?, page_number, page_count, page_text,
                   AI_EMBED('{MODEL}', page_text)
            FROM checked
        """, params=[path, *key]).collect()[0][0]

        if count == 0:
            raise RuntimeError(f"Check parsing or blank pages for {path}")
        added += count

    return f"Added {added} pages, reused {reused} PDFs"
$$;