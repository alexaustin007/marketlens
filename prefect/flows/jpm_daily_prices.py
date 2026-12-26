import os
from pathlib import Path
import re
import subprocess

from prefect import flow, get_run_logger, task
import snowflake.connector


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DBT_BIN = PROJECT_ROOT / "venv" / "dbt-cli" / "bin" / "dbt"


def connect_to_snowflake():
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["DBT_ENV_SECRET_MARKETLENS_PASSWORD"],
    )


@task(name="Load JPM prices", retries=2, retry_delay_seconds=10)
def load_jpm_prices() -> str:
    with connect_to_snowflake() as conn, conn.cursor() as cursor:
        cursor.execute("CALL MARKETLENS_DEV.RAW.LOAD_JPM_PRICES()")
        result = cursor.fetchone()

    message = result[0] if result and isinstance(result[0], str) else ""
    match = re.match(r"Staged (jpm_1day_[0-9a-f]{64}\.json);", message)
    if match is None:
        raise RuntimeError("The Snowflake loader did not return a JPM filename.")

    source_file = f"twelvedata/jpm/{match.group(1)}"
    get_run_logger().info("Snowflake returned file %s", source_file)
    return source_file


@task(name="Verify RAW file")
def verify_raw_file(source_file: str) -> None:
    with connect_to_snowflake() as conn, conn.cursor() as cursor:
        cursor.execute(
            """
            SELECT COUNT(*)
            FROM MARKETLENS_DEV.RAW.HISTORICAL_PRICES
            WHERE SOURCE_FILE = %s
            """,
            (source_file,),
        )
        (row_count,) = cursor.fetchone()

    if row_count != 1:
        raise RuntimeError(f"Expected one RAW row for {source_file}, found {row_count}.")
    get_run_logger().info("Verified exactly one RAW row for the file.")


@task(name="Build and test the JPM mart")
def build_jpm_mart() -> None:
    result = subprocess.run(
        [str(DBT_BIN), "build", "--project-dir", "dbt", "--select", "+fct_market_daily"],
        cwd=PROJECT_ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    get_run_logger().info("%s", result.stdout)
    result.check_returncode()


@flow(name="jpm-daily-prices")
def jpm_daily_prices() -> None:
    source_file = load_jpm_prices()
    verify_raw_file(source_file)
    build_jpm_mart()


if __name__ == "__main__":
    jpm_daily_prices()
