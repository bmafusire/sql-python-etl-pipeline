import os
import uuid
import logging
from datetime import datetime, timezone
import pandas as pd
from sqlalchemy import create_engine, text
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("etl_pipeline")


def get_db_engine():
    conn_str = os.getenv(
        "MSSQL_CONN_STR",
        "mssql+pyodbc://sa:StrongPassword!@localhost:1433/OperationalDW?driver=ODBC+Driver+18+for+SQL+Server&TrustServerCertificate=yes",
    )
    return create_engine(conn_str, fast_executemany=True)


def extract_transactions(source_path: str) -> pd.DataFrame:
    logger.info("Extracting records from %s", source_path)
    df = pd.read_csv(source_path)
    required_cols = {"transaction_id", "branch_code", "category_name", "amount_zar", "transaction_ts"}
    missing = required_cols - set(df.columns)
    if missing:
        raise ValueError(f"Missing required columns in source feed: {missing}")
    return df


def transform_transactions(df: pd.DataFrame, batch_id: uuid.UUID) -> pd.DataFrame:
    logger.info("Transforming %d raw records", len(df))
    cleaned = df.dropna(subset=["transaction_id", "branch_code", "amount_zar"]).copy()
    cleaned = cleaned.drop_duplicates(subset=["transaction_id"], keep="last")

    cleaned["branch_code"] = cleaned["branch_code"].astype(str).str.strip().str.upper()
    cleaned["category_name"] = cleaned["category_name"].fillna("Uncategorized").astype(str).str.strip()
    cleaned["amount_zar"] = pd.to_numeric(cleaned["amount_zar"], errors="coerce")
    cleaned = cleaned[cleaned["amount_zar"] > 0]

    cleaned["transaction_ts"] = pd.to_datetime(cleaned["transaction_ts"], utc=True).dt.tz_localize(None)
    cleaned["ingestion_batch_id"] = str(batch_id)

    logger.info("Transformation complete: %d valid records ready for load", len(cleaned))
    return cleaned


def load_to_warehouse(engine, df: pd.DataFrame, batch_id: uuid.UUID, started_at: datetime) -> None:
    rows_extracted = len(df)
    with engine.begin() as conn:
        df.to_sql(
            name="stg_transactions",
            schema="dw",
            con=conn,
            if_exists="append",
            index=False,
        )
        conn.execute(
            text("EXEC dw.usp_merge_transactions :batch_id"),
            {"batch_id": str(batch_id)},
        )
        conn.execute(
            text("""
                INSERT INTO dw.etl_audit_log
                    (batch_id, pipeline_name, rows_extracted, rows_loaded, status, started_at)
                VALUES
                    (:batch_id, :pipeline_name, :rows_extracted, :rows_loaded, 'SUCCESS', :started_at)
            """),
            {
                "batch_id": str(batch_id),
                "pipeline_name": "daily_operational_transactions",
                "rows_extracted": rows_extracted,
                "rows_loaded": rows_extracted,
                "started_at": started_at,
            },
        )
    logger.info("Batch %s merged successfully (%d rows)", batch_id, rows_extracted)


def run_pipeline(source_path: str = "data/sample_transactions.csv") -> None:
    batch_id = uuid.uuid4()
    started_at = datetime.now(timezone.utc).replace(tzinfo=None)
    engine = get_db_engine()

    try:
        raw_df = extract_transactions(source_path)
        clean_df = transform_transactions(raw_df, batch_id)
        load_to_warehouse(engine, clean_df, batch_id, started_at)
    except Exception as exc:
        logger.exception("Pipeline failed for batch %s: %s", batch_id, exc)
        with engine.begin() as conn:
            conn.execute(
                text("""
                    INSERT INTO dw.etl_audit_log
                        (batch_id, pipeline_name, rows_extracted, rows_loaded, status, error_message, started_at)
                    VALUES
                        (:batch_id, :pipeline_name, 0, 0, 'FAILED', :error_message, :started_at)
                """),
                {
                    "batch_id": str(batch_id),
                    "pipeline_name": "daily_operational_transactions",
                    "error_message": str(exc),
                    "started_at": started_at,
                },
            )
        raise


if __name__ == "__main__":
    run_pipeline()
