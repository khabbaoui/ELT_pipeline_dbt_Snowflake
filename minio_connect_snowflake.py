#!/usr/bin/env python3
import logging
import tempfile
import os
import re
from minio import Minio
from minio.error import S3Error
import pandas as pd
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas
from dotenv import load_dotenv
load_dotenv()


logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

# CONFIG
# MinIO
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT")
MINIO_ACCESS = os.getenv("MINIO_ACCESS")
MINIO_SECRET = os.getenv("MINIO_SECRET")
MINIO_BUCKET = os.getenv("MINIO_BUCKET")
#SNOWFLAKE
SF_USER = os.getenv("SF_USER")
SF_PWD = os.getenv("SF_PWD")
SF_ACCOUNT = os.getenv("SF_ACCOUNT")
SF_WAREHOUSE = os.getenv("SF_WAREHOUSE")
SF_DATABASE = os.getenv("SF_DATABASE")
SF_SCHEMA = os.getenv("SF_SCHEMA")
SF_ROLE = os.getenv("SF_ROLE")

CHUNKSIZE = 200_000

FILENAME_TO_TABLE = {
    "movies.csv": "RAW_MOVIES",
    "ratings.csv": "RAW_RATINGS",
    "tags.csv": "RAW_TAGS",
    "links.csv": "RAW_LINKS",
    "genome-scores.csv": "RAW_GENOMES_SCORES",
    "genome-tags.csv": "RAW_GENOMES_TAGS",
}
# ----------------------------------------------------

def get_minio_client():
    return Minio(MINIO_ENDPOINT, access_key=MINIO_ACCESS, secret_key=MINIO_SECRET, secure=False)

def get_snowflake_conn():
    return snowflake.connector.connect(
        user=SF_USER,
        password=SF_PWD,
        account=SF_ACCOUNT,
        warehouse=SF_WAREHOUSE,
        database=SF_DATABASE,
        schema=SF_SCHEMA,
        role=SF_ROLE,
        client_session_keep_alive=False
    )

def filename_to_table_name(key):
    fname = key.rsplit("/", 1)[-1].lower()
    if fname in FILENAME_TO_TABLE:
        return FILENAME_TO_TABLE[fname].upper()
    base = fname.rsplit(".", 1)[0]
    clean = re.sub(r"[^\w]", "_", base).upper()
    return f"RAW_{clean}"

def download_object_to_temp(minio_client, bucket, object_name):
    tmp = tempfile.NamedTemporaryFile(delete=False, prefix="minio_", suffix=".csv")
    tmp_path = tmp.name
    tmp.close()
    logging.info("Downloading %s -> %s", object_name, tmp_path)
    obj = None
    try:
        obj = minio_client.get_object(bucket, object_name)
        with open(tmp_path, "wb") as f:
            for data in obj.stream(32*1024):
                if not data:
                    break
                f.write(data)
        try:
            obj.close()
        except Exception:
            pass
        return tmp_path
    except Exception:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        raise
    finally:
        try:
            if obj:
                obj.release_conn()
        except Exception:
            pass

def move_object_to_processed(minio_client, bucket, object_name):
    dest = f"processed/{object_name}"
    logging.info("Moving %s -> %s", object_name, dest)
    try:
        minio_client.copy_object(bucket_name=bucket, object_name=dest, object_source=f"/{bucket}/{object_name}")
        minio_client.remove_object(bucket, object_name)
    except S3Error as e:
        logging.warning("Could not move object to processed/: %s. Leaving original in place.", e)

def normalize_df_columns(df):
    df = df.copy()
    df.columns = [re.sub(r"[^\w]", "_", str(c)).upper() for c in df.columns]
    return df

def ensure_table_exists(sf_conn, table_name, sample_df=None):
    """
    Create a safe varchar table if it doesn't exist.
    uses normalized column names.
    """
    table_name_u = table_name.upper()
    cur = sf_conn.cursor()
    try:
        # Use information_schema for a reliable check
        cur.execute(
            "SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES "
            f"WHERE TABLE_CATALOG = '{SF_DATABASE}' AND TABLE_SCHEMA = '{SF_SCHEMA}' AND TABLE_NAME = '{table_name_u}'"
        )
        exists = cur.fetchone()[0] > 0
        if exists:
            logging.info("Table %s exists.", table_name_u)
            return

        # build create statement from sample_df (normalized)
        if sample_df is not None and len(sample_df.columns) > 0:
            norm_cols = [re.sub(r"[^\w]", "_", str(c)).upper() for c in sample_df.columns]
            cols_defs = [f'"{c}" VARCHAR' for c in norm_cols]
        else:
            cols_defs = ['"RAW_LINE" VARCHAR']


        if 'SOURCE_FILE' not in [c.replace('"', '') for c in cols_defs]:
            cols_defs.append('"SOURCE_FILE" VARCHAR')

        create_sql = f'CREATE TABLE "{table_name_u}" ({", ".join(cols_defs)})'
        logging.info("Creating table: %s", create_sql)
        cur.execute(create_sql)
    finally:
        cur.close()

def ensure_column_exists(sf_conn, table_name, column_name="SOURCE_FILE"):
    table_name_u = table_name.upper()
    col_u = column_name.upper()
    cur = sf_conn.cursor()
    try:
        cur.execute(
            "SELECT COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS "
            f"WHERE TABLE_CATALOG = '{SF_DATABASE}' AND TABLE_SCHEMA = '{SF_SCHEMA}' "
            f"AND TABLE_NAME = '{table_name_u}' AND COLUMN_NAME = '{col_u}'"
        )
        exists = cur.fetchone()[0] > 0
        if not exists:
            logging.info("Adding missing column %s to %s", col_u, table_name_u)
            cur.execute(f'ALTER TABLE "{table_name_u}" ADD COLUMN "{col_u}" VARCHAR')
    finally:
        cur.close()



def load_file_into_sf(sf_conn, csv_path, table_name):
    logging.info("Loading local file %s into Snowflake table %s", csv_path, table_name)
    # read in chunks
    for i, chunk in enumerate(pd.read_csv(csv_path, chunksize=CHUNKSIZE, dtype=str, low_memory=True)):
        logging.info("Chunk %d rows=%d", i+1, len(chunk))
        chunk = normalize_df_columns(chunk)
        if "SOURCE_FILE" not in chunk.columns:
            chunk["SOURCE_FILE"] = os.path.basename(csv_path)
        ensure_column_exists(sf_conn, table_name, "SOURCE_FILE")
        success, nchunks, nrows, _ = write_pandas(sf_conn, chunk, table_name.upper())
        if not success:
            raise RuntimeError(f"write_pandas failed for {table_name} on chunk {i+1}")
        logging.info("Chunk %d loaded (%d rows)", i+1, nrows)

def main():
    minio_client = get_minio_client()
    sf_conn = get_snowflake_conn()
    try:
        logging.info("Listing objects in bucket: %s", MINIO_BUCKET)
        objects = list(minio_client.list_objects(MINIO_BUCKET, recursive=True))
    except Exception as e:
        logging.exception("Failed to list bucket objects: %s", e)
        return

    if not objects:
        logging.info("No objects found in bucket %s", MINIO_BUCKET)
        return

    for obj in objects:
        key = obj.object_name
        if not key.lower().endswith(".csv"):
            logging.info("Skipping non-CSV: %s", key)
            continue
        try:
            table_name = filename_to_table_name(key)
            logging.info("Processing %s -> %s", key, table_name)
            local_path = download_object_to_temp(minio_client, MINIO_BUCKET, key)
            sample = pd.read_csv(local_path, nrows=10, dtype=str) if os.path.getsize(local_path) > 0 else None
            ensure_table_exists(sf_conn, table_name, sample_df=sample)
            load_file_into_sf(sf_conn, local_path, table_name)
            move_object_to_processed(minio_client, MINIO_BUCKET, key)
            try:
                os.remove(local_path)
            except Exception:
                logging.warning("Could not remove temp file %s", local_path)
        except Exception as e:
            logging.exception("Failed processing %s: %s", key, e)
            continue

    try:
        sf_conn.close()
    except Exception:
        pass
    logging.info("All done.")

if __name__ == "__main__":
    main()
