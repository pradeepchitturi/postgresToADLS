import pandas as pd
import psycopg2
import json
import os
from azure.storage.filedatalake import DataLakeServiceClient
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

# --- Configuration ---
# PostgreSQL connection details
DB_NAME = "cricinfoscrape_db"
DB_USER = "postgres"
DB_PASSWORD = "password"
DB_HOST = "localhost"
DB_PORT = "5432"  # Default port

# ADLS Gen2 connection details (use environment variables for security)
ADLS_ACCOUNT_NAME = os.getenv("ADLS_ACCOUNT_NAME", "adlschitturidemo")  # FIXED
ADLS_ACCOUNT_KEY = os.getenv("ADLS_ACCOUNT_KEY")  # FIXED - removed placeholder text
ADLS_CONTAINER_NAME = "cricinfo-ipldataset"
# FIXED - Removed ADLS_ROOT_PATH as it's not needed for file paths

# Table to export and the key column for partitioning
TABLE_NAME = "raw.match_metadata"
PARTITION_KEY_COLUMN = "matchid"


def get_postgres_connection():
    """Establish connection to PostgreSQL."""
    try:
        conn = psycopg2.connect(
            dbname=DB_NAME,
            user=DB_USER,
            password=DB_PASSWORD,
            host=DB_HOST,
            port=DB_PORT
        )
        print("PostgreSQL connection established.")
        return conn
    except psycopg2.DatabaseError as e:
        print(f"Database connection error: {e}")
        return None


def get_adls_client():
    """Authenticate and get DataLakeServiceClient for ADLS Gen2."""
    try:
        if not ADLS_ACCOUNT_KEY:
            raise ValueError("ADLS_ACCOUNT_KEY environment variable not set")

        service_client = DataLakeServiceClient(
            account_url=f"https://{ADLS_ACCOUNT_NAME}.dfs.core.windows.net",
            credential=ADLS_ACCOUNT_KEY
        )
        print("ADLS connection established.")
        return service_client
    except Exception as e:
        print(f"ADLS connection error: {e}")
        return None


def upload_to_adls(service_client, container_name, file_path, data):
    """Upload data to ADLS Gen2."""
    try:
        # Get file system (container) client
        file_system_client = service_client.get_file_system_client(file_system=container_name)

        # Get file client
        file_client = file_system_client.get_file_client(file_path)

        # Upload data (this will overwrite if file exists)
        file_client.upload_data(data, overwrite=True)

        print(f"Successfully uploaded to ADLS: {file_path}")
    except Exception as e:
        print(f"ADLS upload error for {file_path}: {e}")


def process_table(table_name, partition_key_column):
    """Process table and upload partitioned data to ADLS."""
    conn = get_postgres_connection()
    if conn is None:
        return

    adls_client = get_adls_client()
    if adls_client is None:
        conn.close()
        return

    try:
        # 1. Read data into a pandas DataFrame
        sql_query = f"SELECT * FROM {table_name}"
        print(f"Executing query: {sql_query}")
        df = pd.read_sql(sql_query, conn)

        if df.empty:
            print(f"No data found in table {table_name}")
            return

        print(f"Found {len(df)} rows in {table_name}")

        # Ensure the partition key column exists
        if partition_key_column not in df.columns:
            print(f"Partition key column '{partition_key_column}' not found.")
            print(f"Available columns: {df.columns.tolist()}")
            return

        # 2. Partition data by key column
        unique_keys = df[partition_key_column].nunique()
        print(f"Partitioning by '{partition_key_column}' - {unique_keys} unique values")

        for key_value, group in df.groupby(partition_key_column):
            # Define ADLS directory path for partitioning
            # Format: table_name/partition_key=value/data.csv
            '''
            partition_path = f"IPL2025/{partition_key_column}={key_value}/{table_name}_data.csv"

            # 3. Write to CSV file and upload to ADLS
            csv_data = group.to_csv(index=False, encoding='utf-8')
            upload_to_adls(adls_client, ADLS_CONTAINER_NAME, partition_path, csv_data.encode('utf-8'))

            print(f"Processed partition: {partition_key_column}={key_value} ({len(group)} rows)")
            '''
            # OPTIONAL: 4. Write to JSON file (JSONL format)

            json_path = f"IPL2025/{partition_key_column}={key_value}/{table_name}_data.json"
            json_data = group.to_json(orient='records', lines=True)
            upload_to_adls(adls_client, ADLS_CONTAINER_NAME, json_path, json_data.encode('utf-8'))


        print(f"Successfully processed all partitions for {table_name}")

    except Exception as e:
        print(f"An error occurred during processing: {e}")
        import traceback
        traceback.print_exc()
    finally:
        if conn:
            conn.close()
            print("PostgreSQL connection closed.")


if __name__ == "__main__":
    # Set environment variables before running:
    # export ADLS_ACCOUNT_NAME="adlschitturidemo"
    # export ADLS_ACCOUNT_KEY="your_actual_access_key_here"

    # Or set them in code for testing (NOT recommended for production):
    # os.environ["ADLS_ACCOUNT_NAME"] = "adlschitturidemo"
    # os.environ["ADLS_ACCOUNT_KEY"] = "your_actual_access_key_here"

    # Validate environment variables
    if not os.getenv("ADLS_ACCOUNT_KEY"):
        print("ERROR: ADLS_ACCOUNT_KEY environment variable must be set")
        print("Set it using: export ADLS_ACCOUNT_KEY='your_key'")
        exit(1)

    process_table(TABLE_NAME, PARTITION_KEY_COLUMN)