import pandas as pd
import psycopg2
from psycopg2 import sql
import os
import logging
from datetime import datetime

# ✅ Configure Logging
LOG_DIR = "logs"
os.makedirs(LOG_DIR, exist_ok=True)
logging.basicConfig(
    filename=os.path.join(LOG_DIR, "feature_store.log"),
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)

# ✅ Define Paths
PARQUET_DIR = "data/transformed/"
DB_HOST = "localhost"
DB_NAME = "customer_churn_db"
DB_USER = "churn_user"
DB_PASSWORD = "REDACTED_SECRET"
DB_PORT = 5432

def get_db_connection():
    conn = psycopg2.connect(
        host=DB_HOST,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD,
        port=DB_PORT
    )
    return conn

def load_transformed_data():
    """Loads the latest transformed Parquet file."""
    transformed_files = sorted(os.listdir(PARQUET_DIR), reverse=True)
    if not transformed_files:
        raise FileNotFoundError("❌ No transformed Parquet files found!")

    latest_transformed_file = os.path.join(PARQUET_DIR, transformed_files[0])
    logging.info(f"✅ Loading transformed data from: {latest_transformed_file}")
    print(f"✅ Loading transformed data from: {latest_transformed_file}")

    df = pd.read_parquet(latest_transformed_file)
    return df

def create_feature_store_tables(df):
    """Creates Feature Store Table and Metadata Table in PostgreSQL."""
    conn = get_db_connection()
    cursor = conn.cursor()

    # Drop old tables if exist
    cursor.execute(sql.SQL("DROP TABLE IF EXISTS FeatureStore CASCADE"))
    cursor.execute(sql.SQL("DROP TABLE IF EXISTS FeatureMetadata CASCADE"))
    conn.commit()

    # Generate Feature Store Table Schema
    column_defs = []
    for col in df.columns:
        if df[col].dtype in ["float64", "int64"]:
            col_type = "REAL"
        else:
            col_type = "TEXT"
        column_defs.append(sql.SQL("{} {}").format(sql.Identifier(col), sql.SQL(col_type)))

    create_table_sql = sql.SQL("""
        CREATE TABLE FeatureStore (
            FeatureID SERIAL PRIMARY KEY,
            {fields},
            CreatedAt TIMESTAMP DEFAULT NOW(),
            version INT
        )
    """).format(fields=sql.SQL(", ").join(column_defs))

    # Create Feature Metadata Table
    create_metadata_sql = """
        CREATE TABLE FeatureMetadata (
            FeatureName TEXT PRIMARY KEY,
            Description TEXT,
            Source TEXT,
            version INT DEFAULT 1,
            CreatedAt TIMESTAMP DEFAULT NOW()
        )
    """

    cursor.execute(create_table_sql)
    cursor.execute(create_metadata_sql)
    conn.commit()
    cursor.close()
    conn.close()

    logging.info("✅ Feature Store & Metadata Tables Created Successfully.")
    print("✅ Feature Store & Metadata Tables Created Successfully.")

def store_features(df):
    """Stores all transformed features dynamically in PostgreSQL."""
    conn = get_db_connection()
    cursor = conn.cursor()

    cols = list(df.columns) + ["version"]  # Include Version in columns
    for _, row in df.iterrows():
        insert_sql = sql.SQL("INSERT INTO FeatureStore ({}) VALUES ({})").format(
            sql.SQL(', ').join(map(sql.Identifier, cols)),
            sql.SQL(', ').join(sql.Placeholder() * len(cols))
        )
        cursor.execute(insert_sql, list(row) + [1])  # Add Version=1

    conn.commit()
    cursor.close()
    conn.close()

    logging.info("✅ Features successfully stored in PostgreSQL.")
    print("✅ Features successfully stored in PostgreSQL.")

def store_feature_metadata(df):
    """Stores metadata for each feature with specific descriptions."""
    conn = get_db_connection()
    cursor = conn.cursor()

    feature_descriptions = {
        "Churn": "Indicates whether the customer churned (1) or not (0).",
        "Dependents": "Indicates if the customer has dependents (1) or not (0).",
        "engagement_score": "Numerical score representing customer engagement.",
        "gender": "Gender of the customer (0 for Female, 1 for Male).",
        "high_support_calls": "Flag if the customer made excessive support calls.",
        "InternetService_Fiber optic": "Indicates if the customer has fiber optic internet.",
        "InternetService_No": "Indicates if the customer has no internet service.",
        "last_purchase_recency": "Days since the last purchase by the customer.",
        "MultipleLines_No phone service": "Indicates if the customer has no phone service.",
        "MultipleLines_Yes": "Indicates if the customer has multiple lines.",
        "OnlineBackup_No internet service": "Indicates if the customer has no internet and no backup service.",
        "OnlineBackup_Yes": "Indicates if the customer has an online backup service.",
        "OnlineSecurity_No internet service": "Indicates if the customer has no internet and no security service.",
        "OnlineSecurity_Yes": "Indicates if the customer has an online security service.",
        "Partner": "Indicates if the customer has a partner (1) or not (0).",
        "PhoneService": "Indicates if the customer has a phone service (1) or not (0).",
        "SeniorCitizen": "Indicates if the customer is a senior citizen (1) or not (0).",
        "tenure": "Number of months the customer has stayed with the company.",
        "total_services_used": "Count of total services used by the customer."
    }

    for col in df.columns:
        description = feature_descriptions.get(col, "No description available.")
        cursor.execute("""
            INSERT INTO FeatureMetadata (FeatureName, Description, Source, version)
            VALUES (%s, %s, %s, %s)
        """, (col, description, "Data Transformation Pipeline", 1))

    conn.commit()
    cursor.close()
    conn.close()

    logging.info("✅ Feature metadata stored successfully.")
    print("✅ Feature metadata stored successfully.")

if __name__ == "__main__":
    df_transformed = load_transformed_data()
    create_feature_store_tables(df_transformed)
    store_features(df_transformed)
    store_feature_metadata(df_transformed)
