import pandas as pd
import numpy as np
import psycopg2
from psycopg2 import sql
import os
import logging
from sklearn.preprocessing import MinMaxScaler

# ✅ Configure logging
LOG_DIR = "logs"
os.makedirs(LOG_DIR, exist_ok=True)
logging.basicConfig(
    filename=os.path.join(LOG_DIR, "transformation.log"),
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
)

# ✅ Define Paths
PARQUET_DIR = "data/processed/parquet/"
TRANSFORMED_DIR = "data/transformed/"

def get_latest_prepared_parquet():
    """Finds the latest `customer_churn_prepared.parquet` file in the newest timestamped folder."""
    subdirs = sorted(os.listdir(PARQUET_DIR), reverse=True)  # Get latest folder first
    for subdir in subdirs:
        folder_path = os.path.join(PARQUET_DIR, subdir)
        if os.path.isdir(folder_path):
            prepared_file_path = os.path.join(folder_path, "customer_churn_prepared.parquet")
            if os.path.exists(prepared_file_path):
                return prepared_file_path
    raise FileNotFoundError("❌ No prepared Parquet files found.")

def load_data():
    """Loads the prepared Parquet file."""
    latest_prepared_file = get_latest_prepared_parquet()
    logging.info(f"✅ Loading prepared Parquet file: {latest_prepared_file}")
    print(f"✅ Loading prepared Parquet file: {latest_prepared_file}")
    df = pd.read_parquet(latest_prepared_file)
    return df

def transform_data(df):
    # ✅ 1️⃣ Recency Score (More recent = Higher score)
    df["last_purchase_recency"] = df["tenure"].apply(lambda x: 1 / (x + 1))

    # ✅ Convert bool → int for service columns
    service_cols = [col for col in df.columns if 
                    "MultipleLines" in col or 
                    "InternetService" in col or 
                    "OnlineSecurity" in col or 
                    "OnlineBackup" in col]
    if service_cols:
        df[service_cols] = df[service_cols].astype(int)

    # ✅ 2️⃣ Engagement Score (Sum of subscribed services → Already encoded as 0/1)
    if service_cols:
        df["engagement_score"] = df[service_cols].sum(axis=1)
        df["total_services_used"] = df[service_cols].sum(axis=1)

    # ✅ 3️⃣ High Support Calls (Flagging risky customers)
    if "OnlineSecurity_Yes" in df.columns:
        df["high_support_calls"] = np.where(df["OnlineSecurity_Yes"] == 0, 1, 0)

    # ✅ Scaling Numerical Features (Min-Max Scaling)
    # Exclude binary/service columns + derived flags from scaling
    binary_cols = service_cols + ["engagement_score", "total_services_used", "high_support_calls"]
    numerical_cols = [col for col in df.select_dtypes(include=["int64", "float64"]).columns
                      if col not in binary_cols + ["Churn"]]  # also keep Churn untouched

    if numerical_cols:
        minmax_scaler = MinMaxScaler()
        df[numerical_cols] = minmax_scaler.fit_transform(df[numerical_cols])

    logging.info("✅ Data Transformation Completed Successfully.")
    print("✅ Data Transformation Completed Successfully.")
    
    return df

def save_transformed_data(df):
    """Saves transformed dataset."""
    os.makedirs(TRANSFORMED_DIR, exist_ok=True)

    latest_folder = sorted(os.listdir(PARQUET_DIR), reverse=True)[0]
    transformed_file_path = os.path.join(TRANSFORMED_DIR, f"{latest_folder}_transformed.parquet")

    df.to_parquet(transformed_file_path, index=False)
    logging.info(f"📂 Transformed Data Saved: {transformed_file_path}")
    print(f"✅ Transformed Data Saved at: {transformed_file_path}")

def store_in_sql(df):
    """Stores transformed data into PostgreSQL."""
    conn = psycopg2.connect(
        host="localhost",
        dbname="customer_churn_db",
        user="churn_user",
        password="REDACTED_SECRET",
        port=5432
    )
    cursor = conn.cursor()
    
    table_name = "customer_churn_transformed"

    # ✅ Drop table if exists
    cursor.execute(sql.SQL("DROP TABLE IF EXISTS {}").format(sql.Identifier(table_name)))
    conn.commit()

    # ✅ Create table dynamically based on DataFrame columns
    column_defs = []
    for col in df.columns:
        if df[col].dtype == "int64":
            col_type = "INTEGER"
        elif df[col].dtype == "float64":
            col_type = "REAL"
        else:
            col_type = "TEXT"
        # Use Identifier to safely quote column names
        column_defs.append(sql.SQL("{} {}").format(sql.Identifier(col), sql.SQL(col_type)))

    create_table_sql = sql.SQL("CREATE TABLE {} ({})").format(
        sql.Identifier(table_name),
        sql.SQL(", ").join(column_defs)
    )
    cursor.execute(create_table_sql)
    conn.commit()

    # ✅ Insert data dynamically
    for _, row in df.iterrows():
        cols = list(row.index)
        values = [row[col] for col in cols]

        # 🔑 Convert numpy types → Python types
        values = [v.item() if hasattr(v, "item") else v for v in values]

        insert_sql = sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
            sql.Identifier(table_name),
            sql.SQL(', ').join(map(sql.Identifier, cols)),
            sql.SQL(', ').join(sql.Placeholder() * len(cols))
        )
        cursor.execute(insert_sql, values)

    conn.commit()
    cursor.close()
    conn.close()
    logging.info("✅ Data successfully stored in PostgreSQL.")
    print("✅ Data successfully stored in PostgreSQL.")

if __name__ == "__main__":
    df = load_data()
    df_transformed = transform_data(df)
    save_transformed_data(df_transformed)
    store_in_sql(df_transformed)
