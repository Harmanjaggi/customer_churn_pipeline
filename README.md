# 📉 Customer Churn Pipeline
 
**An end-to-end, production-style MLOps pipeline for predicting customer churn** — orchestrated with Apache Airflow, versioned with DVC, tracked with MLflow, and backed by PostgreSQL.
 
<p align="center">
  <img src="https://img.shields.io/badge/Python-3.9%2B-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python">
  <img src="https://img.shields.io/badge/Airflow-Orchestration-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white" alt="Airflow">
  <img src="https://img.shields.io/badge/DVC-Data%20Versioning-945DD6?style=for-the-badge&logo=dvc&logoColor=white" alt="DVC">
  <img src="https://img.shields.io/badge/MLflow-Experiment%20Tracking-0194E2?style=for-the-badge&logo=mlflow&logoColor=white" alt="MLflow">
  <img src="https://img.shields.io/badge/PostgreSQL-Feature%20Store-4169E1?style=for-the-badge&logo=postgresql&logoColor=white" alt="PostgreSQL">
</p>
---
 
## 📖 Overview
 
Customer churn — the voluntary or involuntary loss of customers — directly erodes revenue and drives up acquisition costs. Retaining an existing customer is consistently cheaper than winning a new one, which makes **early, accurate churn prediction** a high-leverage lever for any subscription-driven business (telecom, finance, e-commerce, SaaS, etc.).
 
This repository implements a **fully automated data-to-model pipeline** that:
 
- Ingests raw customer data from multiple sources
- Validates and cleans it
- Engineers behavioral & engagement features
- Persists features in a queryable **feature store**
- Versions every dataset with **DVC**
- Trains and tracks classification models with **MLflow**
- Runs the entire flow on a daily schedule via **Apache Airflow**
## 🎯 Business Objectives
 
1. Build a clear, data-driven understanding of customer churn and its business impact
2. Use machine learning to forecast churn and enable **proactive retention**
3. Automate the data pipeline end-to-end for repeatable, low-touch operation
## 🧱 Architecture
 
```
┌──────────────┐     ┌───────────────┐     ┌──────────────────┐     ┌───────────────────┐
│  1. Ingest    │ ──▶ │ 2. Store as   │ ──▶ │ 3. Validate       │ ──▶ │ 4. Prepare Data    │
│  (CSV+Kaggle) │     │    Parquet    │     │    Data Quality   │     │  (Encode / SMOTE)  │
└──────────────┘     └───────────────┘     └──────────────────┘     └───────────────────┘
                                                                                │
        ┌───────────────────────────────────────────────────────────────────────┘
        ▼
┌───────────────┐     ┌────────────────────┐     ┌───────────────────────┐     ┌─────────────────┐
│ 5. Transform   │ ──▶ │ 6. Feature Store    │ ──▶ │ 7. Feature Retrieval   │ ──▶ │ 8. Data          │
│  + Load to SQL │     │  (PostgreSQL)       │     │  (for training)        │     │ Versioning (DVC) │
└───────────────┘     └────────────────────┘     └───────────────────────┘     └─────────────────┘
                                                                                          │
                                                                                          ▼
                                                                              ┌────────────────────┐
                                                                              │ 9. Model Training    │
                                                                              │  + MLflow Tracking   │
                                                                              └────────────────────┘
```
 
Every stage is a standalone Python script under [`scripts/`](scripts) and is wired together as a Directed Acyclic Graph (DAG) in [`dags/customer_churn_dag.py`](dags/customer_churn_dag.py), scheduled to run **daily**.
 
## ⚙️ Pipeline Stages
 
| # | Stage | Script | What it does |
|---|-------|--------|---------------|
| 1 | **Ingestion** | `scripts/ingest_data.py` | Pulls data from a local CSV and a Kaggle dataset, merges both sources, retries up to 3× on failure, and logs the outcome. |
| 2 | **Storage** | `scripts/store_parquet.py` | Converts the ingested CSV into partitioned, timestamped **Parquet** files for efficient downstream access. |
| 3 | **Validation** | `scripts/data_validation.py` | Runs data-quality checks (missing values, dtype mismatches, duplicate records) and writes a data quality report. |
| 4 | **Preparation** | `scripts/data_preparation.py` | Handles missing values, label/one-hot encodes categorical fields, scales numeric features, applies **SMOTE** to correct class imbalance, and generates EDA visualizations (churn distribution, tenure boxplot, correlation heatmap). |
| 5 | **Transformation** | `scripts/data_transform.py` | Engineers derived features — recency score, engagement score, total services used, high-support-call flag — then loads the result into **PostgreSQL**. |
| 6 | **Feature Store** | `scripts/feature_store.py` | Creates `FeatureStore` and `FeatureMetadata` tables in PostgreSQL and persists versioned features with descriptions. |
| 7 | **Feature Retrieval** | `scripts/feature_retreival_storage.py` | Queries the feature store for the model-ready feature set and stores it as a Parquet snapshot for training. |
| 8 | **Data Versioning** | `scripts/data_versioning.py` | Tracks raw, processed, transformed, and feature datasets with **DVC**, commits `.dvc` pointers to Git, and pushes to the remote data store. |
| 9 | **Modeling** | `scripts/data_modeling.py` | Trains **Logistic Regression** and **Random Forest** classifiers, logs parameters/metrics/artifacts to **MLflow**, and serializes trained models. |
 
## 🗂️ Repository Structure
 
```
customer_churn_pipeline/
├── dags/
│   └── customer_churn_dag.py       # Airflow DAG wiring all 9 pipeline stages
├── scripts/
│   ├── ingest_data.py              # Stage 1 — Data ingestion
│   ├── store_parquet.py            # Stage 2 — Parquet storage
│   ├── data_validation.py          # Stage 3 — Data quality checks
│   ├── data_preparation.py         # Stage 4 — Cleaning, encoding, SMOTE, EDA
│   ├── data_transform.py           # Stage 5 — Feature engineering + SQL load
│   ├── feature_store.py            # Stage 6 — Feature store tables (Postgres)
│   ├── feature_retreival_storage.py# Stage 7 — Feature retrieval for training
│   ├── data_versioning.py          # Stage 8 — DVC dataset versioning
│   └── data_modeling.py            # Stage 9 — Model training + MLflow tracking
├── Problem_Formulation/
│   └── problem_formulation.md      # Business problem, objectives & evaluation metrics
├── data/                           # Raw / processed / transformed / features (DVC-tracked)
├── models/                         # Trained model artifacts (see models/ReadMe.txt)
├── .dvc/                           # DVC configuration
├── .dvcignore
└── .gitignore
```
 
## 🧩 Tech Stack
 
| Layer | Tools |
|---|---|
| **Orchestration** | Apache Airflow |
| **Data Versioning** | DVC |
| **Experiment Tracking** | MLflow |
| **Storage / Feature Store** | PostgreSQL, Parquet |
| **Data Processing** | pandas, NumPy |
| **Modeling** | scikit-learn (Logistic Regression, Random Forest) |
| **Imbalanced Data Handling** | imbalanced-learn (SMOTE) |
| **Visualization** | matplotlib, seaborn |
| **Data Source** | Kaggle API |
 
## 📊 Data & Features
 
The pipeline consolidates three categories of data, as defined in [`Problem_Formulation/problem_formulation.md`](Problem_Formulation/problem_formulation.md):
 
- **Customer Profile & Subscription Data** — demographics (`gender`, `SeniorCitizen`, `Partner`, `Dependents`), service usage (`tenure`, `PhoneService`, `MultipleLines`, `InternetService`, `OnlineSecurity`, `OnlineBackup`) and the churn label
- **Activity Logs** — session duration, pages visited, time on page, user actions
- **Data Quality Logs** — missing value counts, dtype mismatches, duplicate records
Engineered features include `last_purchase_recency`, `engagement_score`, `total_services_used`, and `high_support_calls`, all persisted with descriptions in the PostgreSQL **feature store**.
 
## 📈 Evaluation Metrics
 
Model performance is tracked in MLflow using:
 
- **Accuracy** — overall correctness of predictions
- **Precision** — correctness among predicted churners
- **Recall** — coverage of actual churners
- **F1 Score** — balance of precision and recall (useful given class imbalance)
- **ROC-AUC** — ability to separate churners from non-churners across thresholds
## 🚀 Getting Started
 
### Prerequisites
 
- Python 3.9+
- PostgreSQL instance
- Apache Airflow
- A [Kaggle API](https://www.kaggle.com/docs/api) token (`kaggle.json`) for dataset ingestion
- DVC with a configured remote (see [`.dvc/config`](.dvc/config))
### Installation
 
```bash
# Clone the repository
git clone https://github.com/Harmanjaggi/customer_churn_pipeline.git
cd customer_churn_pipeline
 
# Create and activate a virtual environment
python -m venv venv
source venv/bin/activate   # Windows: venv\Scripts\activate
 
# Install dependencies
pip install pandas numpy scikit-learn imbalanced-learn matplotlib seaborn \
            psycopg2-binary mlflow apache-airflow dvc pyarrow kaggle
```
 
### Configuration
 
1. **Kaggle API** — place your `kaggle.json` credentials file in `~/.kaggle/`.
2. **PostgreSQL** — create a database and update the connection settings (host, dbname, user, password) used in `data_transform.py`, `feature_store.py`, and `feature_retreival_storage.py`. Prefer environment variables or a secrets manager over hardcoded credentials.
3. **DVC remote** — update `.dvc/config` to point at your own remote storage (local path, S3, GCS, etc.).
### Running the Pipeline
 
**Option A — Airflow (recommended, scheduled daily):**
 
```bash
airflow db init
airflow webserver --port 8080
airflow scheduler
# Trigger `customer_churn_dag` from the Airflow UI or CLI
```
 
**Option B — Run stages manually, in order:**
 
```bash
python scripts/ingest_data.py
python scripts/store_parquet.py
python scripts/data_validation.py
python scripts/data_preparation.py
python scripts/data_transform.py
python scripts/feature_store.py
python scripts/feature_retreival_storage.py
python scripts/data_versioning.py
python scripts/data_modeling.py
```
 
### Tracking Experiments
 
```bash
mlflow ui
# View runs, metrics, and registered models at http://localhost:5000
```
 
## 📦 Model Artifacts
 
Trained model files (`.pkl`) are referenced in [`models/ReadMe.txt`](models/ReadMe.txt) and hosted externally on Google Drive due to size — see that file for the download link. All runs are additionally logged and versioned through MLflow.
 
## 🗺️ Roadmap
 
- [ ] Add a `requirements.txt` / `pyproject.toml` for one-command environment setup
- [ ] Externalize database credentials via environment variables or a `.env` file
- [ ] Add ROC-AUC computation to the modeling report
- [ ] Containerize the pipeline (Docker Compose for Airflow + PostgreSQL)
- [ ] Add unit tests for each pipeline stage
## 👤 Author
 
**Harman Singh Jaggi**
📁 [github.com/Harmanjaggi](https://github.com/Harmanjaggi)
 
## 📄 License
 
No license has been specified for this repository yet. Consider adding one (e.g., MIT, Apache 2.0) to clarify how others may use this project.
 
