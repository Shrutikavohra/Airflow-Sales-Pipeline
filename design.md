# 📐 Design Document — Airflow Sales Pipeline

## 1️⃣ Objective
Migrate three independent Windows Scheduler jobs into a unified, fault-tolerant, and observable Airflow DAG.

---

## 2️⃣ Architecture
### Components
| Layer | Purpose |
|--------|----------|
| **Ingestion (Job A)** | Copy files from RAW → LANDING |
| **Transformation (Job B)** | Clean data, remove duplicates, compute total_sales |
| **Validation & Reporting (Job C)** | Run summary query + trigger Power BI refresh |

---

## 3️⃣ DAG Design
- **Schedule:** Daily at 01:00 AM  
- **Catchup:** Disabled  
- **Retry Policy:** 2 retries with 10 min delay  
- **SLA:** 45 minutes  
- **Notifications:** Email on failure  

---

## 4️⃣ Task Breakdown
| Task | Operator | Purpose |
|------|-----------|---------|
| `ingest_files` | PythonOperator | Copy CSVs to landing |
| `check_ingest_result` | BranchPythonOperator | Branch if files found |
| `etl_sales_processing` | PythonOperator | Data cleaning & load |
| `validate_data_before_summary` | BranchPythonOperator | Check if records exist |
| `run_summary_sql` | SqliteOperator | Run SQL aggregation |
| `trigger_powerbi_refresh` | PythonOperator | Send Power BI refresh call |

---

## 5️⃣ Data Flow
```text
RAW (.csv) → LANDING (.csv) → SQLite (FactSales) → Summary Table → Power BI
```

---

## 6️⃣ Error Handling
- Branching skips steps gracefully if no files or records exist.
- Failed tasks trigger email alerts.
- Logs are stored per task in Airflow UI.

---

## 7️⃣ Scalability
- Replace SQLite with Azure SQL / Postgres
- Replace file system with Azure Blob Storage
- Schedule frequency adjustable to hourly or ad-hoc

---