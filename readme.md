# ☁️ Airflow Sales Pipeline — Migration of Legacy Scheduler Jobs

## 🎯 Project Overview
This project modernizes three legacy Windows Scheduler batch jobs (A, B, C) into a unified **Apache Airflow DAG**, ensuring better observability, dependency handling, and data reliability.

The DAG automates:
- **Job A:** Ingestion of CSV files from raw → landing area (simulating Azure Blob)
- **Job B:** ETL transformation of sales data into a SQLite warehouse
- **Job C:** Data validation, summarization, and Power BI API trigger

---

## 🧱 Tech Stack
- **Apache Airflow 2.9+**
- **Python 3.11**
- **Pandas, SQLite, Requests**
- **FAIR Principles** — modular, observable, and reproducible

---

## ⚙️ Pipeline Flow
```mermaid
flowchart TD
    A[Start] --> B[Ingest CSV Files]
    B --> C{Files Found?}
    C -->|No| D[Skip ETL]
    C -->|Yes| E[ETL Transform]
    E --> F{Records Found?}
    F -->|No| G[Skip Summary]
    F -->|Yes| H[Generate Daily Summary]
    H --> I[Trigger Power BI API]
    D --> Z[End]
    G --> Z
    I --> Z
```

---

## 📂 Folder Structure
```
airflow_sales_pipeline/
│
├── dags/
│   └── sales_pipeline_dag.py
│
├── sql/
│   └── daily_sales_summary.sql
│
├── data/
│   └── sample_sales_data.csv
│
├── docs/
│   ├── DESIGN.md
│   ├── SECURITY.md
│   ├── MIGRATION_GUIDE.md
│   ├── TROUBLESHOOTING.md
│
└── README.md
```

---

## 🧩 Key DAG Features
| Feature | Description |
|----------|--------------|
| SLA | 45 min SLA with email alert |
| Retries | 2 retries with 10-min delay |
| Error Handling | Branching for missing or invalid files |
| Storage | Local folders simulating Azure Blob |
| API Integration | Power BI refresh endpoint via HTTP POST |
| Modular Code | ETL & validation in PythonOperators |

---

## ▶️ How to Run Locally
1. Initialize Airflow:
   ```bash
   airflow db init
   airflow users create -u admin -p admin -r Admin -e admin@example.com -f Shrutika -l Vohra
   ```
2. Start services:
   ```bash
   airflow webserver -p 8080
   airflow scheduler
   ```
3. Visit **http://localhost:8080**, enable and trigger `sales_pipeline_dag`.

---

## ✅ Expected Output
- CSVs copied to `/data/landing`
- SQLite DB created at `/data/sales.db`
- `FactSales` and `DailySalesSummary` tables populated
- Power BI API successfully triggered

---

## 👩‍💻 Author
**Shrutika Vohra**  
Senior Data Engineer | Airflow Developer  
📧 *[Add your email or LinkedIn here]*  
🗓️ *2026*

---