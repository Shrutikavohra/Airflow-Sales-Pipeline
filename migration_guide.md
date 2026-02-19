# 🚀 Migration Guide — From Windows Scheduler to Airflow

## 1️⃣ Previous Setup
| Job | Description | Frequency | Trigger |
|------|--------------|------------|---------|
| Job A | File ingestion from network share | Daily | Manual |
| Job B | ETL via batch script | Daily | After Job A |
| Job C | Power BI refresh | Daily | After Job B |

---

## 2️⃣ Migration Goals
- Unified DAG with clear dependencies
- Automated retries & alerts
- Centralized monitoring

---

## 3️⃣ Steps Taken
1. Translated `.bat` scripts into Python callables.
2. Combined logic into one Airflow DAG (`sales_pipeline_dag`).
3. Added SLA, email alerts, and branching.
4. Replaced filesystem copies with Python `shutil`.
5. Replaced manual SQL calls with Airflow’s `SqliteOperator`.

---

## 4️⃣ Post-Migration Benefits
✅ Single point of orchestration  
✅ Detailed execution logs  
✅ Retry and alert mechanism  
✅ Easier maintainability  
✅ Future cloud integration (Azure/AWS)  

---

## 5️⃣ Validation
Tested DAG for:
- No-file scenario
- Successful ETL run
- Data validation & Power BI trigger