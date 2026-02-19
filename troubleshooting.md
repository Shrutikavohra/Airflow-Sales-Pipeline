# 🩺 Troubleshooting Guide — Airflow Sales Pipeline

| Issue | Cause | Resolution |
|--------|--------|------------|
| **DAG not visible in UI** | File not in `/dags` folder or syntax error | Check Airflow logs and verify path |
| **ImportError: No module named pandas** | Missing dependency | Run `pip install -r requirements.txt` |
| **SqliteOperator error** | Missing connection ID | Add connection in Airflow UI (`sqlite_default`) |
| **No records in summary** | Empty landing folder | Check ingestion folder paths |
| **API call failed** | No network or invalid endpoint | Verify Power BI URL / use mock API for test |
| **SLA missed** | Long ETL process | Optimize transformations or increase SLA |

---

## Debug Commands
```bash
airflow tasks test sales_pipeline_dag etl_sales_processing 2025-01-01
airflow dags list
airflow tasks list sales_pipeline_dag
```
---

## Logs
View logs for specific task:
```bash
airflow tasks logs sales_pipeline_dag etl_sales_processing <execution_date>
```