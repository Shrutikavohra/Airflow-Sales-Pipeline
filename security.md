# 🔒 Security Considerations — Airflow Sales Pipeline

## 1️⃣ Credentials
- No plain-text credentials stored in code.
- Use Airflow **Connections** for:
  - Azure Blob (`azure_blob_default`)
  - Power BI API token (`http_powerbi`)
  - Database (`sqlite_default` or `azure_sql_default`)

---

## 2️⃣ Sensitive Data
- Mask API keys and tokens in Airflow UI.
- Use **Environment Variables** or **Airflow Variables** for runtime secrets.

---

## 3️⃣ Access Control
- Role-based access via Airflow’s RBAC.
- Only `Admin` role can trigger or modify the DAG.

---

## 4️⃣ Logging & Auditing
- All PythonOperator logs captured by Airflow.
- Failed task logs archived to `/opt/airflow/logs`.

---

## 5️⃣ Future Enhancements
- Integrate **Vault / AWS Secrets Manager** for secrets rotation.
- Implement SSL on Power BI API endpoint.
- Add data-level encryption for file storage.