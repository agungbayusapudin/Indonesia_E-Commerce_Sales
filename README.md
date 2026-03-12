# Indonesia Sales ETL Pipeline

ETL pipeline menggunakan Apache Airflow dan PostgreSQL untuk data penjualan Indonesia.

## Cara Menjalankan

1. Jalankan Docker Compose:
```bash
docker-compose up -d
```

2. Tunggu 2-3 menit hingga semua service siap

3. Akses Airflow UI:
- URL: http://localhost:8080
- Username: admin
- Password: admin

4. Aktifkan DAG `sales_etl_pipeline` di UI Airflow

5. Akses PostgreSQL:
```bash
docker exec -it indonesia_sales-postgres-1 psql -U airflow -d sales_db
```

Query contoh:
```sql
SELECT COUNT(*) FROM sales_orders;
SELECT * FROM sales_orders LIMIT 10;
```

## Stop Services

```bash
docker-compose down
```

## Struktur
- `dags/`: Airflow DAG files
- `archive/`: Data source
- `init-db.sql`: Database initialization
