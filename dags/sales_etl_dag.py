from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import pandas as pd
import psycopg2
import glob
import os

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def extract_data(**context):
    raw_path = '/opt/airflow/data/RAW_PUBLIC_Dataset/RAW_PUBLIC'
    excel_files = glob.glob(f'{raw_path}/*.xlsx')
    
    all_data = []
    for file in excel_files:
        df = pd.read_excel(file)
        df['source_file'] = os.path.basename(file)
        all_data.append(df)
    
    combined_df = pd.concat(all_data, ignore_index=True)
    context['ti'].xcom_push(key='raw_data', value=combined_df.to_json(orient='records', date_format='iso'))
    context['ti'].xcom_push(key='total_records', value=len(combined_df))

def transform_data(**context):
    df = pd.read_json(context['ti'].xcom_pull(key='raw_data'))
    
    df.columns = df.columns.str.strip().str.lower().str.replace(' ', '_').str.replace('/', '_')
    
    if 'waktu_pesanan_dibuat' in df.columns:
        df['waktu_pesanan_dibuat'] = pd.to_datetime(df['waktu_pesanan_dibuat'], errors='coerce')
    
    numeric_cols = ['total_qty', 'total_weight_gr', 'total_returned_qty', 'total_diskon', 
                    'num_product_categories', 'ongkos_kirim_dibayar_oleh_pembeli',
                    'estimasi_potongan_biaya_pengiriman', 'total_pembayaran', 'perkiraan_ongkos_kirim']
    
    for col in numeric_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors='coerce').fillna(0).astype(int)
    
    df = df.fillna('')
    
    df = df.drop_duplicates(subset=['order_id'], keep='first')
    
    context['ti'].xcom_push(key='transformed_data', value=df.to_json(orient='records', date_format='iso'))
    context['ti'].xcom_push(key='cleaned_records', value=len(df))

def load_data(**context):
    df = pd.read_json(context['ti'].xcom_pull(key='transformed_data'))
    
    conn = psycopg2.connect(
        host='postgres',
        database='sales_db',
        user='airflow',
        password='airflow'
    )
    cur = conn.cursor()
    
    inserted = 0
    for _, row in df.iterrows():
        try:
            cur.execute("""
                INSERT INTO sales_orders VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,CURRENT_TIMESTAMP)
                ON CONFLICT (order_id) DO NOTHING
            """, tuple(row))
            if cur.rowcount > 0:
                inserted += 1
        except Exception as e:
            print(f"Error inserting {row['order_id']}: {e}")
    
    conn.commit()
    cur.close()
    conn.close()
    
    context['ti'].xcom_push(key='inserted_records', value=inserted)

def log_summary(**context):
    total = context['ti'].xcom_pull(key='total_records', task_ids='extract')
    cleaned = context['ti'].xcom_pull(key='cleaned_records', task_ids='transform')
    inserted = context['ti'].xcom_pull(key='inserted_records', task_ids='load')
    
    print(f"=== ETL Summary ===")
    print(f"Total extracted: {total}")
    print(f"After cleaning: {cleaned}")
    print(f"Inserted to DB: {inserted}")

with DAG('sales_etl_pipeline', default_args=default_args, schedule_interval='@daily', catchup=False) as dag:
    extract = PythonOperator(task_id='extract', python_callable=extract_data)
    transform = PythonOperator(task_id='transform', python_callable=transform_data)
    load = PythonOperator(task_id='load', python_callable=load_data)
    summary = PythonOperator(task_id='summary', python_callable=log_summary)
    
    extract >> transform >> load >> summary
