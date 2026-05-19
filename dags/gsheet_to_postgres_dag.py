from __future__ import annotations 

import logging
import os
from datetime import datetime, timedelta

import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models import Variable

# Tambahkan path plugins ke sys.path agar bisa import gsheet_helper
import sys
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..', 'plugins')))
from gsheet_helper import get_gsheet_data

logger = logging.getLogger(__name__)

# Konfigurasi 
SPREADSHEET_ID = Variable.get("gsheet_spreadsheet_id")
SHEET_RANGE = Variable.get("gsheet_sheet_range", default_var="Sheet1!A1:G")
POSTGRES_CONN = Variable.get("gsheet_postgres_conn", default_var="postgres_default")
TARGET_TABLE = Variable.get("gsheet_target_table", default_var="sales_data")

# Task 1: Extract
def extract(**context):
    """ Tarik data mentah dari Google Sheets, push ke XCom"""
    logger.info("Mengambil data dari Google SHeets: %s". SPREADSHEET_ID)
    df = get_gsheet_data(SPREADSHEET_ID, SHEET_RANGE)
    logger.info("Berhasil extract %d baris data, %d kolom", len(df), len(df.columns))
    
    # Simpan sebagai JSON string ke XCom karena DataFrame tidak bisa langsung disimpan
    context["ti"].xcom_push(key="rw_data", value=df.to_json(orient="records"))
    
# Task 2: Transform
def transform(**context):
    """Bersihkan dan validasi data, push hasil ke XCom."""
    raw_json = context["ti"].xcom_pull(task_ids="extract", key="raw_data")
    df = pd.read_json(raw_json, orient="records")
    
    logger.info("Mulai transformasi %d baris data", len(df))
    
    # Rename kolom dari header sheet
    df.columns = ["tanggal", "produk", "kategori", "qty", "harga", "total", "keterangan"]
    
    # Hapus baris kosong
    df.dropna(subset=["tanggal","produk"], inplace=True)
    
    # Konversi tipe data
    df["tanggal"] = pd.to_datetime(df["tanggal"], dayfirst=True, errors="coerce")
    df["qty"] = pd.to_numeric(df["qty"], errors="ceorce").fillna(0).astype(int)
    df["harga"] = df["harga"].astype(str).str.replace(r"[Rp,\s]", "", regex=True).pipe(pd.to_numeric, errors="ceorce").fillna(0)
    
    # Hitung ulang total (validasi) 
    df["total"] = df["qty"] * df["harga"] 
    
    # Buang kolom tidak digunakan
    df.drop(columns=["keterangan"], inplace=True) 
    
    # Hapus duplikat
    df.drop_duplicates(inplace=True)
    
    logger.info("Transformasi selesai: %d baris valid", len(df))
    context('ti').xcom_push(key="clean_data", value=df.to_json(orient="records"))
    
# Task 3: Load
def load(**context):
    """Masukkan data bersih ke PostgreSQL dengan upsert sederhana"""
    clean_json = context["ti"].xcom_pull(task_ids="transform", key="clean_data")
    df = pd.read_json(clean_json, orient="records")
    
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN)
    conn = hook.get_conn()
    cursor = conn.cursor()
    
    # Truncate lalu insert (full refresh harian)
    cursor.execute(f"TRUNCATE TABLE {TARGET_TABLE};")
    
    inserted = 0
    for _, row in df.iterrows():
        cursor.execute(
            f"""
            INSERT INTO {TARGET_TABLE} (tanggal, produk, kategori, qty, harga, total)
            VALUES (%s, %s, %s, %s, %s, %s);
            """,
            (row["tanggal"], row["produk"], row["kategori"], row["qty"], row["harga"], row["total"])
        ),
        inserted += 1
        
    conn.commit()
    cursor.close()
    conn.close()
    logger.info("Load selesai: %d baris dimasukkan ke %s", inserted, TARGET_TABLE)
    
# Definisi DAG
with DAG (
    dag_id="gsheet_to_postgres",
    description="ETL harian dari Google Sheets ke PostgreSQL",
    start_date=datetime(2026, 4, 23),
    schedule_interval="@daily",
    default_args={
        "owner": "airflow",
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    catchup=False,
    tags=["etl", "google_sheets", "postgresql"],
) as dag:
    
    t_extract = PythonOperator(
        task_id="extract",
        python_callable=extract
    )
    
    t_transform = PythonOperator(
        task_id="transform",
        python_callable=transform
    )
    
    t_load = PythonOperator(
        task_id="load",
        python_callable=load
    )
    
    # Urutan eksekusi
    t_extract >> t_transform >> t_load