"""
==============================================================================
MODULE KONFIGURASI & KONEKSI DATABASE - BIG DATA LPP TVRI
==============================================================================
Module ini bertugas memuat seluruh kredensial database dan path berkas dari
file .env secara aman dan terpusat.

TIDAK ADA URI, password, atau nama database yang di-hardcode dalam notebook.
Seluruh notebook (02_pyspark_transform & 03_etl_validation) cukup mengimpor
fungsi/variabel dari module ini.
==============================================================================
"""

import os
import sys
import warnings

# Meredam peringatan versi pandas & PySpark secara global
warnings.filterwarnings("ignore", category=FutureWarning)
warnings.filterwarnings("ignore", module="pyspark")
warnings.filterwarnings("ignore")

from dotenv import load_dotenv

# Muat file .env dari direktori kerja
load_dotenv()

# ==============================================================================
# 1. KREDENSIAL DATABASE (MURNI DIAMBIL DARI .env)
# ==============================================================================
MONGODB_URI = os.getenv("MONGODB_URI")
MONGODB_DB_NAME = os.getenv("MONGODB_DB_NAME", "bigdata_tvri")
MONGODB_COLLECTION_FACT = os.getenv("MONGODB_COLLECTION_FACT", "tvri_news_fact")
MONGODB_COLLECTION_AGG = os.getenv("MONGODB_COLLECTION_AGG", "tvri_kategori_agg")
MONGODB_COLLECTION_TIME_AGG = os.getenv("MONGODB_COLLECTION_TIME_AGG", "tvri_waktu_agg")

# PostgreSQL (Opsional / Lab)
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", 5432))
POSTGRES_DB = os.getenv("POSTGRES_DB", "tvri_bigdata")
POSTGRES_USER = os.getenv("POSTGRES_USER", "postgres")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "")

# ==============================================================================
# 2. PATH PENYIMPANAN BERKAS
# ==============================================================================
RAW_DATA_PATH = os.getenv("RAW_DATA_PATH", "konversi_tvri_all_pages_news.json")
CLEANED_DATA_PATH = os.getenv("CLEANED_DATA_PATH", "cleaned_tvri_news.json")
PARQUET_FACT_PATH = os.getenv("PARQUET_OUTPUT_PATH", "tvri_transformed.parquet")
PARQUET_CAT_PATH = os.getenv("AGG_PARQUET_PATH", "tvri_agg_kategori.parquet")
PARQUET_ENG_PATH = "tvri_agg_engagement.parquet"
PARQUET_TIME_PATH = os.getenv("TIME_AGG_PARQUET_PATH", "tvri_agg_waktu.parquet")

# ==============================================================================
# 3. HELPER KONEKSI MONGODB ATLAS
# ==============================================================================
def get_mongo_client(timeout_ms=3000):
    """
    Membuat koneksi ke MongoDB Atlas menggunakan URI dari .env.
    Menggunakan certifi untuk keamanan TLS certificate.
    """
    if not MONGODB_URI:
        raise ValueError(
            "[ERROR] MONGODB_URI tidak ditemukan di file .env!\n"
            "Pastikan file .env berada pada folder proyek dan telah diisi."
        )
    
    import certifi
    from pymongo import MongoClient
    
    client = MongoClient(
        MONGODB_URI,
        tlsCAFile=certifi.where(),
        authSource="admin",
        serverSelectionTimeoutMS=timeout_ms
    )
    return client

def get_mongo_db():
    """Mengembalikan objek database MongoDB."""
    client = get_mongo_client()
    return client[MONGODB_DB_NAME]

def get_mongo_collections():
    """
    Mengembalikan tuple koleksi fakta, agregasi kategori, dan agregasi waktu:
    (col_fact, col_agg, col_time)
    """
    db = get_mongo_db()
    col_fact = db[MONGODB_COLLECTION_FACT]
    col_agg = db[MONGODB_COLLECTION_AGG]
    col_time = db[MONGODB_COLLECTION_TIME_AGG]
    return col_fact, col_agg, col_time

def get_current_public_ip():
    """
    Mengambil IP publik perangkat saat ini menggunakan layanan ipify/ident.me.
    """
    import urllib.request
    try:
        return urllib.request.urlopen("https://api.ipify.org", timeout=2).read().decode("utf8")
    except Exception:
        try:
            return urllib.request.urlopen("https://ident.me", timeout=2).read().decode("utf8")
        except Exception:
            return "tidak terdeteksi otomatis"

def check_mongo_connection(timeout_ms=2500):
    """
    Memeriksa ketersediaan koneksi MongoDB Atlas secara bersih tanpa mencetak raw error traceback.
    Mengembalikan tuple: (is_online: bool, status_message: str)
    """
    if not MONGODB_URI:
        return False, "MONGODB_URI belum dikonfigurasi di file .env"
    
    try:
        client = get_mongo_client(timeout_ms=timeout_ms)
        client.admin.command('ping')
        return True, "Terhubung ke MongoDB Atlas"
    except Exception as e:
        err_msg = str(e)
        if "SSL handshake failed" in err_msg or "TLSV1_ALERT" in err_msg:
            cur_ip = get_current_public_ip()
            return False, f"IP publik saat ini ({cur_ip}) belum terdaftar di Network Access MongoDB Atlas (atau IP berubah)."
        elif "timed out" in err_msg or "Timeout" in err_msg:
            return False, "Koneksi jaringan ke klaster MongoDB Atlas mengalami batas waktu (timeout)."
        elif "Authentication failed" in err_msg:
            return False, "Autentikasi kredensial pengguna MongoDB Atlas gagal."
        else:
            return False, "Klaster MongoDB Atlas tidak dapat dijangkau saat ini."

