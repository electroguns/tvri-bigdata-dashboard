"""
==============================================================================
MODUL INISIALISASI & IMPORT TERPUSAT (.venv) - BIG DATA LPP TVRI
==============================================================================
Modul ini menyatukan seluruh impor pustaka Python (Pandas, NumPy, Matplotlib,
Seaborn, PySpark, dan Konfigurasi Database) di satu tempat agar Notebook
01, 02, 03, dan 04 cukup memanggil `from project_env import *` tanpa mengulang
baris impor yang sama di setiap file.

Seluruh dependensi dijalankan menggunakan Python Virtual Environment (.venv).
==============================================================================
"""

import os
import sys
import re
import json
import time
import warnings

# Mematikan peringatan teknis (FutureWarning / DeprecationWarning) agar output presentasi bersih
warnings.filterwarnings("ignore")

# Pustaka Komputasi Numerik & Manipulasi Tabel Data
import numpy as np
import pandas as pd

# Pustaka Visualisasi Data (Grafik Statis Resolusi Tinggi)
import matplotlib.pyplot as plt
import seaborn as sns

# Fungsi display() untuk mencetak tabel Pandas berformat HTML rapi di Jupyter Notebook
try:
    from IPython.display import display
except ImportError:
    display = print

# Pengaturan tampilan tabel Pandas agar semua kolom terlihat tanpa terpotong ke samping
pd.set_option("display.max_columns", None)
pd.set_option("display.max_colwidth", 100)

# Palet warna standar yang dipakai seragam di seluruh grafik visualisasi (Notebook 03 & 04)
COLOR_PALETTE = ["#2563eb", "#10b981", "#f59e0b", "#8b5cf6", "#ec4899", "#06b6d4"]

# Metadata Tanggal Pengambilan Data Terakhir
DATA_LAST_CAPTURED = "21 November 2026"

# Impor Konfigurasi Path File & Fungsi Koneksi MongoDB Atlas dari config.py
from config import (
    RAW_DATA_PATH,
    CLEANED_DATA_PATH,
    PARQUET_FACT_PATH,
    PARQUET_CAT_PATH,
    PARQUET_ENG_PATH,
    PARQUET_TIME_PATH,
    get_mongo_client,
    get_mongo_db,
    get_mongo_collections,
    check_mongo_connection,
    get_current_public_ip,
)

# Impor Pustaka PySpark (hanya definisi fungsi SQL, belum menyalakan mesin JVM Java)
from pyspark.sql import SparkSession
from pyspark.sql.types import IntegerType, StringType, DateType
from pyspark.sql.functions import (
    col,
    when,
    length,
    size,
    split,
    trim,
    count,
    sum as spark_sum,
    mean as spark_mean,
    max as spark_max,
    round as spark_round,
    to_date,
    try_to_date,
    year,
    month,
    date_format,
    lit,
)


def setup_plot_style():
    """Mengatur tema visualisasi Matplotlib & Seaborn agar bersih dan siap presentasi."""
    plt.style.use("seaborn-v0_8-whitegrid")
    plt.rcParams["font.sans-serif"] = "DejaVu Sans"
    plt.rcParams["axes.edgecolor"] = "#cbd5e1"
    plt.rcParams["axes.linewidth"] = 0.8


def init_spark(app_name: str = "TVRI_BigData_ETL_Pipeline") -> SparkSession:
    """
    Mengonfigurasi lokasi Java JDK di Windows secara otomatis lalu menyalakan
    mesin Apache Spark lokal (SparkSession).
    """
    # PySpark membutuhkan Java (JDK 17) agar mesin JVM Spark bisa berjalan di Windows
    if not os.environ.get("JAVA_HOME"):
        for cand in [
            r"C:\Program Files\Eclipse Adoptium\jdk-17.0.21.10002-hotspot",
            r"C:\Program Files\Java\jdk-17",
        ]:
            if os.path.isdir(cand):
                os.environ["JAVA_HOME"] = cand
                break

    if os.environ.get("JAVA_HOME"):
        jbin = os.path.join(os.environ["JAVA_HOME"], "bin")
        if jbin not in os.environ.get("PATH", ""):
            os.environ["PATH"] = jbin + os.pathsep + os.environ.get("PATH", "")

    # Memaksa worker Spark memakai Python dari environment aktif (.venv)
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    # Pola Builder & Singleton (.getOrCreate): memakai sesi Spark yang ada atau membuat baru
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", "4")  # Membagi proses pengurutan/agregasi ke 4 partisi lokal
        .config("spark.driver.memory", "2g")          # Alokasi RAM 2 GB untuk driver Spark
        .getOrCreate()
    )
    # Meredam log INFO Spark yang terlalu ramai agar hanya menampilkan pesan ERROR
    spark.sparkContext.setLogLevel("ERROR")
    return spark
