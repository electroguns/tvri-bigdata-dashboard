# Proyek Analisis Big Data Portal Berita LPP TVRI
> **Tugas Akhir Semester (UAS) Mata Kuliah Big Data Analytics**  
> *End-to-End Data Pipeline: Data Ingestion, Quality Profiling, PySpark Transformation, Parquet Multi-Target Storage, Integrity Validation, dan Online Presentation Dashboard.*  
> 🌐 **Live Online Dashboard:** **[https://tvri-bigdata-dashboard.streamlit.app/](https://tvri-bigdata-dashboard.streamlit.app/)**

---

## 📋 Daftar Isi
1. [Tentang Proyek](#-tentang-proyek)
2. [Dataset & Sumber Data](#-dataset--sumber-data)
3. [Arsitektur & Urutan Pipeline Program](#-arsitektur--urutan-pipeline-program)
   - [01. Exploratory Data Analysis & Data Quality Profiling](#01-exploratory-data-analysis--data-quality-profiling-01_explorationipynb)
   - [02. PySpark Data Transformation & Storage Pipeline](#02-pyspark-data-transformation--storage-pipeline-02_pyspark_transformipynb)
   - [03. ETL Validation, Storage Benchmarking, & Business Insights](#03-etl-validation-storage-benchmarking--business-insights-03_etl_validationipynb)
   - [04. Deep Dive Analytics: Dispersi Kuartil & 5-Tier Engagement](#04-deep-dive-analytics-dispersi-kuartil--5-tier-engagement-04_deep_dive_analyticsipynb)
   - [Streamlit Executive Insight Dashboard](#streamlit-executive-insight-dashboard-apppy)
4. [Dependensi & Alasan Penggunaannya](#-dependensi--alasan-penggunaannya)
5. [Panduan Menjalankan Program (How to Run)](#-panduan-menjalankan-program-how-to-run)
6. [Kamus Istilah & Glosarium (Big Data & Statistika)](#-kamus-istilah--glosarium-big-data--statistika)
7. [Hasil Utama & Temuan Kunci](#-hasil-utama--temuan-kunci)
8. [Struktur Berkas Direktori](#-struktur-berkas-direktori)

---

## 🌟 Tentang Proyek

Lembaga Penyiaran Publik Televisi Republik Indonesia (**LPP TVRI**) merupakan media penyiaran publik tertua di Indonesia yang memiliki peran vital dalam menyebarkan informasi kenegaraan, pembangunan daerah, kebudayaan nusantara, hingga olahraga nasional. Di era digital, LPP TVRI mempublikasikan ribuan artikel berita melalui portal digital resminya.

Tantangan utama yang dihadapi redaksi portal digital adalah:
1. **Asimetri Informasi Konsumsi Konten**: Belum adanya pemetaan objektif mengenai seberapa banyak pembaca mengonsumsi artikel dari berbagai kategori.
2. **Kelemahan Skema Metrik Konvensional**: Metrik rata-rata (*mean*) sering terdistorsi oleh segelintir artikel viral ekstrem, sementara skema pengelompokan lama (3-Tier: Rendah, Sedang, Tinggi) menumpuk 41,8% berita ke dalam kategori 'Tinggi' tanpa diferensiasi yang jelas.
3. **Kualitas Data Mentah**: Adanya duplikasi data akibat update berkala dan inkonsistensi metadata penayangan yang membutuhkan pipeline pembersihan data terstandarisasi.

Melalui proyek ini, dirancang sebuah **arsitektur Big Data modern** yang mengolah data mentah menjadi wawasan bisnis yang siap digunakan pimpinan redaksi dan pengambil kebijakan (*stakeholders*).

---

## 📊 Dataset & Sumber Data

- **Berkas Sumber Awal**: `tvri_all_pages_news.json` (3.739 dokumen berita mentah hasil ekstraksi portal berita TVRI).
- **Konversi Tipe Data**: `konversi_tvri_all_pages_news.json` (mengonversi metrik `views` bertipe teks/string dengan pemisah ribuan menjadi integer murni via skrip `convert_views.py`).
- **Rentang Waktu**: Tahun **2018 hingga 2026**.
- **Hasil Pembersihan Data (01)**: Tepat **3.735 baris data unik** setelah penggabungan 4 artikel duplikat melalui penjumlahan views akumulatif (`views.sum()`), dengan total **145.711.722 penayangan**.

| Atribut Kolom | Tipe Data Awal | Tipe Data Target | Deskripsi |
| :--- | :--- | :--- | :--- |
| `title` | String | String | Judul artikel berita TVRI |
| `category` | String | String | Rubrik/kategori berita (e.g., Daerah, Nasional, Olahraga) |
| `date` | String | String / DateType | Tanggal rilis artikel (format: `'dd MMM yyyy'`) |
| `views` | String / Numeric | Integer | Jumlah akumulasi pembaca berita |
| `link` | String | String | Tautan resmi URL artikel berita di portal TVRI |

---

## 🚀 Arsitektur & Urutan Pipeline Program

Pipeline proyek ini dirancang secara berurutan (*sequential*), bersih, dan modular ke dalam **4 Jupyter Notebook** dan **1 Dashboard Eksekutif Streamlit**:

```mermaid
flowchart TD
    A["Raw JSON Data<br/>(3.739 baris)"] --> B["01_exploration.ipynb<br/>(EDA & Quality Profiling)"]
    B --> C["Cleaned Staging Data<br/>(cleaned_tvri_news.json / .csv<br/>3.735 baris unik)"]
    C --> D["02_pyspark_transform.ipynb<br/>(PySpark Distributed ETL)"]
    D --> E1["Apache Parquet<br/>(tvri_transformed.parquet)"]
    D --> E2["Aggregated Parquets<br/>(kategori, engagement, waktu)"]
    D --> E3["MongoDB Atlas<br/>(Cloud NoSQL Storage)"]
    E1 --> F["03_etl_validation.ipynb<br/>(Audit Integritas & 5 Grafik Bisnis)"]
    E1 --> G["04_deep_dive_analytics.ipynb<br/>(Five-Number Summary, Outlier, 5-Tier)"]
    G --> H["app.py (Streamlit)<br/>(Executive Insight Dashboard)"]
```

---

### 01. Exploratory Data Analysis & Data Quality Profiling (`01_exploration.ipynb`)
Tahap awal untuk memahami karakteristik data mentah dan menjamin kebersihan data (*Data Quality Assurance*):
- **Dependensi Utama**: `pandas`, `numpy`, `json`, `os`, `re`.
- **Langkah-langkah Inti**:
  1. **Data Ingestion**: Membaca dataset dari `konversi_tvri_all_pages_news.json` (3.739 baris).
  2. **Audit Struktur**: Memeriksa `df.info()`, tipe data, serta nilai null.
  3. **Quality Check 1 (Missing Values)**: Memastikan tidak ada nilai null pada kolom krusial (`title`, `views`, `link`).
  4. **Quality Check 2 (Distribusi Kategori)**: Mengaudit 18 kategori unik dan memastikan tidak ada kategori anomali.
  5. **Quality Check 3 (Duplikasi Judul)**: Mendeteksi 4 artikel yang memiliki judul sama persis akibat pembaruan tautan, kemudian menggabungkannya secara matematis (`views.sum()`) agar views pembaca tidak hilang.
  6. **Quality Check 4 (Validasi Tanggal)**: Menguji kecocokan format tanggal dengan pola Regex `^\d{1,2}\s+[A-Za-z]{3}\s+\d{4}$`.
  7. **Ekspor Staging**: Menyimpan 3.735 baris data bersih ke `cleaned_tvri_news.json` dan `cleaned_tvri_news.csv`.

---

### 02. PySpark Data Transformation & Storage Pipeline (`02_pyspark_transform.ipynb`)
Tahap pemrosesan terdistribusi berskala besar (*Big Data Distributed Computing*) menggunakan Apache Spark:
- **Dependensi Utama**: `pyspark.sql`, `SparkSession`, fungsi-fungsi Spark SQL (`col`, `when`, `length`, `split`, `to_date`), dan `config.py`.
- **Langkah-langkah Inti**:
  1. **SparkSession Initialization**: Menginisiasi mesin PySpark lokal berkekuatan pemrosesan paralel di memori.
  2. **Spark Data Quality Filter**: Memvalidasi kelengkapan baris data di lingkungan Spark.
  3. **Feature Engineering**:
     - `tanggal_tayang`: Parsing string tanggal ke tipe resmi `DateType`.
     - `tahun`, `bulan`, `tahun_bulan`: Ekstraksi komponen kalender untuk analisis runtun waktu (*time series*).
     - `panjang_judul`: Menghitung jumlah karakter judul artikel.
     - `jumlah_kata_judul`: Menghitung estimasi jumlah kata judul menggunakan pemisah spasi.
     - `tingkat_engagement`: Segmentasi awal 3-Tier (*Rendah*: < 1.000, *Sedang*: 1.000–10.000, *Tinggi*: > 10.000).
     - `is_viral`: Flag indikator biner (1 jika views > 10.000, 0 jika tidak).
  4. **Distributed Aggregations**: Menghitung agregasi multi-dimensi (agregasi tahun, kategori, dan engagement).
  5. **Penyimpanan Multi-Target**:
     - **Format Kolom Analitik**: Disimpan ke `tvri_transformed.parquet` (dikompresi dengan Snappy).
     - **Tabel Agregasi**: Disimpan ke `tvri_agg_kategori.parquet`, `tvri_agg_engagement.parquet`, dan `tvri_agg_waktu.parquet`.
     - **Database NoSQL**: Sinkronisasi dokumen berita ke **MongoDB Atlas** (cloud cluster) dengan pengaman jaringan fallback.

---

### 03. ETL Validation, Storage Benchmarking, & Business Insights (`03_etl_validation.ipynb`)
Tahap pembuktian integritas data pasca-ETL, pengujian performa penyimpanan, dan pembuatan grafik visualisasi bisnis:
- **Dependensi Utama**: `pandas`, `numpy`, `matplotlib`, `seaborn`, `time`, `os`, `config.py`.
- **Langkah-langkah Inti**:
  1. **4 Quality Checks Pasca-ETL**:
     - *QC 1 (Row Count Match)*: Verifikasi baris Parquet vs Staging (100% konsisten: 3.735 baris).
     - *QC 2 (Schema Integrity)*: Memastikan 15 atribut kolom hasil feature engineering lengkap tanpa cacat.
     - *QC 3 (Audit Null Values)*: Memastikan 0% nilai kosong pada seluruh kolom utama.
     - *QC 4 (Audit Konsistensi Temporal)*: Memastikan rentang data valid antara tahun 2018–2026.
  2. **Benchmarking Penyimpanan & Latensi**:
     - Ukuran berkas: Format **Parquet (408 KB)** menghemat **63% ruang penyimpanan** dibandingkan **JSON (1.082 KB)**.
     - Waktu baca: Parquet dirancang untuk analitik *column-pruning* yang jauh lebih cepat untuk pembacaan kolom spesifik.
  3. **5 Visualisasi Bisnis Utama**:
     - `01_grafik_tren_temporal.png`: Dinamika penayangan dan jumlah berita dari tahun 2018 s.d. 2026 (puncak tahun 2024 didorong oleh PON XXI).
     - `02_grafik_kategori_views.png`: Perbandingan total views vs rata-rata views per kategori (kategori *Olahraga* dan *Daerah* sebagai penggerak atensi utama).
     - `03_grafik_proporsi_engagement.png`: Donut chart proporsi engagement pembaca (Tinggi 41,8%, Sedang 44,4%, Rendah 13,8%).
     - `04_grafik_korelasi_judul.png`: Scatter plot korelasi panjang karakter judul berita terhadap perolehan views.
     - `05_grafik_top_berita.png`: Bar chart Top 10 berita TVRI terpopuler sepanjang masa.

---

### 04. Deep Dive Analytics: Dispersi Kuartil & 5-Tier Engagement (`04_deep_dive_analytics.ipynb`)
Analisis statistik lanjutan untuk membedah skewness distribusi pembaca dan merumuskan sistem segmentasi yang objektif:
- **Dependensi Utama**: `pandas`, `numpy`, `matplotlib`, `seaborn`.
- **Langkah-langkah Inti**:
  1. **Five-Number Summary & Ambang Batas Tukey**:
     - Minimum: 2 pembaca.
     - Kuartil 1 (Q1 - 25%): 1.637 pembaca.
     - **Median (Q2 - 50%)**: **5.216 pembaca** (Titik tengah performa organik yang sesungguhnya).
     - Kuartil 3 (Q3 - 75%): 33.200 pembaca.
     - Maksimum: 4.887.420 pembaca.
     - **Interquartile Range (IQR)**: 31.563 views.
     - **Tukey Upper Whisker ($Q3 + 1.5 \times IQR$)**: **80.544 views**.
  2. **Dekonstruksi Bias Skema 3-Tier Lama**:
     - Rata-rata (*mean*) sebesar **39.012,5 views** bergeser **+647,9% di atas median**, terdistorsi oleh artikel viral.
     - Kategori 'Tinggi' (> 10.000 views) memuat 1.563 berita (41,8%), menyatukan artikel pembaca wajar (10.001) dengan artikel mega viral (4,8 juta).
  3. **Implementasi Kerangka 5-Tier Statistical Engagement**:
     - **Tier 1 (Niche / Low Reach)**: $\le 1.637$ views ($Q1$) $\rightarrow$ 934 artikel (25,0%).
     - **Tier 2 (Moderate Reach)**: $1.638 - 5.216$ views ($Q1 - Q2$) $\rightarrow$ 934 artikel (25,0%).
     - **Tier 3 (Healthy Organic)**: $5.217 - 33.200$ views ($Q2 - Q3$) $\rightarrow$ 934 artikel (25,0%).
     - **Tier 4 (High Impact)**: $33.201 - 80.544$ views ($Q3 - \text{Tukey Whisker}$) $\rightarrow$ 432 artikel (11,6%).
     - **Tier 5 (Viral Anomalies)**: $> 80.544$ views ($> \text{Tukey Whisker}$) $\rightarrow$ 501 artikel (13,4%).
  4. **Kerangka Kerja Dual-Track Management**:
     - **Track Standar (Inliers)**: 3.234 artikel ($\le 80.544$ views) dianalisis menggunakan Median (5.216) untuk evaluasi redaksi harian.
     - **Track Viral (Outliers)**: 501 artikel ($> 80.544$ views) dianalisis sebagai studi kasus konten berdaya ledak tinggi tanpa merusak data performa rutin.
  5. **Visualisasi Lanjutan**:
     - `09_grafik_komparasi_3tier_vs_5tier.png`: Perbandingan visual pembagian proporsi artikel 3-Tier vs 5-Tier.
     - `10_grafik_heatmap_kategori_5tier.png`: Peta panas konsentrasi artikel per kategori di setiap tier.

---

### Streamlit Executive Insight Dashboard (`app.py`)
Aplikasi web berbasis interaktif yang dirancang khusus untuk mempresentasikan temuan analitik strategis dari **Program 04**:
- **Menghilangkan Kerumitan Kode**: Tampilan murni berorientasi eksekutif dan bisnis, tanpa menampilkan baris sintaks program saat presentasi.
- **Fitur-Fitur Interaktif**:
  - **KPI Metric Cards**: Menampilkan Total Artikel (3.735), Total Views (145,71 Juta), Median Organik (5.216), dan Ambang Batas Viral (80.544).
  - **Dispersi & Komparasi Skema**: Grafik perbandingan interaktif 3-Tier vs 5-Tier dan analisis boxplot sebaran logaritmik.
  - **Dual-Track Management View**: Kartu pemisahan performa operasional rutin (Inliers) vs audit anomali viral (Outliers).
  - **Heatmap & Matriks Distribusi Kategori**: Visualisasi interaktif sebaran rubrik berita pada masing-masing tier.
  - **Article Explorer Interaktif**: Tabel pencarian berita dengan filter kategori dan tier, tautan langsung ke portal berita TVRI, serta tombol unduh dataset (CSV).

---

## 🛠️ Dependensi & Alasan Penggunaannya

| Nama Pustaka | Peran & Alasan Digunakan dalam Proyek |
| :--- | :--- |
| **`pandas`** | Pustaka manipulasi tabel data tabular (*DataFrame*). Sangat intuitif untuk audit data, profiling missing values, agregasi cepat, dan integrasi antar notebook. |
| **`numpy`** | Pustaka komputasi numerik dasar yang efisien untuk operasi kalkulasi kuartil, IQR, dan logika array. |
| **`pyspark`** | Kerangka kerja resmi Apache Spark untuk Python. Digunakan untuk pemrosesan paralel terdistribusi (*distributed computing*), menangani volume data besar dengan performa tinggi di memori. |
| **`pyarrow`** | Pustaka pendukung untuk membaca dan menulis format columnar **Apache Parquet**, memungkinkan kompresi data berkecepatan tinggi dengan efisiensi memori maksimal. |
| **`matplotlib`** | Pustaka visualisasi data tingkat dasar untuk membuat kanvas grafik, histogram, bar chart, dan menyimpannya ke resolusi tinggi (DPI 300). |
| **`seaborn`** | Pustaka visualisasi statistik tingkat lanjut di atas matplotlib dengan estetika modern untuk membuat donut chart, boxplot, dan heatmap matriks kategori. |
| **`streamlit`** | Kerangka kerja pembuatan antarmuka web (*dashboard*) interaktif berbasis data dalam hitungan menit tanpa memerlukan frontend web kompleks (HTML/CSS/JS). |
| **`pymongo`** | Driver resmi Python untuk menghubungkan program ke basis data NoSQL **MongoDB Atlas** guna menyimpan dokumen berita terstruktur. |
| **`python-dotenv`** | Pustaka pembaca file lingkungan (`.env`) agar kredensial database (username, password, URI) aman dan tidak ditulis langsung (*hardcoded*) di dalam kode program. |

---

## 💻 Panduan Menjalankan Program (How to Run)

### 1. Prasyarat Lingkungan (*Prerequisites*)
Pastikan komputer telah terinstal:
- **Python 3.10 atau versi di atasnya** (Disarankan Python 3.11 atau 3.12).
- **Java JDK 8, 11, atau 17** (Diperlukan oleh Apache PySpark untuk menjalankan JVM SparkSession).

### 2. Instalasi Pustaka Dependensi
Jalankan perintah berikut di Command Prompt (CMD) atau Terminal:
```bash
pip install pandas numpy pyspark matplotlib seaborn streamlit pyarrow pymongo python-dotenv
```

### 3. Konfigurasi Lingkungan (`.env`)
Salin file konfigurasi contoh `.env.example` menjadi `.env` (atau gunakan `.env` yang sudah tersedia):
```ini
MONGODB_URI=mongodb+srv://<username>:<password>@cluster0.mongodb.net/?retryWrites=true&w=majority
MONGODB_DATABASE=tvri_news_db
MONGODB_COLLECTION=tvri_articles
```
> *Catatan*: Jika koneksi MongoDB dibatasi oleh whitelist IP Atlas, pipeline tetap berjalan 100% aman menggunakan penyimpanan lokal Apache Parquet.

### 4. Menjalankan Pipeline Otomatis & Membuka Dashboard Online (`start.ps1`)
Tanpa perlu membuka IDE / Jupyter, jalankan skrip otomatis berikut di PowerShell:
```powershell
.\start.ps1
```
Skrip ini akan otomatis:
1. Meminta konfirmasi IP whitelist MongoDB Atlas.
2. Menjalankan notebook `01` $\rightarrow$ `02` $\rightarrow$ `03` $\rightarrow$ `04` dan menyimpan seluruh outputnya.
3. Menyinkronkan output terbaru ke GitHub secara aman (`.env` dan `sql/` tetap terlindungi).
4. Langsung membuka dashboard presentasi online di browser: **[https://tvri-bigdata-dashboard.streamlit.app/](https://tvri-bigdata-dashboard.streamlit.app/)**

### 5. Akses Presentation Output Viewer & Dashboard Online (Streamlit Share)
Seluruh output modul `01`–`04` (tanpa kode program secara default, dilengkapi fitur *Show/Hide*) serta **Dashboard Insight Interaktif Program 04** dapat diakses langsung secara online dari perangkat mana pun melalui:
- 🌐 **[https://tvri-bigdata-dashboard.streamlit.app/](https://tvri-bigdata-dashboard.streamlit.app/)**

---

## 📖 Kamus Istilah & Glosarium (Big Data & Statistika)

Bagian ini disusun khusus untuk membantu mahasiswa memahami dan menjelaskan konsep-konsep teknis saat sesi tanya-jawab atau presentasi ujian akhir semester:

### A. Istilah Rekayasa Data & Big Data (*Data Engineering*)
1. **ETL (*Extract, Transform, Load*)**:  
   Tiga langkah berurutan dalam integrasi data:
   - *Extract*: Mengambil data mentah dari sumber aslinya (berkas JSON portal TVRI).
   - *Transform*: Membersihkan, memvalidasi, dan merekayasa fitur baru (menghitung panjang judul, konversi format tanggal).
   - *Load*: Memuat hasil akhir ke tempat penyimpanan terstruktur (Parquet dan MongoDB).

2. **Apache Spark & PySpark**:  
   Apache Spark adalah mesin komputasi terdistribusi (*distributed computing engine*) sumber terbuka yang dirancang untuk memproses data berukuran sangat besar dengan sangat cepat. **PySpark** adalah antarmuka resmi Python untuk menjalankan operasi Apache Spark.

3. **SparkSession**:  
   Pintu gerbang utama (*entry point*) untuk berinteraksi dengan fungsionalitas Apache Spark. Melalui `SparkSession`, program dapat membaca file, membuat DataFrame terdistribusi, dan mengeksekusi operasi query SQL.

4. **In-Memory Distributed Computing**:  
   Kemampuan Spark untuk memproses dan menyimpan data langsung di dalam memori RAM komputer (bukan berulang-ulang membaca dan menulis ke hard drive/SSD). Hal ini membuat komputasi Spark hingga puluhan kali lebih cepat dibandingkan teknologi lawas seperti Hadoop MapReduce.

5. **DataFrame**:  
   Struktur data dua dimensi berbentuk baris dan kolom yang memiliki skema (nama kolom dan tipe datanya). Di PySpark, DataFrame didistribusikan ke partisi memori sehingga pemrosesan kolom berjalan secara paralel.

6. **Apache Parquet & Columnar Storage**:  
   Format penyimpanan file berkas terbuka yang menyimpan data berbasis **kolom** (*column-oriented*), bukan berbasis baris seperti file CSV atau JSON.
   - *Keunggulan*: Sangat hemat ruang penyimpanan karena kolom dengan tipe data serupa mudah dikompresi, serta sangat cepat saat membaca hanya kolom-kolom tertentu (*column projection*).

7. **Snappy Compression**:  
   Algoritma kompresi data buatan Google yang diintegrasikan secara standar di Apache Parquet. Snappy mengutamakan kecepatan kompresi dan dekompresi data yang sangat tinggi dengan penggunaan CPU yang efisien.

8. **NoSQL Database (MongoDB)**:  
   Basis data non-relasional yang menyimpan informasi dalam format dokumen semi-terstruktur mirip JSON (BSON). Sangat fleksibel untuk data artikel berita yang memiliki variasi atribut dinamis.

9. **Data Ingestion**:  
   Proses membawa atau memasukkan data mentah dari sistem sumber (seperti hasil web scraping) ke dalam sistem analitik untuk pertama kalinya.

10. **Feature Engineering**:  
    Proses pembuatan kolom atau variabel baru berdasarkan data yang sudah ada untuk memperkaya analisis bisnis. Contoh di proyek ini: mengekstrak kolom `tahun` dari tanggal, serta membuat kolom `panjang_judul` dan `is_viral`.

11. **Benchmarking & Storage Latency**:  
    Uji komparasi performa antara dua teknologi penyimpanan (misalnya Parquet vs JSON) untuk mengukur efisiensi ukuran file (*file size*) dan kecepatan waktu baca (*read latency*).

---

### B. Istilah Statistika Deskriptif & Analitik Bisnis
12. **Five-Number Summary (Ringkasan 5 Angka Tukey)**:  
    Kumpulan lima statistik deskriptif kunci yang memberikan gambaran menyeluruh tentang sebaran data tanpa terpengaruh oleh asumsi distribusi normal:
    - Nilai Minimum (nilai terkecil).
    - Kuartil 1 / $Q1$ (persentil ke-25).
    - Kuartil 2 / $Q2$ / Median (persentil ke-50 / titik tengah data).
    - Kuartil 3 / $Q3$ (persentil ke-75).
    - Nilai Maksimum (nilai terbesar).

13. **Kuartil ($Q1, Q2, Q3$) & IQR (*Interquartile Range*)**:  
    - *Kuartil* membagi urutan data yang sudah diurutkan menjadi 4 bagian yang sama besar (masing-masing 25%).
    - *IQR* adalah selisih antara Kuartil 3 dan Kuartil 1 ($IQR = Q3 - Q1$). IQR menggambarkan rentang di mana 50% data inti berada.

14. **Skewness (Kemiringan Distribusi Data / Right-Skewed)**:  
    Ukuran ketidaksimetrisan distribusi data. Data views berita TVRI bersifat **Right-Skewed** (miring ke kanan positif), artinya mayoritas artikel berada pada views menengah ke bawah, tetapi ada segelintir artikel yang mencapai jutaan views sehingga menarik garis ekor ke arah kanan.
    - *Dampak*: Nilai rata-rata (*mean* = 39.012 views) menjadi sangat tinggi dan tidak representatif untuk menggambarkan artikel umum (median = 5.216 views).

15. **Outliers (Pencilan) vs Inliers**:  
    - *Outlier*: Titik data yang berada jauh di luar pola mayoritas data lainnya.
    - *Inlier*: Titik data yang berada di dalam rentang wajar mayoritas populasi data.

16. **Tukey's Upper Whisker (Batas Atas Pencilan)**:  
    Formula statistik standar ciptaan pakar John Tukey untuk mendeteksi batas kewajaran data:
    $$\text{Upper Whisker} = Q3 + 1,5 \times IQR$$
    Di proyek ini, batas atasnya adalah **80.544 views**. Semua artikel di atas batas ini didefinisikan secara ilmiah sebagai artikel *viral outlier*.

17. **Dual-Track Management**:  
    Strategi pengelolaan data di mana populasi dipisahkan menjadi dua alur penanganan:
    - *Track Inlier (Rutin)*: Digunakan oleh redaksi untuk mengukur performa artikel harian menggunakan nilai median.
    - *Track Outlier (Viral)*: Dipelajari sebagai studi kasus keberhasilan amplifikasi konten tanpa mengotori metrik evaluasi harian tim jurnalis.

18. **3-Tier vs 5-Tier Engagement Framework**:  
    - *3-Tier (Lama)*: Skema sederhana berdasarkan angka bulat (Rendah < 1.000, Sedang 1.000–10.000, Tinggi > 10.000). Skema ini memiliki kelemahan karena menumpuk 41,8% berita ke dalam kategori 'Tinggi'.
    - *5-Tier (Modern & Ilmiah)*: Skema baru berbasis batas kuartil dan Tukey Whisker yang membagi data secara proporsional dan objektif:
      - Tier 1: Niche ($\le Q1$)
      - Tier 2: Moderate ($Q1 - Q2$)
      - Tier 3: Healthy Organic ($Q2 - Q3$)
      - Tier 4: High Impact ($Q3 - \text{Whisker}$)
      - Tier 5: Viral Outlier ($> \text{Whisker}$)

---

## 📈 Hasil Utama & Temuan Kunci

1. **Volume & Integritas Data**:
   - Total data bersih yang dianalisis: **3.735 artikel berita unik**.
   - Total akumulasi penayangan pembaca: **145.711.722 views**.
   - Integritas data pasca-ETL mencapai **100% tanpa nilai null** pada seluruh kolom utama.
2. **Kategori Penggerak Utama**:
   - Kategori **Daerah** merupakan penyumbang artikel terbanyak (mendekati 2.500 berita).
   - Kategori **Olahraga** memiliki performa rata-rata penayangan tertinggi per artikel (dipicu oleh liputan akbar PON XXI Aceh-Sumut).
3. **Efisiensi Penyimpanan Kolom (Parquet)**:
   - Format Apache Parquet terkompresi Snappy berhasil mengurangi ukuran penyimpanan sebesar **63%** dibandingkan JSON mentah (408 KB vs 1.082 KB).
4. **Validasi Ambang Batas Viral**:
   - Ditemukan **501 artikel viral outlier** (13,4% dari total berita) yang melampaui batas Tukey (80.544 views). Artikel-artikel inilah yang memegang peranan terbesar dalam mengerek total views portal TVRI.

---

## 📁 Struktur Berkas Direktori

```text
├── 01_exploration.ipynb               # Tahap 1: Eksplorasi Data & Quality Profiling (Pandas)
├── 02_pyspark_transform.ipynb         # Tahap 2: Transformasi Data Terdistribusi & Load (PySpark)
├── 03_etl_validation.ipynb            # Tahap 3: Validasi Pasca-ETL, Benchmarking & Visualisasi Bisnis
├── 04_deep_dive_analytics.ipynb       # Tahap 4: Dispersi Kuartil, Outlier, & 5-Tier Framework
├── app.py                             # Executive Insight Dashboard (Streamlit)
├── config.py                          # Modul konfigurasi sistem & pembaca .env
├── convert_views.py                   # Utilitas konversi string views ke integer
├── tvri_all_pages_news.json           # Dataset mentah scraping portal TVRI (3.739 baris)
├── konversi_tvri_all_pages_news.json  # Dataset input terkonversi views integer
├── cleaned_tvri_news.json             # Dataset staging hasil pembersihan tahap 01 (JSON)
├── cleaned_tvri_news.csv              # Dataset staging hasil pembersihan tahap 01 (CSV)
├── tvri_transformed.parquet           # Dataset target utama format Parquet (3.735 baris, 15 kolom)
├── tvri_agg_kategori.parquet          # Tabel agregasi dimensi kategori
├── tvri_agg_engagement.parquet        # Tabel agregasi dimensi engagement
├── tvri_agg_waktu.parquet             # Tabel agregasi dimensi temporal tahunan
├── 01_grafik_tren_temporal.png        # Grafik 1: Tren penayangan per tahun (2018-2026)
├── 02_grafik_kategori_views.png       # Grafik 2: Total & rata-rata views per kategori
├── 03_grafik_proporsi_engagement.png  # Grafik 3: Proporsi tingkat engagement (Donut Chart)
├── 04_grafik_korelasi_judul.png       # Grafik 4: Sebaran korelasi panjang judul vs views
├── 05_grafik_top_berita.png           # Grafik 5: Top 10 berita terpopuler sepanjang masa
├── 09_grafik_komparasi_3tier_vs_5tier.png # Grafik 9: Komparasi skema 3-Tier vs 5-Tier
├── 10_grafik_heatmap_kategori_5tier.png   # Grafik 10: Heatmap matriks kategori x 5-Tier
├── sql/                               # Direktori skrip SQL PostgreSQL
│   ├── schema_postgresql.sql          # DDL Skema tabel fakta dan agregasi PostgreSQL
│   └── analysis_queries.sql           # Query SQL untuk analisis & reporting
├── .env                               # Kredensial rahasia database (git-ignored)
├── .env.example                       # Templat kredensial publik
├── README.md                          # Dokumentasi lengkap proyek & kamus istilah
├── LAPORAN_PROYEK_BIG_DATA_TVRI.md    # Dokumen naskah laporan akademik lengkap
├── Tugas_studi_kasus_big_data.pdf     # Panduan tugas studi kasus resmi
└── Draft Surat Permohonan Izin dan Akses Data Riset Akademik - LPP TVRI.docx # Dokumen izin riset
```

---

*Disusun dengan penuh dedikasi untuk penyelesaian Tugas Akhir Semester Mata Kuliah Big Data Analytics.*
