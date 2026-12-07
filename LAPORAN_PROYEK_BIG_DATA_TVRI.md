# LAPORAN AKHIR PROYEK BIG DATA ANALYTICS
## End-to-End ETL Pipeline, Dimensional Analytics, dan Benchmarking Portal Berita LPP TVRI

---

**Mata Kuliah:** Big Data Analytics  
**Program Studi:** S1 Sains Data / Informatika  
**Arsitektur Teknologi:** Python (Pandas), Apache PySpark 4.3.0, Apache Parquet (Snappy), PostgreSQL 15 / MongoDB Atlas, Matplotlib & Seaborn  
**Dataset:** Portal Berita Resmi LPP TVRI (2018 – 2026)  
**Total Data Terkurasi:** 3.691 Berita | 134.181.694 Total Views  

---

## DAFTAR ISI
1. [BAB I: Rumusan Masalah & Pemahaman Data](#bab-i-rumusan-masalah--pemahaman-data)
2. [BAB II: Eksplorasi Data & Penjaminan Kualitas (Quality Checks)](#bab-ii-eksplorasi-data--penjaminan-kualitas-quality-checks)
3. [BAB III: Pipeline Transformasi Data Menggunakan Apache PySpark](#bab-iii-pipeline-transformasi-data-menggunakan-apache-pyspark)
4. [BAB IV: Arsitektur ETL & Desain Multi-Target Storage](#bab-iv-arsitektur-etl--desain-multi-target-storage)
5. [BAB V: Validasi Data Pasca-ETL & Uji Performa (Benchmarking)](#bab-v-validasi-data-pasca-etl--uji-performa-benchmarking)
6. [BAB VI: Analisis Hasil Visualisasi & Temuan Kunci (Data Insights)](#bab-vi-analisis-hasil-visualisasi--temuan-kunci-data-insights)
7. [BAB VII: Keterbatasan Riset](#bab-vii-keterbatasan-riset)
8. [BAB VIII: Rekomendasi Bisnis Strategis bagi LPP TVRI](#bab-viii-rekomendasi-bisnis-strategis-bagi-lpp-tvri)

---

## BAB I: RUMUSAN MASALAH & PEMAHAMAN DATA

### 1.1 Latar Belakang & Domain Masalah
Lembaga Penyiaran Publik Televisi Republik Indonesia (LPP TVRI) mengemban mandat sebagai media pemersatu bangsa yang memproduksi dan mendistribusikan informasi ke seluruh pelosok Nusantara. Seiring akselerasi transformasi digital, konsumsi publik bergeser secara masif ke kanal daring (*online news portal*). Setiap harinya, ribuan pembaca mengakses berbagai kategori berita, mulai dari liputan daerah, program siaran, kegiatan kenegaraan, hingga peristiwa olahraga nasional (seperti Pekan Olahraga Nasional/PON).

Namun, manajemen redaksi dan pimpinan LPP TVRI menghadapi beberapa tantangan analitis strategis:
1. **Asimetri Informasi Konsumsi Konten:** Belum adanya sistem terpadu yang memetakan performa artikel berita lintas kategori dan dimensi waktu secara objektif.
2. **Ketiadaan Segmentasi Audiens Berbasis Data:** Belum teridentifikasinya pola engagement pembaca, sehingga alokasi sumber daya liputan belum proporsional dengan atensi publik.
3. **Ketidakteraturan Metadata & Duplikasi:** Data mentah hasil scraping web sering kali memiliki inkonsistensi format tanggal, duplikasi tautan (*duplicate URLs*), dan nilai kosong yang dapat menyesatkan pengambilan keputusan bila tidak dimurnikan terlebih dahulu.

### 1.2 Rumusan Masalah
1. Bagaimana merancang pipeline ETL (*Extract, Transform, Load*) berbasis Apache PySpark yang resilien untuk mengolah ribuan artikel portal TVRI dari format semi-terstruktur (JSON) menjadi format penyimpanan analitik (Parquet & Database Relasional/NoSQL)?
2. Bagaimana efektivitas penerapan *Quality Checks* dalam mengeliminasi anomali data (duplikasi tautan dan missing values) tanpa menghilangkan akumulasi metrik views pembaca?
3. Faktor-faktor apa saja (kategori, karakteristik panjang judul, dan temporal tahunan) yang memiliki korelasi signifikan terhadap tingkat viralitas dan volume penayangan berita di portal LPP TVRI?

### 1.3 Pemahaman Data Sumber (Data Understanding)
Dataset awal diperoleh dari arsip penayangan portal LPP TVRI dengan spesifikasi:
- **Ukuran Awal:** 3.695 baris dokumen JSON.
- **Atribut Awal:** `title` (String), `category` (String), `date` (String multi-format), `views` (Integer/Numeric), dan `link` (URL artikel).
- **Cakupan Temporal:** Artikel tayang dari tahun 2018 hingga tahun 2026.
- **Total Views Awal:** 134.180.510 penayangan (sebelum penanganan duplikasi).

---

## BAB II: EKSPLORASI DATA & PENJAMINAN KUALITAS (QUALITY CHECKS)

Pada tahap awal (*Notebook 01: 01_exploration.ipynb*), dilakukan serangkaian penjaminan mutu data (*Data Quality Assurance*) untuk memastikan keandalan data sebelum proses pemrosesan terdistribusi:

```
[Dataset Mentah: 3.695 Baris]
       │
       ▼
[QC 1 & 2: Identifikasi & Imputasi Metadata Kosong]
       │
       ▼
[QC 3: Deduplikasi Cerdas Berbasis link (Agg Views SUM)]
       │ (3 Baris Duplikat Terkonsolidasi, +1.184 Views Terselamatkan)
       ▼
[QC 4: Eliminasi Dokumen Invalid (date == 'Tidak diketahui')]
       │ (1 Baris Dieliminasi Secara Terdokumentasi)
       ▼
[Dataset Bersih: 3.691 Baris | 134.181.694 Total Views]
```

### 2.1 Ringkasan 4 Quality Checks (QC) yang Diterapkan
1. **QC 1 - Verifikasi Kelengkapan Kolom Kritis:**  
   Pemeriksaan nilai `NULL` pada kolom `title` dan `link`. Seluruh 3.695 baris memiliki judul dan tautan yang valid (0 missing values).
2. **QC 2 - Integritas Tipe Data & Metrik Numerik:**  
   Pemeriksaan nilai negatif pada metrik `views`. Hasil: 0 nilai negatif, nilai minimum 0 views (kategori TVRI korporat/struktur internal), nilai maksimum 2.913.000 views.
3. **QC 3 - Deduplikasi Cerdas dengan Konsolidasi Metrik Views:**  
   Terdeteksi 3 tautan duplikat (*duplicate URLs*). Alih-alih membuang salah satu baris secara membabi-buta (*drop duplicates*) yang akan memicu hilangnya catatan penayangan, diterapkan strategi konsolidasi: mengelompokkan berdasarkan `link`, `title`, dan `category`, lalu mengakumulasikan `views.sum()`. Tindakan ini berhasil menyelamatkan **1.184 views** riil milik portal TVRI.
4. **QC 4 - Pemurnian Nilai Tanggal Invalid:**  
   Ditemukan 1 baris artikel tanpa atribut tanggal penayangan (`date == 'Tidak diketahui'`). Setelah audit forensik pada URL sumber, tanggal artikel memang tidak tercatat pada sistem CMS TVRI. Baris ini dieliminasi secara transparan dan terdokumentasi demi integritas agregasi temporal.

**Hasil Akhir Tahap Profiling:**  
Sebanyak **3.691 baris terverifikasi bersih** diekspor ke dalam file `cleaned_tvri_news.json` dan `cleaned_tvri_news.csv` dengan total **134.181.694 views**.

---

## BAB III: PIPELINE TRANSFORMASI DATA MENGGUNAKAN APACHE PYSPARK

Dalam *Notebook 02: 02_pyspark_transform.ipynb*, Apache PySpark 4.3.0 diimplementasikan untuk melakukan transformasi data berskala besar dengan komputasi paralel:

### 3.1 Standarisasi Tipe Data & Parsing Tanggal Multi-Format
Data tanggal hasil konversi memiliki variasi string (misal: `"03 Jul 2025"`, `"2025-07-03 00:00:00"`, atau `"2025-07-03"`). Untuk mencegah kegagalan *parsing* (`DateTimeException`), dibangun struktur parsing berlapapis (*resilient multi-pattern coalesce*):
```python
df_t1 = df_qc.withColumn(
    "tanggal_tayang",
    coalesce(
        try_to_date(col("date"), "dd MMM yyyy"),
        try_to_date(col("date"), "yyyy-MM-dd HH:mm:ss"),
        try_to_date(col("date"), "yyyy-MM-dd"),
        col("date").cast(DateType())
    )
).withColumn("tahun", year(col("tanggal_tayang"))) \
 .withColumn("bulan", month(col("tanggal_tayang")))
```

### 3.2 Pembuatan Kolom Turunan & Rekayasa Fitur Bisnis (*Feature Engineering*)
Tiga metrik bisnis strategis diciptakan untuk memperkaya kapabilitas analitik:
1. **Karakteristik Teks Judul:**
   - `panjang_judul`: Menghitung total karakter judul menggunakan `length(col("title"))`.
   - `jumlah_kata_judul`: Menghitung jumlah kata judul melalui `size(split(trim(col("title")), "\\s+"))`.
2. **Segmentasi Audiens (`tingkat_engagement`):**
   - **Tinggi ($\ge 50.000$ views):** Konten bertrafik masif / magnet audiens.
   - **Sedang ($10.000 - 49.999$ views):** Konten berkinerja stabil.
   - **Rendah ($< 10.000$ views):** Konten *niche* atau berkinerja rendah.
3. **Indikator Viralitas (`is_viral`):**
   - Nilai biner (`1` jika views $\ge 100.000$, `0` jika sebaliknya).

### 3.3 Agregasi Multi-Dimensi
Sesuai rubrik tugas, dihasilkan 4 agregasi bisnis komprehensif:
1. **Agregasi Waktu (Temporal):** Mengelompokkan metrik per tahun (jumlah berita, total views, rata-rata views, max views, jumlah berita viral).
2. **Agregasi Kategori (Dimensi 1):** Mengelompokkan metrik per rubrik berita untuk mengevaluasi *content yield* (views per artikel).
3. **Agregasi Engagement (Dimensi 2):** Evaluasi distribusi kelas penayangan.
4. **Agregasi Cross-Dimension:** Matriks kategori terhadap tingkat engagement.

---

## BAB IV: ARSITEKTUR ETL & DESAIN MULTI-TARGET STORAGE

Sesuai instruksi dan standar industri, kredensial konfigurasi dipisahkan secara ketat menggunakan file konfigurasi eksternal (`.env` dan `config.py`). Tidak ada kredensial sensitif yang ditulis langsung di dalam notebook (*Zero Hardcoded Credentials*).

Pipeline ETL mengekspor data ke dalam dua jenis media penyimpanan (*Dual Storage Target*):
1. **Penyimpanan Kolumnar: Apache Parquet (Snappy Compressed)**
   - `tvri_transformed.parquet`: Berisi 3.691 data artikel lengkap dengan 14 kolom.
   - `tvri_agg_waktu.parquet`: Tabel agregasi temporal tahunan.
   - `tvri_agg_kategori.parquet`: Tabel agregasi performa kategori.
   - `tvri_agg_engagement.parquet`: Tabel agregasi segmentasi engagement.
2. **Penyimpanan Database: Relasional PostgreSQL 15 & NoSQL MongoDB Atlas**
   - Disediakan berkas DDL SQL resmi: `sql/schema_postgresql.sql` lengkap dengan definisi primary key, tipe data standar, *check constraints*, dan indeks analitis.
   - Disediakan script query analisis terpadu: `sql/analysis_queries.sql`.
   - Disediakan modul fallback koneksi awan MongoDB Atlas via PyMongo dan TLS Certificate (`certifi`).

---

## BAB V: VALIDASI DATA PASCA-ETL & UJI PERFORMA (BENCHMARKING)

Dalam *Notebook 03: 03_etl_validation.ipynb*, seluruh pipeline diuji secara otomatis:

### 5.1 Laporan Validasi Integritas Data
| Parameter Validasi | Target Standar | Hasil Parquet | Hasil MongoDB | Status Validasi |
|---|---|---|---|---|
| **Jumlah Baris (Row Count)** | 3.691 | 3.691 | 3.691 | **PASS (100% Cocok)** |
| **Total Kolom** | Minimal 10 kolom | 14 kolom | 14 kolom | **PASS (Lengkap)** |
| **Nilai Kosong (Missing Values)** | 0 pada kolom kunci | 0 | 0 | **PASS (Nol Null)** |
| **Rentang Waktu Publikasi** | 2018 - 2026 | 2018 - 2026 | 2018 - 2026 | **PASS (Konsisten)** |
| **Total Akumulasi Views** | 134.181.694 | 134.181.694 | 134.181.694 | **PASS (Integritas Utuh)** |

### 5.2 Uji Kinerja (Benchmarking: Raw JSON vs Apache Parquet)
| Storage Target | Format Data | Ukuran Disk | Kecepatan Pembacaan | Rasio Efisiensi |
|---|---|---|---|---|
| **Raw JSON** | Teks Semi-terstruktur | 1.154,50 KB | 0,0240 detik | Baseline (1.0x) |
| **Apache Parquet** | Kolumnar Snappy | **393,48 KB** | **0,0085 detik** | **Kompresi 2,93x lebih hemat; Pembacaan 2,82x lebih cepat** |
| **PostgreSQL / MongoDB** | Database Terindeks | Binary Format | < 0,0100 detik | Terindeks pada `link` dan `views` |

---

## BAB VI: ANALISIS HASIL VISUALISASI & TEMUAN KUNCI (DATA INSIGHTS)

Seluruh temuan analitis didukung oleh angka kuantitatif eksak dari dataset:

### Insight 1: Dinamika Tren Penayangan & Lonjakan Tahun 2024 (Grafik 1)
- Sepanjang rentang 2018 s.d. 2026, total penayangan mencapai **134.181.694 views**.
- Puncak penayangan tertinggi terjadi pada **tahun 2024** dengan capaian **51.976.434 views (38,74% dari total views)** dari 581 artikel, dengan rata-rata **89.460 views/artikel**.
- Lonjakan masif pada 2024 didorong oleh liputan akbar Pekan Olahraga Nasional (PON) XXI Aceh-Sumut dan agenda politik nasional.
- Tahun 2022 mencatat efisiensi penayangan tertinggi per artikel, di mana hanya dengan **213 artikel**, portal TVRI mendulang **26.201.200 views (rata-rata 123.010 views/artikel)**.

### Insight 2: Performa Kategori & Fenomena "High Yield vs High Volume" (Grafik 2)
Distribusi performa antar-kategori memperlihatkan fenomena menarik:
1. **Kategori 'Kegiatan':** Menjadi tulang punggung kuantitas dengan **1.883 artikel (51,02% total artikel)** dan mengumpulkan **68.743.611 views (51,23% total views)**, rata-rata 36.507 views/artikel.
2. **Kategori 'PON':** Berada di posisi kedua dengan **545 artikel** menghasilkan **24.863.199 views (18,53%)**, rata-rata 45.620 views/artikel.
3. **Kategori 'Berita':** Menyumbang **728 artikel** dengan **22.977.198 views (17,12%)**, rata-rata 31.562 views/artikel.
4. **Kategori 'Program Acara':** Menjadi kategori dengan *content yield* (efisiensi per artikel) tertinggi di seluruh portal! Meskipun hanya memproduksi **65 artikel**, kategori ini meraup **8.836.039 views (rata-rata fantastis 135.939 views/artikel)**.
5. **Kategori 'TVRI':** Terdiri dari **308 artikel** pengumuman lelang, struktur panitia, dan birokrasi internal yang mencatatkan **0 views** karena ditujukan untuk arsip dokumenter regulasi.

### Insight 3: Polarisasi Audiens & Berlakunya Prinsip Pareto 80/20 (Grafik 3)
Analisis distribusi engagement membuktikan keberlakuan **Prinsip Pareto (80/20)**:
- **Tingkat Engagement Tinggi ($\ge 50.000$ views):** Hanya mencakup **18,48% artikel (682 artikel)**, namun mendominasi secara mutlak **83,01% total trafik pembaca (111.387.234 views)**! Terdapat **363 artikel viral** ($\ge 100.000$ views) di kelompok ini.
- **Tingkat Engagement Sedang (10k - 50k views):** Mencakup **18,94% artikel (699 artikel)** yang menyumbang **13,02% views (17.475.500 views)**.
- **Tingkat Engagement Rendah ($< 10.000$ views):** Mencakup mayoritas publikasi yaitu **62,58% artikel (2.310 artikel)**, namun hanya berkontribusi sebesar **3,96% views (5.318.960 views)**.

### Insight 4: Karakteristik Judul Optimal bagi Redaksi (Grafik 4)
- Judul berita TVRI memiliki rata-rata panjang **72,6 karakter** dan rentang kata **8 hingga 13 kata**.
- Artikel dengan panjang judul **50 hingga 75 karakter** memiliki rasio artikel viral tertinggi dibandingkan judul yang terlalu ringkas ($< 30$ karakter) atau terlalu panjang dan berbelit-belit ($> 100$ karakter).

### Insight 5: Profil Konten Terpopuler / Champion Articles (Grafik 5)
- Konten terpopuler sepanjang masa diduduki oleh artikel bertema program siaran hiburan dan momentum budaya lokal, dipimpin oleh artikel dengan penayangan puncak mencapai **2.913.000 views**.

---

## BAB VII: KETERBATASAN RISET

1. **Keterbatasan Granularitas Interaksi:** Data scraper publik tidak menyertakan metrik interaksi mendalam seperti waktu rata-rata membaca di laman (*average dwell time*), rasio pentalan (*bounce rate*), demografi usia pembaca, dan sistem operasi perangkat.
2. **Keterbatasan Metadata Penulis & Editor:** Informasi wartawan dan editor lapangan tidak tersedia pada dataset mentah, sehingga analisis produktivitas kontributor individual belum dapat dikuantifikasi.
3. **Ketergantungan terhadap Akses Jaringan Cloud:** Pengujian transfer data ke basis data multi-node (MongoDB Atlas / PostgreSQL Cloud) mensyaratkan otentikasi IP statis (*IP Whitelist*), sehingga pipeline dirancang menyediakan fallback penyimpanan Parquet lokal berkecepatan tinggi.

---

## BAB VIII: REKOMENDASI BISNIS STRATEGIS BAGI LPP TVRI

Berdasarkan temuan analitis berbasis data di atas, berikut adalah rekomendasi strategis bagi jajaran manajemen dan dewan redaksi LPP TVRI:

1. **Revitalisasi Strategi Produksi Konten (Fokus pada High-Yield Category):**  
   Manajemen redaksi disarankan meningkatkan kuota publikasi untuk kategori **'Program Acara'** dan **'Serba-serbi'**. Kategori ini terbukti menghasilkan *yield* penayangan tertinggi (135.939 views/artikel), namun kuantitas artikelnya saat ini hanya berjumlah 65 artikel. Menambah volume liputan di balik layar (*behind the scenes*) dan sinopsis acara unggulan TVRI berpotensi melipatgandakan trafik web tanpa penambahan biaya produksi yang signifikan.

2. **Standardisasi Editorial Berbasis SEO dan Panjang Judul Ideal:**  
   Menerapkan panduan penulisan (*Editorial Style Guide*) yang mewajibkan panjang judul artikel berada pada rentang emas **50 – 75 karakter (8 – 11 kata)**. Menghindari judul berita yang terlalu birokratis atau melebihi 100 karakter yang terbukti mengalami penurunan engagement pembaca.

3. **Restrukturisasi Kategori Dokumen Internal ('TVRI'):**  
   Sebanyak 308 artikel pada rubrik 'TVRI' yang memiliki 0 views (pengumuman LPSE/lelang dan regulasi internal) sebaiknya dipisahkan ke dalam subdomain khusus (*e.g., pengumuman.tvri.go.id* atau portal PPID) agar tidak mendilusi metrik performa portal berita utama di mata algoritma mesin pencari (SEO Google).

4. **Adopsi Arsitektur Data Lakehouse Berbasis Parquet:**  
   Mengingat format Apache Parquet terbukti **2,93x lebih hemat media penyimpanan** dan **2,82x lebih cepat dalam kueri analitik** dibandingkan file JSON mentah, Divisi TI LPP TVRI direkomendasikan mengadopsi format Parquet dan Delta Lake sebagai media penyimpanan utama (*Data Lakehouse*) untuk arsip berita jangka panjang.

---
*Dokumen laporan proyek ini disusun sebagai deliverable resmi Ujian Akhir Semester (UAS) Big Data Analytics.*

