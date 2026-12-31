\# Komparasi Kinerja Machine Learning Terdistribusi dan Single-Node untuk Deteksi Anomali Aktivitas Lalu Lintas Jaringan (CSE-CIC-IDS2018)



Proyek akhir mata kuliah \*\*Big Data (Semester 5)\*\* — Program Studi Ilmu Komputer, \*\*Institut Teknologi Bacharuddin Jusuf Habibie (ITH)\*\*, Parepare, Sulawesi Selatan (2026).



Proyek ini mengimplementasikan pipeline rekayasa data dan \*machine learning\* \*end-to-end\* berbasis \*\*Apache Spark (PySpark)\*\* pada dataset keamanan jaringan \*\*CSE-CIC-IDS2018\*\* (10 file CSV harian, \*\*16.233.002 baris\*\*, \*\*6.567,68 MB\*\*) untuk membandingkan efisiensi penyimpanan, performa eksekusi, skalabilitas, penggunaan memori, serta kualitas deteksi anomali antara \*\*Spark MLlib\*\* dan \*\*Scikit-Learn\*\*.



\---



\## Anggota Kelompok 8 — Kelas IK24-A



| No | Nama | NIM |

| :-: | :--- | :---: |

| 1 | Muh Nur Hidayah | 241011029 |



\---



\## Struktur Repositori



```text

Proyek\_bigData-/

├── notebooks/

│   ├── 01\_ingestion\_eda.ipynb              # Ingesti 10 CSV \& audit kualitas data

│   ├── 02\_etl\_parquet\_benchmark.ipynb      # ETL, deduplikasi, Parquet (Snappy) \& tuning partisi

│   ├── 03\_ml\_benchmark\_sklearn\_spark.ipynb # Komparasi Spark MLlib vs Scikit-Learn (6 skala)

│   └── 04\_visualisasi\_hasil.ipynb          # Generasi 8 grafik eksperimen (300 DPI)

├── results/

│   ├── eda\_file\_summary.csv                # Ringkasan volume \& header nyasar per file CSV

│   ├── eda\_label\_distribution.csv          # Distribusi 15 label asli \& header nyasar

│   ├── eda\_missing\_audit.csv               # Audit nilai bermasalah (NaN/Inf) per kolom

│   ├── benchmark\_csv\_vs\_parquet.csv        # Hasil benchmark CSV vs Parquet (Snappy)

│   ├── benchmark\_partition\_tuning.csv      # Hasil tuning spark.sql.shuffle.partitions

│   ├── benchmark\_ml\_comparison.csv         # Rekap lengkap 24 baris eksperimen ML

│   ├── etl\_metadata.json                   # Metadata fitur valid, split \& durasi ETL

│   └── figures/

│       ├── 01\_eda\_distribusi\_label.png

│       ├── 02\_eda\_volume\_per\_file.png

│       ├── 03\_benchmark\_csv\_vs\_parquet.png

│       ├── 04\_partition\_tuning.png

│       ├── 05\_ml\_waktu\_training\_scaling.png

│       ├── 06\_ml\_performa\_deteksi.png

│       ├── 07\_ml\_inferensi\_dan\_memori.png

│       └── 08\_ml\_metrik\_full\_comparison.png

├── report/                                 # Dokumen laporan akhir proyek

├── .gitignore                              # Mengecualikan dataset mentah \& cache Parquet

└── README.md

```



> \*\*Catatan Dataset:\*\* Folder `cicids2018\_raw/` (\~6,57 GB) dan `parquet\_cache/` (\~1,59 GB) sengaja tidak disertakan di GitHub karena melampaui batas ukuran file repositori. Dataset publik \*\*CSE-CIC-IDS2018\*\* dapat diunduh melalui sumber resmi Canadian Institute for Cybersecurity (CIC) dan Communications Security Establishment (CSE) di AWS.



\---



\## Lingkungan Eksperimen



\* \*\*Platform:\*\* Google Colab (single-machine, mode lokal Spark)

\* \*\*Spesifikasi:\*\* 2 core CPU, RAM 12 GiB tanpa Swap, Python 3.13

\* \*\*Framework Utama:\*\* Apache Spark (PySpark / Spark MLlib), Scikit-Learn, Pandas, NumPy, Matplotlib/Seaborn

\* \*\*Skema Klasifikasi:\*\* Biner — `Normal (0)` untuk trafik \*Benign\* dan `Anomali (1)` untuk 14 jenis serangan



\---



\## Ringkasan Metodologi \& Pipeline



1\. \*\*Ingesti \& Audit Kualitas Data (`01\_ingestion\_eda.ipynb`)\*\*

&#x20;  \* Memuat 10 file CSV harian (`02-14-2018.csv` s.d. `03-02-2018.csv`) dengan total \*\*16.233.002 baris\*\*.

&#x20;  \* Menemukan \*\*59 baris header nyasar\*\* string `"Label"` (1 di `02-16-2018.csv`, 33 di `02-28-2018.csv`, 25 di `03-01-2018.csv`).

&#x20;  \* Hanya 2 kolom yang memiliki nilai bermasalah (`NaN`/`Inf`): `flow\_byts\_s` (\*\*95.760 baris; 0,5899%\*\*) dan `flow\_pkts\_s` (\*\*95.760 baris; 0,5899%\*\*).

2\. \*\*ETL, Seleksi Fitur \& Konversi Parquet (`02\_etl\_parquet\_benchmark.ipynb`)\*\*

&#x20;  \* Setelah eliminasi 59 header nyasar (\*\*16.232.943 baris\*\*), pembersihan `NaN`/`Inf` serta deduplikasi menghapus \*\*5.413.368 baris\*\*, menyisakan \*\*10.819.575 baris bersih\*\* (penyusutan total \*\*33,35%\*\*).

&#x20;  \* Menghapus 4 kolom inkonsisten lintas file (`dst\_ip`, `flow\_id`, `src\_ip`, `src\_port`), 3 kolom non-fitur (`dst\_port`, `label`, `timestamp`), dan 8 fitur konstan (`bwd\_psh\_flags`, `bwd\_urg\_flags`, `fwd\_byts\_b\_avg`, `fwd\_pkts\_b\_avg`, `fwd\_blk\_rate\_avg`, `bwd\_byts\_b\_avg`, `bwd\_pkts\_b\_avg`, `bwd\_blk\_rate\_avg`), menyisakan \*\*69 fitur numerik valid\*\*.

&#x20;  \* Menyimpan data bersih ke format \*\*Apache Parquet (kompresi Snappy)\*\* dengan waktu tulis ETL \*\*2.609,321 detik\*\* (\~43 menit 29 detik), lalu membagi data menjadi \*\*8.654.062 baris Train (79,99%)\*\* dan \*\*2.165.513 baris Test (20,01%)\*\*.

3\. \*\*Benchmark ML Terdistribusi vs Single-Node (`03\_ml\_benchmark\_sklearn\_spark.ipynb`)\*\*

&#x20;  \* Menguji \*\*Logistic Regression\*\* dan \*\*Random Forest\*\* pada \*\*Spark MLlib\*\* dan \*\*Scikit-Learn\*\* di 6 skala target latih (`50k`, `150k`, `400k`, `1000k`, `2500k`, `Full`).

&#x20;  \* Batas aman memori single-node Scikit-Learn ditetapkan pada \*\*450.000 baris\*\* sehingga skala `1000k`, `2500k`, dan `Full` dilewati untuk mencegah \*Out-of-Memory (OOM)\*.

&#x20;  \* Seluruh model dievaluasi secara \*apples-to-apples\* pada sampel test identik sebanyak \*\*199.670 baris\*\* (Normal \*\*87,693%\*\*, Anomali \*\*12,307%\*\*, rasio \*imbalance\* \*\*7,13 : 1\*\*).

4\. \*\*Visualisasi Hasil (`04\_visualisasi\_hasil.ipynb`)\*\*

&#x20;  \* Mengolah seluruh file CSV dan `etl\_metadata.json` menjadi 8 grafik PNG beresolusi 300 DPI di `results/figures/`.



\---



\## Temuan Utama



\### 1. CSV Mentah vs Apache Parquet (Snappy)



| Format | Jumlah Baris | Ukuran Disk (MB) | Ukuran / Baris | `COUNT(\*)` (dtk) | `GROUP BY` (dtk) | Throughput `GROUP BY` |

| :--- | :---: | :---: | :---: | :---: | :---: | :---: |

| CSV (Mentah) | 16.233.002 | 6.567,68 | 424,2 byte | 31,688 | 160,255 | 101.295,0 baris/dtk |

| Parquet (Snappy) | 10.819.575 | 1.586,03 | 153,7 byte | 1,347 | 13,940 | 776.154,7 baris/dtk |



\* Penghematan ukuran disk: \*\*75,85%\*\* secara total (\*\*63,77%\*\* secara ternormalisasi per baris).

\* Percepatan kueri: \*\*23,5x\*\* pada `COUNT(\*)` dan \*\*11,5x\*\* pada agregasi `GROUP BY` (throughput \*\*7,66x\*\* lebih tinggi).



\### 2. Tuning `spark.sql.shuffle.partitions` (2 Core CPU)



| Jumlah Partisi | Waktu Eksekusi (dtk) | Perbandingan vs Optimal |

| :---: | :---: | :--- |

| 4 | 25,042 | +4,585 dtk (optimal 18,31% lebih cepat) |

| 8 | 21,499 | +1,042 dtk (optimal 4,85% lebih cepat) |

| \*\*16 (Optimal)\*\* | \*\*20,457\*\* | \*\*Tercepat\*\* |

| 32 | 26,681 | +6,224 dtk (optimal 23,33% lebih cepat) |

| 64 | 25,632 | +5,175 dtk (optimal 20,19% lebih cepat) |



\### 3. Komparasi Kinerja ML (Evaluasi pada 199.670 Baris Test)



\* \*\*Skala kecil (`50k` — 50.007 baris):\*\* Scikit-Learn lebih cepat karena bebas overhead penjadwalan JVM Spark (\*\*31,38x\*\* pada Logistic Regression: 1,011 vs 31,721 dtk; \*\*3,42x\*\* pada Random Forest: 10,487 vs 35,843 dtk).

\* \*\*Skala menengah (`400k` — 399.086 baris):\*\* Jarak kecepatan menyempit tajam (\*\*7,08x\*\* pada Logistic Regression: 6,387 vs 45,239 dtk; \*\*1,53x\*\* pada Random Forest: 85,070 vs 129,743 dtk), sementara RSS RAM proses Python Scikit-Learn melonjak hampir \*\*+600 MB\*\* dibanding skala `50k` (LR: 459,0 → 1.050,6 MB; RF: 486,7 → 1.086,6 MB).

\* \*\*Skala penuh (`Full` — 8.654.062 baris train, hanya Spark MLlib):\*\*



| Model (Spark MLlib) | Train (dtk) | Infer (dtk) | Accuracy | Precision (Anomali) | Recall (Anomali) | F1-Score (Anomali) | ROC-AUC |

| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |

| Logistic Regression | 978,348 | 1,923 | 0,9259 | 0,8908 | 0,4533 | 0,6008 | 0,9229 |

| \*\*Random Forest\*\* | \*\*2.810,649\*\* | \*\*18,133\*\* | \*\*0,9844\*\* | \*\*0,9881\*\* | \*\*0,8836\*\* | \*\*0,9329\*\* | \*\*0,9838\*\* |



> Detail seluruh 24 baris eksperimen (18 OK, 6 Dilewati) tersedia di \[`results/benchmark\_ml\_comparison.csv`](results/benchmark\_ml\_comparison.csv).



\---



\## Visualisasi Hasil Eksperimen



\### Distribusi Kelas \& Volume Trafik per File

!\[Distribusi Label dan Pergeseran Imbalance](results/figures/01\_eda\_distribusi\_label.png)

!\[Volume Trafik per File CSV](results/figures/02\_eda\_volume\_per\_file.png)



\### Benchmark Penyimpanan \& Tuning Partisi

!\[Benchmark CSV vs Parquet](results/figures/03\_benchmark\_csv\_vs\_parquet.png)

!\[Hasil Tuning Jumlah Partisi Shuffle](results/figures/04\_partition\_tuning.png)



\### Skalabilitas \& Kinerja Deteksi Anomali

!\[Skalabilitas Waktu Training](results/figures/05\_ml\_waktu\_training\_scaling.png)

!\[Perbandingan F1-Score dan ROC-AUC](results/figures/06\_ml\_performa\_deteksi.png)

!\[Throughput Inferensi dan Memori RAM](results/figures/07\_ml\_inferensi\_dan\_memori.png)

!\[Perbandingan Metrik Full Dataset](results/figures/08\_ml\_metrik\_full\_comparison.png)



\---



\## Cara Menjalankan Ulang



1\. Siapkan struktur folder `Proyek\_Big\_Data\_IDS2018/` di Google Drive beserta 10 file CSV mentah \*\*CSE-CIC-IDS2018\*\* di dalam `cicids2018\_raw/`.

2\. Buka Google Colab dan jalankan notebook secara berurutan:

&#x20;  1. `notebooks/01\_ingestion\_eda.ipynb`

&#x20;  2. `notebooks/02\_etl\_parquet\_benchmark.ipynb`

&#x20;  3. `notebooks/03\_ml\_benchmark\_sklearn\_spark.ipynb`

&#x20;  4. `notebooks/04\_visualisasi\_hasil.ipynb`

3\. Seluruh tabel hasil (`.csv`/`.json`) dan grafik (`.png`) akan tersimpan otomatis ke `results/` dan `results/figures/`.



\---



\## Referensi Utama



\* Canadian Institute for Cybersecurity (CIC) \& Communications Security Establishment (CSE), \*CSE-CIC-IDS2018 Dataset on AWS\*, University of New Brunswick.

\* Apache Software Foundation, \*Apache Spark \& MLlib Documentation\* (`spark.apache.org/docs/latest/`).

\* Apache Software Foundation, \*Apache Parquet Documentation\* (`parquet.apache.org`).

\* Pedregosa, F., et al., \*Scikit-learn: Machine Learning in Python\* (`scikit-learn.org`).

\* Zaharia, M., et al., \*Apache Spark: A Unified Engine for Big Data Processing\*, Communications of the ACM.



