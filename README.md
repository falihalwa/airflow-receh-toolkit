# My First Airflow Pipeline

Projek latihan **Apache Airflow 3.3.2** berbasis Docker Compose untuk membangun data pipeline ETL sederhana: mengolah data transaksi harian dari CSV menjadi laporan penjualan harian, lalu memuatnya ke database SQLite.

## Struktur Projek

```text
.
├── dags/
│   ├── my-first-pipeline.py          # DAG dasar (Hello World)
│   ├── daily-sales-pipeline.py       # Pipeline ETL: orders.csv -> daily_sales.csv
│   └── load-daily-sales-to-sqlite.py # Pipeline load: daily_sales.csv -> sales.db
├── data/
│   └── orders.csv                    # Data mentah transaksi (mounted read-only)
├── output/
│   ├── daily_sales.csv               # Output laporan penjualan harian (generated)
│   └── sales.db                      # Output database SQLite (generated)
└── docker-compose.yml                # Konfigurasi Airflow 3.3.2 standalone
```

## Penjelasan Pipeline (DAG)

Semua DAG ditulis menggunakan TaskFlow API (`@dag` dan `@task` dari `airflow.sdk`) dengan `schedule=None` (dijalankan secara manual melalui Airflow UI).

### 1. `my_first_pipeline` (`dags/my-first-pipeline.py`)
DAG pengenalan sederhana dengan satu task:
- **`say_hello`**: Mencetak `"Hello World!"` ke log task.

### 2. `daily_sales_pipeline` (`dags/daily-sales-pipeline.py`)
Pipeline ETL untuk mengubah data pesanan mentah menjadi ringkasan penjualan harian:
```text
extract -> transform -> validate -> publish
```
- **`extract`**: Membaca seluruh baris dari `/opt/airflow/data/orders.csv`.
- **`transform`**: Memfilter hanya transaksi dengan `status == "paid"`, lalu menghitung `total_order` dan total `revenue` per `order_date`.
- **`validate`**: Memastikan hasil agregasi tidak kosong, `total_order > 0`, dan `revenue >= 0`.
- **`publish`**: Menulis hasil agregasi ke `/opt/airflow/output/daily_sales.csv`.

### 3. `load_daily_sales_to_sqlite` (`dags/load-daily-sales-to-sqlite.py`)
Pipeline untuk memuat laporan penjualan harian ke database SQLite:
```text
read_report -> load_database -> check_database
```
- **`read_report`**: Membaca file `/opt/airflow/output/daily_sales.csv`.
- **`load_database`**: Membuka koneksi ke `/opt/airflow/output/sales.db`, membuat tabel `daily_sales` jika belum ada, menghapus isi lama untuk mencegah duplikasi, lalu memasukkan data baru.
- **`check_database`**: Memverifikasi jumlah baris di tabel `daily_sales` sesuai dengan jumlah baris yang dimuat.

Skema tabel `daily_sales` di SQLite:
| Kolom | Tipe | Keterangan |
| :--- | :--- | :--- |
| `date` | `TEXT PRIMARY KEY` | Tanggal transaksi (`YYYY-MM-DD`) |
| `total_orders` | `INTEGER` | Jumlah pesanan berstatus `paid` |
| `revenue` | `INTEGER NOT NULL` | Total nominal pendapatan harian |

## Cara Menjalankan

### Prasyarat
- Docker dan Docker Compose

### Langkah-langkah
1. Jalankan container Airflow:
   ```bash
   docker compose up -d
   ```
2. Buka Airflow UI di browser:
   ```text
   http://127.0.0.1:18088
   ```
3. Jalankan DAG secara berurutan dari UI:
   - Trigger `daily_sales_pipeline` untuk menghasilkan `output/daily_sales.csv`.
   - Trigger `load_daily_sales_to_sqlite` untuk memuat laporan ke `output/sales.db`.
4. Hentikan container jika sudah selesai:
   ```bash
   docker compose down
   ```
