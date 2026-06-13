# 🛒 Real-Time E-Commerce Transaction Monitoring
### Tugas Besar Big Data — Apache Kafka + Python + PostgreSQL + Streamlit

---

## 🏗️ Arsitektur Sistem

```
┌─────────────────────────────────────────────────────────────────┐
│                    DOCKER COMPOSE NETWORK                        │
│                                                                  │
│   ┌──────────────┐    ┌────────────────────────────────────┐    │
│   │   Producer   │    │         Apache Kafka Cluster        │    │
│   │  (Python)    │───▶│  ┌──────────┐   ┌──────────────┐  │    │
│   │  30 TPS      │    │  │Zookeeper │   │  Kafka Broker│  │    │
│   │  JSON Format │    │  │Port:2181 │   │  Port: 9092  │  │    │
│   └──────────────┘    │  └──────────┘   └──────────────┘  │    │
│                        │                                    │    │
│                        │  Topics:                           │    │
│                        │  • ecommerce.transactions (P:3)   │    │
│                        │  • ecommerce.fraud.alerts (P:1)   │    │
│                        │  • ecommerce.aggregated   (P:1)   │    │
│                        └───────────────┬────────────────────┘    │
│                                        │                         │
│   ┌────────────────────────────────────▼──────────────────────┐  │
│   │              Consumer + Stream Processing (Python)         │  │
│   │                                                            │  │
│   │  1. Filtering        → Validasi amount, qty, format       │  │
│   │  2. Enrichment       → Join dengan data user (CSV)        │  │
│   │  3. Fraud Detection  → Rule-based scoring (0-100)         │  │
│   │  4. Aggregation      → Tumbling window 60 detik           │  │
│   └────────────────────────────────────┬───────────────────────┘  │
│                                        │                          │
│   ┌────────────────────────────────────▼───────────────────────┐  │
│   │                     PostgreSQL :5432                        │  │
│   │  • transactions          • fraud_alerts                    │  │
│   │  • transaction_aggregations  • users                       │  │
│   └────────────────────────────────────┬───────────────────────┘  │
│                                        │                          │
│   ┌────────────────────────────────────▼───────────────────────┐  │
│   │             Streamlit Dashboard :8501                       │  │
│   │  • KPI Cards  • Time Series  • Fraud Table  • Auto Refresh │  │
│   └─────────────────────────────────────────────────────────────┘  │
│                                                                  │
│   Kafka UI (monitoring) → http://localhost:8080                  │
└─────────────────────────────────────────────────────────────────┘
```

---

## 📁 Struktur Folder

```
ecommerce-kafka-project/
│
├── docker-compose.yml          ← Orkestrator semua container
│
├── producer/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── producer.py             ← Generate 30 transaksi/detik
│
├── consumer/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── consumer.py             ← Filtering + Fraud + Enrichment + DB
│
├── dashboard/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── app.py                  ← Streamlit real-time dashboard
│   └── .streamlit/
│       └── config.toml
│
├── postgres/
│   └── init.sql                ← Schema + Views + Seed data
│
├── data/
│   └── users.csv               ← Data user untuk enrichment
│
├── test_system.py              ← Script pengujian sistem
└── README.md
```

---

## 🚀 Panduan Instalasi & Menjalankan

### Prasyarat

1. **Docker Desktop** — Download dari https://www.docker.com/products/docker-desktop/
   - Pastikan WSL 2 backend diaktifkan (Settings → General → Use WSL 2)
   - Alokasikan minimal 4 GB RAM untuk Docker (Settings → Resources → Memory: 4 GB)

2. **Verifikasi instalasi:**
   ```powershell
   docker --version          # Docker Desktop 4.x
   docker compose version    # v2.x
   ```

---

### LANGKAH 1 — Kloning / Buat Folder Proyek

Buat folder proyek dan pastikan semua file sudah sesuai struktur di atas.

```powershell
# Masuk ke folder proyek
cd ecommerce-kafka-project
```

---

### LANGKAH 2 — Jalankan Semua Container

```powershell
# Build image dan jalankan semua service
docker compose up --build -d

# Pantau proses startup (tekan Ctrl+C untuk keluar dari log, container tetap berjalan)
docker compose logs -f
```

**Urutan startup otomatis:**
1. Zookeeper → 2. Kafka → 3. PostgreSQL → 4. Kafka-UI → 5. Producer → 6. Consumer → 7. Dashboard

**Estimasi waktu:** ±90 detik sampai semua container sehat.

---

### LANGKAH 3 — Verifikasi Status Container

```powershell
docker compose ps
```

Output yang diharapkan:
```
NAME                    STATUS          PORTS
zookeeper               Up (healthy)    0.0.0.0:2181->2181/tcp
kafka                   Up (healthy)    0.0.0.0:9092->9092/tcp
postgres_ecommerce      Up (healthy)    0.0.0.0:5432->5432/tcp
kafka-ui                Up              0.0.0.0:8080->8080/tcp
kafka_producer          Up              -
kafka_consumer          Up              -
streamlit_dashboard     Up              0.0.0.0:8501->8501/tcp
```

---

### LANGKAH 4 — Akses Dashboard & Monitoring

| Service           | URL                        | Keterangan                    |
|-------------------|----------------------------|-------------------------------|
| 📊 Dashboard       | http://localhost:8501      | Real-time monitoring utama    |
| 🔴 Kafka UI        | http://localhost:8080      | Monitor topics, messages, lag |
| 🐘 PostgreSQL      | localhost:5432             | DB Client (DBeaver/pgAdmin)   |

---

### LANGKAH 5 — Jalankan Pengujian Sistem

```powershell
# Install dependencies test di host (opsional)
pip install confluent-kafka psycopg2-binary

# Tunggu minimal 60 detik setelah container berjalan, lalu:
python test_system.py
```

---

### Perintah Berguna Lainnya

```powershell
# Lihat log producer (transaksi yang dikirim)
docker compose logs -f producer

# Lihat log consumer (pemrosesan + fraud detection)
docker compose logs -f consumer

# Lihat log dashboard
docker compose logs -f dashboard

# Restart satu service
docker compose restart consumer

# Stop semua container (data tersimpan)
docker compose stop

# Stop dan hapus semua container + volume (reset total)
docker compose down -v

# Monitor penggunaan RAM real-time
docker stats
```

---

## 🔍 Penjelasan Desain Sistem

### Kafka Topic Design

| Topic                     | Partisi | Retention | Tujuan                          |
|---------------------------|---------|-----------|----------------------------------|
| ecommerce.transactions    | 3       | 1 jam     | Stream utama transaksi           |
| ecommerce.fraud.alerts    | 1       | 1 jam     | Alert fraud (low volume)         |
| ecommerce.aggregated      | 1       | 1 jam     | Hasil agregasi window            |

**Alasan 3 partisi** untuk `ecommerce.transactions`:
- Memungkinkan 3 consumer paralel jika diperlukan scale-out
- Key partitioning by `user_id` → transaksi user yang sama selalu ke partition yang sama
- Menjaga ordering per user

### Consumer Group

```
Consumer Group: ecommerce-consumer-group
  ├── Consumer Instance 1 → Partition 0
  ├── Consumer Instance 2 → Partition 1
  └── Consumer Instance 3 → Partition 2
```

### Fraud Detection Rules

| Rule                      | Threshold                | Score | Severity |
|---------------------------|--------------------------|-------|----------|
| Amount sangat tinggi      | > Rp 30 juta             | +40   | HIGH     |
| Amount ekstrem            | > Rp 75 juta             | +70   | CRITICAL |
| Quantity berlebihan       | > 50 unit                | +25   | MEDIUM   |
| IP mencurigakan           | Blocklist 5 IP           | +35   | HIGH     |
| Jam rawan (00:00-04:00)   | WIB midnight             | +20   | MEDIUM   |
| Round amount              | Kelipatan 100rb > 1jt    | +10   | LOW      |
| Melewati credit limit     | > 150% credit limit      | +25   | HIGH     |

**Total score ≥ 40 → Flagged sebagai fraud**

### Aliran Data Lengkap

```
[Producer]
  │  generate_transaction()  →  JSON 30x/detik
  │  topic key = user_id (partitioned by user)
  ▼
[Kafka: ecommerce.transactions]
  │  3 partitions, retention 1 jam
  ▼
[Consumer]
  ├── parse JSON
  ├── enrich_transaction()    →  join CSV users (in-memory dict)
  ├── validate_transaction()  →  cek amount, qty, format
  │     ├── invalid  → simpan status='invalid', skip fraud check
  │     └── valid    ↓
  ├── detect_fraud()          →  rule-based score 0-100
  │     ├── fraud    → simpan status='suspicious', forward ke fraud topic
  │     └── clean    → simpan status='valid'
  ├── AggregationWindow       →  tumbling window 60 detik per kategori
  │     └── flush saat expired → simpan ke transaction_aggregations
  └── commit offset           →  at-least-once delivery

[PostgreSQL]
  ├── transactions            →  semua transaksi (valid+invalid+suspicious)
  ├── fraud_alerts            →  hanya yang fraud
  └── transaction_aggregations → ringkasan per window

[Streamlit Dashboard]
  └── query views setiap N detik → render charts & tables
```

---

## ⚙️ Optimasi RAM 8 GB

Konfigurasi sudah dioptimalkan di `docker-compose.yml`:

| Container          | Alokasi RAM | Konfigurasi Kunci                        |
|--------------------|-------------|------------------------------------------|
| Zookeeper          | 256 MB      | Default heap                             |
| Kafka              | 768 MB      | `-Xmx512M -Xms256M`, G1GC               |
| PostgreSQL         | 256 MB      | Alpine image, minimal config             |
| Kafka UI           | 256 MB      | Lightweight monitoring                   |
| Producer           | 128 MB      | Single-threaded, lz4 compression         |
| Consumer           | 256 MB      | Minimal footprint, in-memory aggregation |
| Dashboard          | 256 MB      | Streamlit lightweight                    |
| **TOTAL**          | **~2.2 GB** | **Sisakan 5.8 GB untuk Windows**         |

**Tips tambahan:**
- Tutup browser tab yang tidak perlu saat demo
- Matikan aplikasi berat lain (Teams, Zoom) saat running
- Gunakan `docker stats` untuk pantau RAM real-time

---

## 🎓 Poin Presentasi (untuk nilai maksimal)

### A. Jelaskan Arsitektur (5 menit)
- Tunjukkan diagram ASCII di atas
- Jelaskan mengapa Kafka cocok: **decoupling producer-consumer**, **fault tolerance**, **high throughput**
- Jelaskan mengapa tidak pakai Spark/Flink: "keterbatasan hardware, Kafka + Python consumer cukup untuk use case ini"

### B. Demo Live (10 menit)
1. Buka http://localhost:8080 → tunjukkan Kafka UI, pesan masuk real-time
2. Buka http://localhost:8501 → tunjukkan dashboard auto-refresh
3. Jalankan `docker compose logs -f consumer` → tunjukkan fraud detection berjalan
4. Query langsung di PostgreSQL: `SELECT * FROM fraud_alerts LIMIT 5;`

### C. Jelaskan Komponen Teknis
- **Producer**: "Menggunakan confluent-kafka Python library, mengirim 30 TPS dengan key partitioning by user_id"
- **Kafka Partitioning**: "3 partisi memungkinkan parallelisme, key by user_id menjaga ordering per user"
- **Consumer Group**: "Manual commit offset untuk at-least-once delivery guarantee"
- **Fraud Detection**: "Rule-based scoring karena ringan dan interpretable; total score ≥ 40 dari 7 rules"
- **Enrichment**: "Data user di-load ke memory sebagai dictionary O(1) lookup untuk efisiensi"
- **Aggregation**: "Tumbling window 60 detik per kategori, flush ke PostgreSQL saat window expired"

### D. Jawab Pertanyaan Umum
- *Kenapa tidak real-time streaming murni?* → "Consumer melakukan micro-batching tiap pesan dengan commit manual, ini pola stream processing yang valid"
- *Bagaimana fault tolerance?* → "Kafka menyimpan data di disk, consumer group offset tersimpan di Kafka, jika consumer restart akan lanjut dari offset terakhir"
- *Bagaimana scale jika traffic naik?* → "Tambah partisi Kafka dan tambah consumer instance dalam group yang sama"

---

## 📋 Skenario Pengujian Manual

```sql
-- Jalankan di PostgreSQL client setelah sistem berjalan 2 menit

-- 1. Total transaksi masuk
SELECT COUNT(*), status FROM transactions GROUP BY status;

-- 2. Fraud rate
SELECT
  COUNT(*) AS total,
  COUNT(*) FILTER (WHERE is_fraud) AS fraud,
  ROUND(COUNT(*) FILTER (WHERE is_fraud) * 100.0 / COUNT(*), 2) AS fraud_pct
FROM transactions;

-- 3. Top fraud reasons
SELECT UNNEST(fraud_reasons) AS reason, COUNT(*) AS freq
FROM fraud_alerts
GROUP BY reason ORDER BY freq DESC LIMIT 10;

-- 4. Revenue per kategori
SELECT category, SUM(amount) AS revenue
FROM transactions
WHERE status = 'valid'
GROUP BY category ORDER BY revenue DESC;

-- 5. Transaksi per menit (last 5 menit)
SELECT DATE_TRUNC('minute', raw_timestamp) AS menit, COUNT(*)
FROM transactions
WHERE raw_timestamp >= NOW() - INTERVAL '5 minutes'
GROUP BY 1 ORDER BY 1;
```

---

*Proyek ini dibuat untuk Tugas Besar Big Data — Teknik Informatika*
