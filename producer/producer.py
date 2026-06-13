"""
============================================================
Kafka Producer: Real-Time E-Commerce Transaction Generator
File: producer/producer.py
============================================================
Menghasilkan 20-50 transaksi per detik dalam format JSON
dan mengirimkannya ke Kafka topic: ecommerce.transactions
"""

import json
import random
import time
import uuid
import logging
import os
import signal
import sys
from datetime import datetime, timezone
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

# ─────────────────────────────────────────
# KONFIGURASI LOGGING
# ─────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [PRODUCER] %(levelname)s - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger(__name__)

# ─────────────────────────────────────────
# KONFIGURASI DARI ENVIRONMENT VARIABLE
# ─────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC             = os.getenv("KAFKA_TOPIC_TRANSACTIONS", "ecommerce.transactions")
TPS                     = int(os.getenv("TRANSACTIONS_PER_SECOND", "30"))

# ─────────────────────────────────────────
# DATA MASTER UNTUK GENERASI TRANSAKSI
# ─────────────────────────────────────────
USER_IDS = [f"USR{str(i).zfill(3)}" for i in range(1, 21)]

PRODUCTS = {
    "Elektronik": [
        ("Samsung Galaxy A55", 4_599_000, 9_500_000),
        ("iPhone 15 Pro",     18_999_000, 22_000_000),
        ("Laptop ASUS ROG",   14_500_000, 25_000_000),
        ("Headphone Sony",     1_200_000,  3_500_000),
        ("Smart TV LG 55",    7_800_000, 12_000_000),
        ("Tablet Xiaomi Pad",  3_200_000,  5_500_000),
        ("Kamera Canon EOS",  12_000_000, 18_000_000),
    ],
    "Fashion": [
        ("Kemeja Batik Premium",  250_000,   750_000),
        ("Jaket Kulit Pria",      850_000, 2_500_000),
        ("Sepatu Adidas Originals", 800_000, 1_800_000),
        ("Tas Wanita Branded",   1_200_000, 4_500_000),
        ("Dress Wanita Casual",    350_000,   900_000),
        ("Celana Jeans Levi's",   600_000, 1_200_000),
    ],
    "Makanan & Minuman": [
        ("Kopi Arabica Premium",  120_000,   350_000),
        ("Cokelat Godiva Import",  85_000,   250_000),
        ("Paket Snack Korea",      75_000,   180_000),
        ("Madu Asli Sumbawa",     180_000,   450_000),
        ("Susu Kambing Etawa",     95_000,   200_000),
    ],
    "Kesehatan & Kecantikan": [
        ("Vitamin C 1000mg",       85_000,   250_000),
        ("Skincare Set Korea",    450_000, 1_200_000),
        ("Masker N95 Box 50",      75_000,   180_000),
        ("Suplemen Omega 3",      150_000,   380_000),
        ("Parfum Original Dior",  1_800_000, 3_200_000),
    ],
    "Olahraga": [
        ("Sepeda Lipat Pacific",  2_500_000, 5_500_000),
        ("Dumbbell Set 10kg",      350_000,   800_000),
        ("Treadmill Elektrik",   4_500_000, 9_000_000),
        ("Jersey Futsal Printing", 150_000,   350_000),
        ("Raket Badminton Yonex",  750_000, 2_200_000),
    ],
    "Rumah & Taman": [
        ("AC 1 PK Daikin",       4_200_000, 7_500_000),
        ("Kulkas 2 Pintu Sharp",  3_800_000, 6_500_000),
        ("Mesin Cuci LG 8kg",    3_200_000, 5_800_000),
        ("Set Kursi Tamu Kayu",   2_800_000, 6_000_000),
        ("Tanaman Hias Monstera",  150_000,   500_000),
    ],
    "Buku & Pendidikan": [
        ("Novel Tere Liye",        85_000,   150_000),
        ("Kursus Python Online",  350_000,   900_000),
        ("Buku Big Data Analytics", 120_000,  280_000),
        ("Alat Tulis Premium Set",  75_000,   200_000),
    ],
}

PAYMENT_METHODS = ["transfer_bank", "kartu_kredit", "kartu_debit", "gopay", "ovo", "dana", "shopeepay", "cod"]
DEVICE_TYPES    = ["android", "ios", "desktop", "tablet"]

# IP ranges: beberapa IP mencurigakan untuk fraud simulation
NORMAL_IPS = [
    f"192.168.{random.randint(1,10)}.{random.randint(1,254)}" for _ in range(50)
] + [
    f"103.{random.randint(1,254)}.{random.randint(1,254)}.{random.randint(1,254)}" for _ in range(30)
]
SUSPICIOUS_IPS = [
    "10.0.0.1", "185.220.101.45", "195.54.160.130",
    "91.108.4.1", "185.220.100.240", "91.108.56.1",
]

# ─────────────────────────────────────────
# FUNGSI GENERASI TRANSAKSI
# ─────────────────────────────────────────
def generate_transaction() -> dict:
    """
    Generate satu transaksi e-commerce secara random.
    ~10% transaksi sengaja dibuat invalid atau suspicious untuk testing.
    """
    transaction_id = f"TXN-{uuid.uuid4().hex[:12].upper()}"
    user_id        = random.choice(USER_IDS)
    category       = random.choice(list(PRODUCTS.keys()))
    product_name, min_price, max_price = random.choice(PRODUCTS[category])
    quantity       = random.randint(1, 5)
    unit_price     = random.randint(min_price, max_price)

    # ── Simulasi transaksi invalid/anomali ──────────────────────────
    rand_val = random.random()

    if rand_val < 0.05:
        # 5% transaksi: amount negatif (invalid)
        amount = -abs(random.uniform(50_000, 500_000))
    elif rand_val < 0.08:
        # 3% transaksi: amount sangat besar (suspicious)
        amount = random.uniform(50_000_000, 200_000_000)
    elif rand_val < 0.10:
        # 2% transaksi: quantity tidak valid (invalid)
        quantity = random.choice([-1, 0, 999])
        amount   = unit_price * abs(quantity) if quantity > 0 else -1
    else:
        # 90% transaksi normal
        amount = unit_price * quantity

    # ── IP address ──────────────────────────────────────────────────
    is_suspicious_ip = random.random() < 0.08  # 8% IP mencurigakan
    ip_address = random.choice(SUSPICIOUS_IPS) if is_suspicious_ip else random.choice(NORMAL_IPS)

    transaction = {
        "transaction_id":  transaction_id,
        "user_id":         user_id,
        "product_name":    product_name,
        "category":        category,
        "amount":          round(amount, 2),
        "quantity":        quantity,
        "payment_method":  random.choice(PAYMENT_METHODS),
        "device_type":     random.choice(DEVICE_TYPES),
        "ip_address":      ip_address,
        "timestamp":       datetime.now(timezone.utc).isoformat(),
        "session_id":      f"SES-{uuid.uuid4().hex[:8].upper()}",
        "app_version":     random.choice(["1.0.0", "1.1.0", "1.2.3", "2.0.0"]),
    }

    return transaction


def delivery_report(err, msg):
    """Callback: dipanggil setelah pesan berhasil/gagal dikirim."""
    if err is not None:
        logger.error(f"❌ Pengiriman GAGAL: {err}")
    else:
        pass  # Diam saat sukses agar log tidak terlalu ramai


# ─────────────────────────────────────────
# FUNGSI SETUP KAFKA TOPIC
# ─────────────────────────────────────────
def ensure_topics_exist(bootstrap_servers: str):
    """Buat topic Kafka jika belum ada."""
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})

    topics_to_create = [
        NewTopic("ecommerce.transactions", num_partitions=3, replication_factor=1),
        NewTopic("ecommerce.fraud.alerts", num_partitions=1, replication_factor=1),
        NewTopic("ecommerce.aggregated",   num_partitions=1, replication_factor=1),
    ]

    existing_topics = admin.list_topics(timeout=10).topics.keys()
    new_topics      = [t for t in topics_to_create if t.topic not in existing_topics]

    if new_topics:
        futures = admin.create_topics(new_topics)
        for topic, future in futures.items():
            try:
                future.result()
                logger.info(f"✅ Topic '{topic}' berhasil dibuat")
            except Exception as e:
                logger.warning(f"⚠️  Topic '{topic}': {e}")
    else:
        logger.info("✅ Semua topic sudah ada")


# ─────────────────────────────────────────
# MAIN PRODUCER LOOP
# ─────────────────────────────────────────
def run_producer():
    """Main loop: kirim transaksi ke Kafka secara terus-menerus."""

    # Tunggu Kafka siap
    logger.info(f"🚀 Menghubungkan ke Kafka: {KAFKA_BOOTSTRAP_SERVERS}")
    time.sleep(5)

    # Setup topic
    max_retries = 10
    for attempt in range(max_retries):
        try:
            ensure_topics_exist(KAFKA_BOOTSTRAP_SERVERS)
            break
        except Exception as e:
            logger.warning(f"Percobaan {attempt+1}/{max_retries} setup topic gagal: {e}")
            time.sleep(5)

    # Konfigurasi Producer (dioptimalkan untuk throughput moderat)
    producer_config = {
        "bootstrap.servers":     KAFKA_BOOTSTRAP_SERVERS,
        "client.id":             "ecommerce-producer",
        "acks":                  "1",           # Tunggu leader saja (lebih cepat dari all)
        "compression.type":      "lz4",         # Kompresi ringan
        "batch.size":            16384,          # 16KB per batch
        "linger.ms":             10,             # Tunggu 10ms untuk batch lebih besar
        "queue.buffering.max.kbytes": 32768,       # 32MB buffer
        "max.in.flight.requests.per.connection": 5,
        "retries":               3,
        "retry.backoff.ms":      300,
    }

    producer = Producer(producer_config)

    # Graceful shutdown
    running = True
    def shutdown(sig, frame):
        nonlocal running
        logger.info("🛑 Menerima sinyal shutdown, menghentikan producer...")
        running = False
    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT,  shutdown)

    # Statistik
    total_sent    = 0
    total_errors  = 0
    start_time    = time.time()
    interval      = 1.0 / TPS   # detik per transaksi
    log_interval  = 10           # log setiap 10 detik

    logger.info(f"📦 Producer aktif — mengirim {TPS} transaksi/detik ke topic: {KAFKA_TOPIC}")
    logger.info("─" * 60)

    last_log_time = time.time()

    while running:
        loop_start = time.time()

        try:
            # Generate transaksi
            transaction = generate_transaction()

            # Serialize ke JSON
            value = json.dumps(transaction, ensure_ascii=False).encode("utf-8")
            key   = transaction["user_id"].encode("utf-8")

            # Kirim ke Kafka
            producer.produce(
                topic     = KAFKA_TOPIC,
                key       = key,
                value     = value,
                callback  = delivery_report
            )

            total_sent += 1

            # Poll untuk trigger delivery callbacks
            producer.poll(0)

        except BufferError:
            logger.warning("⚠️  Buffer Kafka penuh, menunggu...")
            producer.flush(timeout=5)
        except Exception as e:
            logger.error(f"❌ Error kirim transaksi: {e}")
            total_errors += 1
            time.sleep(1)

        # Log statistik berkala
        now = time.time()
        if now - last_log_time >= log_interval:
            elapsed    = now - start_time
            actual_tps = total_sent / elapsed if elapsed > 0 else 0
            logger.info(
                f"📊 Stats | Terkirim: {total_sent:,} | "
                f"Error: {total_errors} | "
                f"TPS aktual: {actual_tps:.1f} | "
                f"Uptime: {elapsed:.0f}s"
            )
            last_log_time = now

        # Rate limiting
        elapsed_loop = time.time() - loop_start
        sleep_time   = interval - elapsed_loop
        if sleep_time > 0:
            time.sleep(sleep_time)

    # Flush saat shutdown
    logger.info("🔄 Flushing pesan yang belum terkirim...")
    producer.flush(timeout=30)
    logger.info(f"✅ Producer selesai. Total terkirim: {total_sent:,}")


if __name__ == "__main__":
    run_producer()
