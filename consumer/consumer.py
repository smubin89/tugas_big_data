"""
============================================================
Kafka Consumer + Stream Processing
File: consumer/consumer.py
============================================================
Melakukan:
  1. Filtering data tidak valid
  2. Fraud Detection sederhana (rule-based)
  3. Enrichment dengan data user dari CSV
  4. Agregasi transaksi per window
  5. Menyimpan hasil ke PostgreSQL
"""

import json
import logging
import os
import signal
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone, timedelta
from typing import Optional

import csv
import psycopg2
import psycopg2.extras
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer

# ─────────────────────────────────────────
# LOGGING
# ─────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [CONSUMER] %(levelname)s - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger(__name__)

# ─────────────────────────────────────────
# ENVIRONMENT VARIABLES
# ─────────────────────────────────────────
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC_TXN         = os.getenv("KAFKA_TOPIC_TRANSACTIONS", "ecommerce.transactions")
KAFKA_TOPIC_FRAUD       = os.getenv("KAFKA_TOPIC_FRAUD",        "ecommerce.fraud.alerts")
KAFKA_TOPIC_AGG         = os.getenv("KAFKA_TOPIC_AGGREGATED",   "ecommerce.aggregated")
KAFKA_GROUP_ID          = os.getenv("KAFKA_CONSUMER_GROUP",     "ecommerce-consumer-group")

DB_HOST     = os.getenv("DB_HOST",     "localhost")
DB_PORT     = int(os.getenv("DB_PORT", "5432"))
DB_NAME     = os.getenv("DB_NAME",     "ecommerce_db")
DB_USER     = os.getenv("DB_USER",     "kafka_user")
DB_PASSWORD = os.getenv("DB_PASSWORD", "kafka_password123")

CSV_PATH = "/app/data/users.csv"

# ─────────────────────────────────────────
# FRAUD DETECTION RULES & THRESHOLDS
# ─────────────────────────────────────────
FRAUD_RULES = {
    "AMOUNT_VERY_HIGH":        {"threshold": 30_000_000,  "score": 40, "severity": "HIGH"},
    "AMOUNT_EXTREMELY_HIGH":   {"threshold": 75_000_000,  "score": 70, "severity": "CRITICAL"},
    "QUANTITY_EXCESSIVE":      {"threshold": 50,           "score": 25, "severity": "MEDIUM"},
    "SUSPICIOUS_IP":           {"ips": [
        "185.220.101.45", "195.54.160.130",
        "91.108.4.1", "185.220.100.240", "91.108.56.1"
    ], "score": 35, "severity": "HIGH"},
    "MULTIPLE_PAYMENT":        {"score": 15, "severity": "LOW"},
    "OFF_HOURS_TRANSACTION":   {"score": 20, "severity": "MEDIUM"},  # 00:00-04:00
    "ROUND_AMOUNT":            {"score": 10, "severity": "LOW"},
}

FRAUD_SCORE_THRESHOLD = 40  # score >= 40 → flagged as fraud

# ─────────────────────────────────────────
# LOAD DATA USER DARI CSV (Enrichment)
# ─────────────────────────────────────────
def load_user_data(csv_path: str) -> dict:
    """Load data user dari CSV ke dictionary untuk enrichment."""
    users = {}
    try:
        with open(csv_path, "r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for row in reader:
                users[row["user_id"]] = {
                    "username":        row["username"],
                    "email":           row["email"],
                    "city":            row["city"],
                    "tier":            row["tier"],
                    "join_date":       row.get("join_date", ""),
                    "total_purchases": int(row.get("total_purchases", 0)),
                    "credit_limit":    int(row.get("credit_limit", 3_000_000)),
                }
        logger.info(f"✅ Berhasil memuat {len(users)} data user dari CSV")
    except FileNotFoundError:
        logger.warning(f"⚠️  File CSV tidak ditemukan: {csv_path}. Enrichment dinonaktifkan.")
    except Exception as e:
        logger.error(f"❌ Error membaca CSV: {e}")
    return users


# ─────────────────────────────────────────
# VALIDASI DATA
# ─────────────────────────────────────────
def validate_transaction(txn: dict) -> tuple[bool, list[str]]:
    """
    Validasi transaksi. Return (is_valid, list_of_errors).
    Transaksi invalid tidak akan disimpan ke tabel utama.
    """
    errors = []

    # Cek field wajib
    required_fields = ["transaction_id", "user_id", "category", "amount", "quantity", "timestamp"]
    for field in required_fields:
        if field not in txn or txn[field] is None:
            errors.append(f"Field '{field}' tidak ada atau null")

    if errors:
        return False, errors

    # Validasi amount
    try:
        amount = float(txn["amount"])
        if amount <= 0:
            errors.append(f"Amount tidak valid: {amount} (harus > 0)")
        if amount > 500_000_000:
            errors.append(f"Amount melampaui batas maksimum: {amount:,.0f}")
    except (ValueError, TypeError):
        errors.append(f"Amount bukan angka: {txn['amount']}")

    # Validasi quantity
    try:
        qty = int(txn["quantity"])
        if qty <= 0:
            errors.append(f"Quantity tidak valid: {qty} (harus > 0)")
        if qty > 500:
            errors.append(f"Quantity tidak wajar: {qty}")
    except (ValueError, TypeError):
        errors.append(f"Quantity bukan integer: {txn['quantity']}")

    # Validasi user_id format
    if "user_id" in txn and not str(txn["user_id"]).startswith("USR"):
        errors.append(f"Format user_id tidak valid: {txn['user_id']}")

    # Validasi timestamp
    if "timestamp" in txn:
        try:
            datetime.fromisoformat(str(txn["timestamp"]).replace("Z", "+00:00"))
        except ValueError:
            errors.append(f"Format timestamp tidak valid: {txn['timestamp']}")

    return len(errors) == 0, errors


# ─────────────────────────────────────────
# FRAUD DETECTION ENGINE
# ─────────────────────────────────────────
def detect_fraud(txn: dict, user_data: dict) -> tuple[bool, float, list[str], str]:
    """
    Analisis fraud berbasis aturan (rule-based).
    Return: (is_fraud, fraud_score, fraud_reasons, severity)
    """
    fraud_score   = 0.0
    fraud_reasons = []
    max_severity  = "NONE"

    severity_rank = {"NONE": 0, "LOW": 1, "MEDIUM": 2, "HIGH": 3, "CRITICAL": 4}

    amount   = float(txn.get("amount", 0))
    quantity = int(txn.get("quantity", 0))
    ip       = txn.get("ip_address", "")

    # ── Rule 1: Amount sangat tinggi ────────────────────────────────
    if amount >= FRAUD_RULES["AMOUNT_EXTREMELY_HIGH"]["threshold"]:
        rule = FRAUD_RULES["AMOUNT_EXTREMELY_HIGH"]
        fraud_score += rule["score"]
        fraud_reasons.append(f"Amount ekstrem: Rp {amount:,.0f}")
        if severity_rank[rule["severity"]] > severity_rank[max_severity]:
            max_severity = rule["severity"]

    elif amount >= FRAUD_RULES["AMOUNT_VERY_HIGH"]["threshold"]:
        rule = FRAUD_RULES["AMOUNT_VERY_HIGH"]
        fraud_score += rule["score"]
        fraud_reasons.append(f"Amount sangat tinggi: Rp {amount:,.0f}")
        if severity_rank[rule["severity"]] > severity_rank[max_severity]:
            max_severity = rule["severity"]

    # ── Rule 2: Quantity berlebihan ──────────────────────────────────
    if quantity > FRAUD_RULES["QUANTITY_EXCESSIVE"]["threshold"]:
        rule = FRAUD_RULES["QUANTITY_EXCESSIVE"]
        fraud_score += rule["score"]
        fraud_reasons.append(f"Quantity tidak wajar: {quantity} unit")
        if severity_rank[rule["severity"]] > severity_rank[max_severity]:
            max_severity = rule["severity"]

    # ── Rule 3: IP mencurigakan ──────────────────────────────────────
    if ip in FRAUD_RULES["SUSPICIOUS_IP"]["ips"]:
        rule = FRAUD_RULES["SUSPICIOUS_IP"]
        fraud_score += rule["score"]
        fraud_reasons.append(f"IP mencurigakan: {ip}")
        if severity_rank[rule["severity"]] > severity_rank[max_severity]:
            max_severity = rule["severity"]

    # ── Rule 4: Jam transaksi tidak wajar (00:00 - 04:00 WIB) ───────
    try:
        ts   = datetime.fromisoformat(str(txn["timestamp"]).replace("Z", "+00:00"))
        hour = (ts.hour + 7) % 24  # UTC+7 (WIB)
        if 0 <= hour < 4:
            rule = FRAUD_RULES["OFF_HOURS_TRANSACTION"]
            fraud_score += rule["score"]
            fraud_reasons.append(f"Transaksi jam rawan: {hour:02d}:00 WIB")
            if severity_rank[rule["severity"]] > severity_rank[max_severity]:
                max_severity = rule["severity"]
    except Exception:
        pass

    # ── Rule 5: Amount bilangan bulat besar (biasa pada carding) ─────
    if amount > 1_000_000 and amount % 100_000 == 0:
        rule = FRAUD_RULES["ROUND_AMOUNT"]
        fraud_score += rule["score"]
        fraud_reasons.append(f"Amount round number mencurigakan: Rp {amount:,.0f}")
        if severity_rank[rule["severity"]] > severity_rank[max_severity]:
            max_severity = rule["severity"]

    # ── Rule 6: Amount melebihi credit limit user ────────────────────
    user_id = txn.get("user_id", "")
    if user_id in user_data:
        credit_limit = user_data[user_id].get("credit_limit", 3_000_000)
        if amount > credit_limit * 1.5:
            fraud_score += 25
            fraud_reasons.append(
                f"Melebihi 150% credit limit user (limit: Rp {credit_limit:,.0f})"
            )
            if severity_rank["HIGH"] > severity_rank[max_severity]:
                max_severity = "HIGH"

    is_fraud = fraud_score >= FRAUD_SCORE_THRESHOLD
    if max_severity == "NONE" and is_fraud:
        max_severity = "LOW"

    return is_fraud, round(fraud_score, 2), fraud_reasons, max_severity


# ─────────────────────────────────────────
# ENRICHMENT: Tambahkan data user ke transaksi
# ─────────────────────────────────────────
def enrich_transaction(txn: dict, user_data: dict) -> dict:
    """Tambahkan informasi user dari CSV ke data transaksi."""
    user_id   = txn.get("user_id", "")
    user_info = user_data.get(user_id, {})

    txn["username"]  = user_info.get("username",  "Unknown User")
    txn["user_city"] = user_info.get("city",      "Unknown City")
    txn["user_tier"] = user_info.get("tier",      "regular")

    return txn


# ─────────────────────────────────────────
# DATABASE OPERATIONS
# ─────────────────────────────────────────
class DatabaseManager:
    def __init__(self):
        self.conn = None
        self.connect()

    def connect(self):
        """Buat koneksi ke PostgreSQL dengan retry."""
        for attempt in range(10):
            try:
                self.conn = psycopg2.connect(
                    host     = DB_HOST,
                    port     = DB_PORT,
                    dbname   = DB_NAME,
                    user     = DB_USER,
                    password = DB_PASSWORD
                )
                self.conn.autocommit = False
                logger.info("✅ Koneksi PostgreSQL berhasil")
                return
            except psycopg2.OperationalError as e:
                logger.warning(f"⚠️  Percobaan {attempt+1}/10 koneksi DB gagal: {e}")
                time.sleep(5)
        raise RuntimeError("❌ Tidak dapat terhubung ke PostgreSQL setelah 10 percobaan")

    def ensure_connected(self):
        """Pastikan koneksi masih aktif, reconnect jika perlu."""
        try:
            self.conn.cursor().execute("SELECT 1")
        except Exception:
            logger.warning("⚠️  Koneksi DB terputus, reconnecting...")
            self.connect()

    def save_transaction(self, txn: dict, status: str, is_fraud: bool,
                         fraud_score: float, fraud_reasons: list,
                         kafka_offset: int, kafka_partition: int):
        """Simpan satu transaksi ke tabel transactions."""
        self.ensure_connected()
        try:
            with self.conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO transactions (
                        transaction_id, user_id, username, user_city, user_tier,
                        product_name, category, amount, quantity,
                        payment_method, device_type, ip_address,
                        status, is_fraud, fraud_reasons, fraud_score,
                        raw_timestamp, kafka_offset, kafka_partition
                    ) VALUES (
                        %(transaction_id)s, %(user_id)s, %(username)s, %(user_city)s, %(user_tier)s,
                        %(product_name)s, %(category)s, %(amount)s, %(quantity)s,
                        %(payment_method)s, %(device_type)s, %(ip_address)s,
                        %(status)s, %(is_fraud)s, %(fraud_reasons)s, %(fraud_score)s,
                        %(raw_timestamp)s, %(kafka_offset)s, %(kafka_partition)s
                    )
                    ON CONFLICT (transaction_id) DO NOTHING
                """, {
                    "transaction_id":  txn.get("transaction_id", ""),
                    "user_id":         txn.get("user_id", ""),
                    "username":        txn.get("username", "Unknown"),
                    "user_city":       txn.get("user_city", ""),
                    "user_tier":       txn.get("user_tier", "regular"),
                    "product_name":    txn.get("product_name", ""),
                    "category":        txn.get("category", ""),
                    "amount":          float(txn.get("amount", 0)),
                    "quantity":        int(txn.get("quantity", 1)),
                    "payment_method":  txn.get("payment_method", ""),
                    "device_type":     txn.get("device_type", ""),
                    "ip_address":      txn.get("ip_address", ""),
                    "status":          status,
                    "is_fraud":        is_fraud,
                    "fraud_reasons":   fraud_reasons,
                    "fraud_score":     fraud_score,
                    "raw_timestamp":   txn.get("timestamp", datetime.now(timezone.utc).isoformat()),
                    "kafka_offset":    kafka_offset,
                    "kafka_partition": kafka_partition,
                })
            self.conn.commit()
        except Exception as e:
            self.conn.rollback()
            logger.error(f"❌ Error simpan transaksi: {e}")

    def save_fraud_alert(self, txn: dict, fraud_score: float,
                         fraud_reasons: list, severity: str):
        """Simpan fraud alert ke tabel fraud_alerts."""
        self.ensure_connected()
        try:
            with self.conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO fraud_alerts (
                        transaction_id, user_id, username, amount,
                        fraud_score, fraud_reasons, alert_severity,
                        ip_address, device_type
                    ) VALUES (
                        %(transaction_id)s, %(user_id)s, %(username)s, %(amount)s,
                        %(fraud_score)s, %(fraud_reasons)s, %(alert_severity)s,
                        %(ip_address)s, %(device_type)s
                    )
                """, {
                    "transaction_id": txn.get("transaction_id", ""),
                    "user_id":        txn.get("user_id", ""),
                    "username":       txn.get("username", "Unknown"),
                    "amount":         float(txn.get("amount", 0)),
                    "fraud_score":    fraud_score,
                    "fraud_reasons":  fraud_reasons,
                    "alert_severity": severity,
                    "ip_address":     txn.get("ip_address", ""),
                    "device_type":    txn.get("device_type", ""),
                })
            self.conn.commit()
        except Exception as e:
            self.conn.rollback()
            logger.error(f"❌ Error simpan fraud alert: {e}")

    def save_aggregation(self, window_start: datetime, window_end: datetime,
                         category: str, stats: dict):
        """Simpan agregasi per window ke tabel transaction_aggregations."""
        self.ensure_connected()
        try:
            with self.conn.cursor() as cur:
                cur.execute("""
                    INSERT INTO transaction_aggregations (
                        window_start, window_end, category,
                        total_transactions, total_amount, avg_amount,
                        fraud_count, valid_count, invalid_count
                    ) VALUES (
                        %(window_start)s, %(window_end)s, %(category)s,
                        %(total_transactions)s, %(total_amount)s, %(avg_amount)s,
                        %(fraud_count)s, %(valid_count)s, %(invalid_count)s
                    )
                    ON CONFLICT (window_start, category)
                    DO UPDATE SET
                        total_transactions = EXCLUDED.total_transactions,
                        total_amount       = EXCLUDED.total_amount,
                        avg_amount         = EXCLUDED.avg_amount,
                        fraud_count        = EXCLUDED.fraud_count,
                        valid_count        = EXCLUDED.valid_count,
                        invalid_count      = EXCLUDED.invalid_count
                """, {
                    "window_start":       window_start,
                    "window_end":         window_end,
                    "category":           category,
                    "total_transactions": stats["total"],
                    "total_amount":       stats["total_amount"],
                    "avg_amount":         stats["total_amount"] / stats["total"] if stats["total"] > 0 else 0,
                    "fraud_count":        stats["fraud"],
                    "valid_count":        stats["valid"],
                    "invalid_count":      stats["invalid"],
                })
            self.conn.commit()
        except Exception as e:
            self.conn.rollback()
            logger.error(f"❌ Error simpan agregasi: {e}")


# ─────────────────────────────────────────
# STREAM AGGREGATION ENGINE
# ─────────────────────────────────────────
class AggregationWindow:
    """
    Agregasi transaksi dalam tumbling window (setiap 60 detik).
    Menyimpan statistik per kategori.
    """
    WINDOW_SIZE_SECONDS = 60

    def __init__(self):
        self.reset()

    def reset(self):
        self.window_start = datetime.now(timezone.utc)
        self.window_end   = self.window_start + timedelta(seconds=self.WINDOW_SIZE_SECONDS)
        self.stats        = defaultdict(lambda: {
            "total": 0, "total_amount": 0.0,
            "fraud": 0, "valid": 0, "invalid": 0
        })

    def add(self, category: str, amount: float, is_fraud: bool, status: str):
        s = self.stats[category]
        s["total"]        += 1
        s["total_amount"] += max(amount, 0)
        if is_fraud:
            s["fraud"] += 1
        if status == "valid":
            s["valid"] += 1
        elif status == "invalid":
            s["invalid"] += 1

    def is_expired(self) -> bool:
        return datetime.now(timezone.utc) >= self.window_end

    def get_and_reset(self) -> tuple[datetime, datetime, dict]:
        ws, we, st = self.window_start, self.window_end, dict(self.stats)
        self.reset()
        return ws, we, st


# ─────────────────────────────────────────
# MAIN CONSUMER LOOP
# ─────────────────────────────────────────
def run_consumer():
    logger.info("🚀 Menginisialisasi Consumer...")
    time.sleep(8)  # Tunggu Kafka siap

    # Load user data untuk enrichment
    user_data = load_user_data(CSV_PATH)

    # Inisialisasi DB
    db = DatabaseManager()

    # Inisialisasi Producer (untuk forward ke fraud topic)
    fraud_producer = Producer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "client.id":         "ecommerce-fraud-forwarder",
        "acks":              "1",
    })

    # Konfigurasi Consumer
    consumer_config = {
        "bootstrap.servers":        KAFKA_BOOTSTRAP_SERVERS,
        "group.id":                 KAFKA_GROUP_ID,
        "auto.offset.reset":        "latest",      # Mulai dari pesan terbaru
        "enable.auto.commit":       False,          # Manual commit untuk kontrol
        "max.poll.interval.ms":     300000,
        "session.timeout.ms":       30000,
        "heartbeat.interval.ms":    10000,
        "fetch.min.bytes":          1,
        "fetch.wait.max.ms":        500,
    }

    consumer = Consumer(consumer_config)
    consumer.subscribe([KAFKA_TOPIC_TXN])

    # Graceful shutdown
    running = True
    def shutdown(sig, frame):
        nonlocal running
        logger.info("🛑 Menerima sinyal shutdown...")
        running = False
    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT,  shutdown)

    # Statistik & Agregasi
    agg_window    = AggregationWindow()
    total_msg     = 0
    total_valid   = 0
    total_invalid = 0
    total_fraud   = 0
    last_log_time = time.time()
    log_interval  = 15  # detik

    logger.info(f"📥 Consumer aktif, subscribe ke topic: {KAFKA_TOPIC_TXN}")
    logger.info(f"   Consumer Group: {KAFKA_GROUP_ID}")
    logger.info("─" * 60)

    try:
        while running:
            # Poll pesan dari Kafka
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                # Tidak ada pesan, cek window expiry
                if agg_window.is_expired():
                    ws, we, stats = agg_window.get_and_reset()
                    for cat, st in stats.items():
                        db.save_aggregation(ws, we, cat, st)
                    if stats:
                        logger.info(f"📊 Window {ws.strftime('%H:%M:%S')}-{we.strftime('%H:%M:%S')} | "
                                    f"{sum(s['total'] for s in stats.values())} transaksi disimpan ke agregasi")
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error(f"❌ Kafka error: {msg.error()}")
                continue

            total_msg += 1

            # ── Parse JSON ──────────────────────────────────────────────
            try:
                txn = json.loads(msg.value().decode("utf-8"))
            except json.JSONDecodeError as e:
                logger.warning(f"⚠️  Pesan bukan JSON valid: {e}")
                consumer.commit(msg)
                continue

            # ── STEP 1: ENRICHMENT ──────────────────────────────────────
            txn = enrich_transaction(txn, user_data)

            # ── STEP 2: VALIDASI ────────────────────────────────────────
            is_valid, validation_errors = validate_transaction(txn)

            if not is_valid:
                # Simpan sebagai transaksi invalid
                db.save_transaction(
                    txn, status="invalid",
                    is_fraud=False, fraud_score=0.0, fraud_reasons=validation_errors,
                    kafka_offset=msg.offset(), kafka_partition=msg.partition()
                )
                agg_window.add(txn.get("category", "Unknown"), 0, False, "invalid")
                total_invalid += 1
                consumer.commit(msg)
                continue

            # ── STEP 3: FRAUD DETECTION ─────────────────────────────────
            is_fraud, fraud_score, fraud_reasons, severity = detect_fraud(txn, user_data)

            status = "suspicious" if is_fraud else "valid"

            # ── STEP 4: SIMPAN KE POSTGRESQL ────────────────────────────
            db.save_transaction(
                txn, status=status,
                is_fraud=is_fraud, fraud_score=fraud_score, fraud_reasons=fraud_reasons,
                kafka_offset=msg.offset(), kafka_partition=msg.partition()
            )

            if is_fraud:
                total_fraud += 1
                # Simpan fraud alert
                db.save_fraud_alert(txn, fraud_score, fraud_reasons, severity)

                # Forward ke fraud topic
                fraud_payload = {
                    "transaction_id": txn.get("transaction_id"),
                    "user_id":        txn.get("user_id"),
                    "username":       txn.get("username"),
                    "amount":         txn.get("amount"),
                    "fraud_score":    fraud_score,
                    "fraud_reasons":  fraud_reasons,
                    "severity":       severity,
                    "timestamp":      datetime.now(timezone.utc).isoformat(),
                }
                fraud_producer.produce(
                    topic = KAFKA_TOPIC_FRAUD,
                    value = json.dumps(fraud_payload).encode("utf-8"),
                    key   = txn.get("user_id", "").encode("utf-8"),
                )
                fraud_producer.poll(0)
            else:
                total_valid += 1

            # ── STEP 5: AGREGASI ─────────────────────────────────────────
            agg_window.add(
                txn.get("category", "Unknown"),
                float(txn.get("amount", 0)),
                is_fraud,
                status
            )

            # Simpan agregasi jika window expired
            if agg_window.is_expired():
                ws, we, stats = agg_window.get_and_reset()
                for cat, st in stats.items():
                    db.save_aggregation(ws, we, cat, st)

            # ── COMMIT OFFSET ─────────────────────────────────────────────
            consumer.commit(msg)

            # ── LOG BERKALA ───────────────────────────────────────────────
            now = time.time()
            if now - last_log_time >= log_interval:
                fraud_rate = (total_fraud / total_valid * 100) if total_valid > 0 else 0
                logger.info(
                    f"📊 Stats | Total: {total_msg:,} | "
                    f"Valid: {total_valid:,} | "
                    f"Invalid: {total_invalid:,} | "
                    f"Fraud: {total_fraud:,} ({fraud_rate:.1f}%)"
                )
                last_log_time = now

    except KafkaException as e:
        logger.error(f"❌ KafkaException: {e}")
    finally:
        logger.info("🔄 Menutup consumer...")
        consumer.close()
        fraud_producer.flush(10)
        logger.info("✅ Consumer selesai.")


if __name__ == "__main__":
    run_consumer()
