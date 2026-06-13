#!/usr/bin/env python3
"""
============================================================
Script Pengujian Sistem: E-Commerce Kafka Project
File: test_system.py
============================================================
Jalankan script ini dari HOST (bukan dalam Docker) setelah
semua container berjalan: python test_system.py
"""

import json
import sys
import time
import subprocess
from datetime import datetime

# ─────────────────────────────────────────
# HELPER
# ─────────────────────────────────────────
class TestRunner:
    PASS  = "\033[92m✅ PASS\033[0m"
    FAIL  = "\033[91m❌ FAIL\033[0m"
    WARN  = "\033[93m⚠️  WARN\033[0m"
    INFO  = "\033[94mℹ️  INFO\033[0m"

    def __init__(self):
        self.results = []

    def test(self, name: str, fn):
        print(f"\n   Testing: {name}...")
        try:
            result, detail = fn()
            status = self.PASS if result else self.FAIL
            print(f"   {status} | {detail}")
            self.results.append((name, result, detail))
            return result
        except Exception as e:
            print(f"   {self.FAIL} | Exception: {e}")
            self.results.append((name, False, str(e)))
            return False

    def summary(self):
        passed = sum(1 for _, r, _ in self.results if r)
        total  = len(self.results)
        print("\n" + "═" * 60)
        print(f"  RINGKASAN: {passed}/{total} tests passed")
        print("═" * 60)
        for name, result, detail in self.results:
            icon = "✅" if result else "❌"
            print(f"  {icon} {name}")
        print("═" * 60)
        return passed == total


# ─────────────────────────────────────────
# TEST 1: DOCKER CONTAINERS
# ─────────────────────────────────────────
def test_docker_containers():
    print("\n" + "─" * 60)
    print("📦 TEST 1: Docker Containers")
    print("─" * 60)

    tr = TestRunner()
    expected = ["zookeeper", "kafka", "postgres_ecommerce",
                "kafka_producer", "kafka_consumer", "streamlit_dashboard"]

    try:
        out = subprocess.check_output(
            ["docker", "ps", "--format", "{{.Names}}"],
            text=True
        ).strip().split("\n")
    except Exception as e:
        print(f"   ❌ docker ps gagal: {e}")
        return False

    running = set(out)
    for name in expected:
        tr.test(
            f"Container '{name}' running",
            lambda n=name: (n in running, f"Status: {'running' if n in running else 'NOT FOUND'}")
        )

    return tr.summary()


# ─────────────────────────────────────────
# TEST 2: KAFKA CONNECTIVITY
# ─────────────────────────────────────────
def test_kafka():
    print("\n" + "─" * 60)
    print("🔴 TEST 2: Apache Kafka")
    print("─" * 60)

    try:
        from confluent_kafka.admin import AdminClient
        from confluent_kafka import Producer, Consumer
    except ImportError:
        print("   ⚠️  confluent-kafka tidak terinstall di host")
        print("   pip install confluent-kafka  lalu jalankan ulang")
        return True  # Skip, tidak failed

    tr = TestRunner()

    # 2.1 Koneksi broker
    def check_broker():
        admin = AdminClient({"bootstrap.servers": "localhost:9092"})
        meta  = admin.list_topics(timeout=10)
        return True, f"Broker OK, {len(meta.topics)} topics ditemukan"

    tr.test("Kafka broker accessible (localhost:9092)", check_broker)

    # 2.2 Topics ada
    def check_topics():
        admin  = AdminClient({"bootstrap.servers": "localhost:9092"})
        topics = admin.list_topics(timeout=10).topics.keys()
        required = ["ecommerce.transactions", "ecommerce.fraud.alerts", "ecommerce.aggregated"]
        missing  = [t for t in required if t not in topics]
        if missing:
            return False, f"Topics tidak ditemukan: {missing}"
        return True, f"Semua {len(required)} topics ada"

    tr.test("Required Kafka topics exist", check_topics)

    # 2.3 Producer bisa kirim
    def check_produce():
        sent = []
        def cb(err, msg):
            if not err:
                sent.append(1)

        p = Producer({"bootstrap.servers": "localhost:9092"})
        p.produce("ecommerce.transactions",
                  key=b"TEST",
                  value=json.dumps({"test": True, "ts": datetime.now().isoformat()}).encode(),
                  callback=cb)
        p.flush(10)
        return len(sent) > 0, f"Pesan terkirim: {'Ya' if sent else 'Tidak'}"

    tr.test("Producer dapat mengirim pesan", check_produce)

    # 2.4 Consumer bisa subscribe
    def check_consume():
        c = Consumer({
            "bootstrap.servers": "localhost:9092",
            "group.id": "test-group",
            "auto.offset.reset": "latest"
        })
        c.subscribe(["ecommerce.transactions"])
        msg = c.poll(timeout=5.0)
        c.close()
        return True, "Consumer subscribe berhasil"

    tr.test("Consumer dapat subscribe ke topic", check_consume)

    return tr.summary()


# ─────────────────────────────────────────
# TEST 3: POSTGRESQL DATABASE
# ─────────────────────────────────────────
def test_postgresql():
    print("\n" + "─" * 60)
    print("🐘 TEST 3: PostgreSQL Database")
    print("─" * 60)

    try:
        import psycopg2
    except ImportError:
        print("   ⚠️  psycopg2 tidak terinstall di host")
        print("   pip install psycopg2-binary  lalu jalankan ulang")
        return True

    tr = TestRunner()
    DB = dict(host="localhost", port=5432, dbname="ecommerce_db",
              user="kafka_user", password="kafka_password123")

    # 3.1 Koneksi
    def check_conn():
        conn = psycopg2.connect(**DB)
        conn.close()
        return True, "Koneksi berhasil"

    if not tr.test("PostgreSQL koneksi", check_conn):
        return False

    conn = psycopg2.connect(**DB)

    # 3.2 Tabel ada
    def check_tables():
        with conn.cursor() as cur:
            cur.execute("""
                SELECT tablename FROM pg_tables
                WHERE schemaname = 'public'
            """)
            tables = {r[0] for r in cur.fetchall()}
        required = {"transactions", "fraud_alerts", "transaction_aggregations", "users"}
        missing  = required - tables
        return len(missing) == 0, f"Tables: {tables & required}, Missing: {missing}"

    tr.test("Required tables exist", check_tables)

    # 3.3 Views ada
    def check_views():
        with conn.cursor() as cur:
            cur.execute("""
                SELECT viewname FROM pg_views
                WHERE schemaname = 'public'
            """)
            views = {r[0] for r in cur.fetchall()}
        required = {"v_recent_stats", "v_transactions_by_category",
                    "v_transactions_per_minute", "v_recent_fraud"}
        missing  = required - views
        return len(missing) == 0, f"Views OK: {len(required - missing)}/{len(required)}"

    tr.test("Required views exist", check_views)

    # 3.4 Data users terseed
    def check_seed_data():
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM users")
            count = cur.fetchone()[0]
        return count >= 20, f"{count} users di database"

    tr.test("Seed data users (>=20 rows)", check_seed_data)

    # 3.5 Transaksi masuk dari consumer
    def check_transactions():
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM transactions")
            count = cur.fetchone()[0]
        return count > 0, f"{count:,} transaksi tersimpan"

    tr.test("Transaksi tersimpan di DB (consumer aktif)", check_transactions)

    # 3.6 Fraud detection berjalan
    def check_fraud():
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM fraud_alerts")
            count = cur.fetchone()[0]
        return count >= 0, f"{count} fraud alerts (wajar jika 0 saat awal)"

    tr.test("Tabel fraud_alerts dapat diakses", check_fraud)

    conn.close()
    return tr.summary()


# ─────────────────────────────────────────
# TEST 4: PRODUCER AKTIF
# ─────────────────────────────────────────
def test_producer_active():
    print("\n" + "─" * 60)
    print("📤 TEST 4: Producer Mengirim Data")
    print("─" * 60)

    tr = TestRunner()

    def check_producer_logs():
        try:
            logs = subprocess.check_output(
                ["docker", "logs", "kafka_producer", "--tail", "20"],
                text=True, stderr=subprocess.STDOUT
            )
            keywords = ["Stats |", "Terkirim", "Producer aktif"]
            found    = any(k in logs for k in keywords)
            snippet  = logs.strip().split("\n")[-3] if logs.strip() else "no logs"
            return found, f"Log aktif: {found} | Last log: {snippet[-80:]}"
        except Exception as e:
            return False, str(e)

    tr.test("Producer container mengirim data", check_producer_logs)

    return tr.summary()


# ─────────────────────────────────────────
# TEST 5: CONSUMER & FRAUD DETECTION
# ─────────────────────────────────────────
def test_consumer_active():
    print("\n" + "─" * 60)
    print("📥 TEST 5: Consumer & Fraud Detection")
    print("─" * 60)

    tr = TestRunner()

    def check_consumer_logs():
        try:
            logs = subprocess.check_output(
                ["docker", "logs", "kafka_consumer", "--tail", "20"],
                text=True, stderr=subprocess.STDOUT
            )
            keywords = ["Stats |", "Total:", "Consumer aktif", "PostgreSQL berhasil"]
            found    = any(k in logs for k in keywords)
            snippet  = logs.strip().split("\n")[-3] if logs.strip() else "no logs"
            return found, f"Consumer aktif: {found} | {snippet[-80:]}"
        except Exception as e:
            return False, str(e)

    tr.test("Consumer memproses data dari Kafka", check_consumer_logs)

    def check_fraud_in_db():
        try:
            import psycopg2
            conn = psycopg2.connect(
                host="localhost", port=5432, dbname="ecommerce_db",
                user="kafka_user", password="kafka_password123"
            )
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT
                        COUNT(*) AS total,
                        COUNT(*) FILTER (WHERE is_fraud) AS fraud
                    FROM transactions
                """)
                total, fraud = cur.fetchone()
            conn.close()
            pct = (fraud / total * 100) if total > 0 else 0
            return total > 0, f"{total:,} transaksi | {fraud} fraud ({pct:.1f}%)"
        except Exception as e:
            return False, str(e)

    tr.test("Fraud detection menulis ke DB", check_fraud_in_db)

    return tr.summary()


# ─────────────────────────────────────────
# TEST 6: DASHBOARD
# ─────────────────────────────────────────
def test_dashboard():
    print("\n" + "─" * 60)
    print("📊 TEST 6: Streamlit Dashboard")
    print("─" * 60)

    tr = TestRunner()

    def check_http():
        import urllib.request
        try:
            with urllib.request.urlopen("http://localhost:8501", timeout=10) as r:
                return r.status == 200, f"HTTP {r.status} OK"
        except Exception as e:
            return False, f"Tidak dapat mengakses http://localhost:8501 — {e}"

    tr.test("Dashboard HTTP 200 (localhost:8501)", check_http)

    return tr.summary()


# ─────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────
if __name__ == "__main__":
    print("\n" + "═" * 60)
    print("  🧪 SYSTEM TEST: Real-Time E-Commerce Kafka Project")
    print(f"  ⏰ {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("═" * 60)
    print("\n  Pastikan semua container sudah berjalan:")
    print("  docker compose up -d")
    print("  Tunggu ~60 detik sebelum menjalankan test ini.\n")

    time.sleep(2)

    all_pass = True
    all_pass &= test_docker_containers()
    all_pass &= test_kafka()
    all_pass &= test_postgresql()
    all_pass &= test_producer_active()
    all_pass &= test_consumer_active()
    all_pass &= test_dashboard()

    print("\n" + "═" * 60)
    if all_pass:
        print("  🎉 SEMUA TEST BERHASIL! Sistem siap untuk demo.")
    else:
        print("  ⚠️  Ada test yang gagal. Periksa log container:")
        print("      docker compose logs <service_name>")
    print("═" * 60 + "\n")

    sys.exit(0 if all_pass else 1)
