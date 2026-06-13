-- ============================================================
-- PostgreSQL Schema: Real-Time E-Commerce Transaction Monitoring
-- File: postgres/init.sql
-- ============================================================

-- Drop existing tables (aman untuk re-initialization)
DROP TABLE IF EXISTS fraud_alerts CASCADE;
DROP TABLE IF EXISTS transaction_aggregations CASCADE;
DROP TABLE IF EXISTS transactions CASCADE;
DROP TABLE IF EXISTS users CASCADE;

-- ─────────────────────────────────────────
-- TABLE: users (data referensi user)
-- ─────────────────────────────────────────
CREATE TABLE users (
    user_id      VARCHAR(20) PRIMARY KEY,
    username     VARCHAR(100) NOT NULL,
    email        VARCHAR(150) NOT NULL,
    city         VARCHAR(100),
    tier         VARCHAR(20) DEFAULT 'regular',  -- regular, silver, gold, platinum
    created_at   TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- ─────────────────────────────────────────
-- TABLE: transactions (data utama transaksi)
-- ─────────────────────────────────────────
CREATE TABLE transactions (
    id               SERIAL PRIMARY KEY,
    transaction_id   VARCHAR(50) UNIQUE NOT NULL,
    user_id          VARCHAR(20) NOT NULL,
    username         VARCHAR(100),
    user_city        VARCHAR(100),
    user_tier        VARCHAR(20),
    product_name     VARCHAR(200) NOT NULL,
    category         VARCHAR(100) NOT NULL,
    amount           DECIMAL(15, 2) NOT NULL,
    quantity         INTEGER NOT NULL DEFAULT 1,
    payment_method   VARCHAR(50),
    device_type      VARCHAR(50),
    ip_address       VARCHAR(45),
    status           VARCHAR(20) DEFAULT 'valid',   -- valid, invalid, suspicious
    is_fraud         BOOLEAN DEFAULT FALSE,
    fraud_reasons    TEXT[],
    fraud_score      DECIMAL(5, 2) DEFAULT 0.0,
    raw_timestamp    TIMESTAMP NOT NULL,
    processed_at     TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    kafka_offset     BIGINT,
    kafka_partition  INTEGER
);

-- Indexes untuk performa query dashboard
CREATE INDEX idx_transactions_timestamp   ON transactions(raw_timestamp DESC);
CREATE INDEX idx_transactions_category    ON transactions(category);
CREATE INDEX idx_transactions_status      ON transactions(status);
CREATE INDEX idx_transactions_is_fraud    ON transactions(is_fraud);
CREATE INDEX idx_transactions_user_id     ON transactions(user_id);
CREATE INDEX idx_transactions_processed   ON transactions(processed_at DESC);

-- ─────────────────────────────────────────
-- TABLE: fraud_alerts (log peringatan fraud)
-- ─────────────────────────────────────────
CREATE TABLE fraud_alerts (
    id               SERIAL PRIMARY KEY,
    transaction_id   VARCHAR(50) NOT NULL,
    user_id          VARCHAR(20) NOT NULL,
    username         VARCHAR(100),
    amount           DECIMAL(15, 2) NOT NULL,
    fraud_score      DECIMAL(5, 2) NOT NULL,
    fraud_reasons    TEXT[],
    alert_severity   VARCHAR(20),  -- LOW, MEDIUM, HIGH, CRITICAL
    ip_address       VARCHAR(45),
    device_type      VARCHAR(50),
    alerted_at       TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_fraud_alerted_at ON fraud_alerts(alerted_at DESC);
CREATE INDEX idx_fraud_user_id    ON fraud_alerts(user_id);

-- ─────────────────────────────────────────
-- TABLE: transaction_aggregations (agregasi per menit)
-- ─────────────────────────────────────────
CREATE TABLE transaction_aggregations (
    id                  SERIAL PRIMARY KEY,
    window_start        TIMESTAMP NOT NULL,
    window_end          TIMESTAMP NOT NULL,
    category            VARCHAR(100) NOT NULL,
    total_transactions  INTEGER DEFAULT 0,
    total_amount        DECIMAL(15, 2) DEFAULT 0,
    avg_amount          DECIMAL(15, 2) DEFAULT 0,
    fraud_count         INTEGER DEFAULT 0,
    valid_count         INTEGER DEFAULT 0,
    invalid_count       INTEGER DEFAULT 0,
    created_at          TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(window_start, category)
);

CREATE INDEX idx_agg_window ON transaction_aggregations(window_start DESC);
CREATE INDEX idx_agg_category ON transaction_aggregations(category);

-- ─────────────────────────────────────────
-- VIEWS untuk Dashboard
-- ─────────────────────────────────────────

-- View: Statistik transaksi 1 jam terakhir
CREATE OR REPLACE VIEW v_recent_stats AS
SELECT
    COUNT(*)                                          AS total_transactions,
    COUNT(*) FILTER (WHERE is_fraud = TRUE)           AS total_fraud,
    COUNT(*) FILTER (WHERE status = 'valid')          AS total_valid,
    COUNT(*) FILTER (WHERE status = 'invalid')        AS total_invalid,
    COALESCE(SUM(amount) FILTER (WHERE status = 'valid'), 0)  AS total_revenue,
    COALESCE(AVG(amount) FILTER (WHERE status = 'valid'), 0)  AS avg_transaction_value,
    MAX(processed_at)                                 AS last_updated
FROM transactions
WHERE processed_at >= NOW() - INTERVAL '1 hour';

-- View: Transaksi per kategori
CREATE OR REPLACE VIEW v_transactions_by_category AS
SELECT
    category,
    COUNT(*)                                          AS total,
    COUNT(*) FILTER (WHERE is_fraud = TRUE)           AS fraud_count,
    COALESCE(SUM(amount) FILTER (WHERE status='valid'), 0)    AS revenue,
    COALESCE(AVG(amount), 0)                          AS avg_amount
FROM transactions
WHERE processed_at >= NOW() - INTERVAL '1 hour'
GROUP BY category
ORDER BY total DESC;

-- View: Transaksi per menit (untuk grafik time series)
CREATE OR REPLACE VIEW v_transactions_per_minute AS
SELECT
    DATE_TRUNC('minute', raw_timestamp)               AS minute_bucket,
    COUNT(*)                                          AS total,
    COUNT(*) FILTER (WHERE is_fraud = TRUE)           AS fraud_count,
    COALESCE(SUM(amount) FILTER (WHERE status='valid'), 0)    AS revenue
FROM transactions
WHERE raw_timestamp >= NOW() - INTERVAL '30 minutes'
GROUP BY DATE_TRUNC('minute', raw_timestamp)
ORDER BY minute_bucket;

-- View: Fraud alerts terbaru
CREATE OR REPLACE VIEW v_recent_fraud AS
SELECT
    fa.transaction_id,
    fa.username,
    fa.amount,
    fa.fraud_score,
    fa.fraud_reasons,
    fa.alert_severity,
    fa.alerted_at
FROM fraud_alerts fa
ORDER BY fa.alerted_at DESC
LIMIT 50;

-- ─────────────────────────────────────────
-- SEED DATA: Tabel users (akan di-overwrite oleh CSV)
-- ─────────────────────────────────────────
INSERT INTO users (user_id, username, email, city, tier) VALUES
('USR001', 'Ahmad Fauzi',     'ahmad.fauzi@email.com',     'Jakarta',   'gold'),
('USR002', 'Budi Santoso',    'budi.santoso@email.com',    'Surabaya',  'silver'),
('USR003', 'Citra Dewi',      'citra.dewi@email.com',      'Bandung',   'platinum'),
('USR004', 'Deni Permana',    'deni.permana@email.com',    'Medan',     'regular'),
('USR005', 'Eka Putri',       'eka.putri@email.com',       'Semarang',  'silver'),
('USR006', 'Faisal Rahman',   'faisal.rahman@email.com',   'Yogyakarta','regular'),
('USR007', 'Gita Lestari',    'gita.lestari@email.com',    'Palembang', 'gold'),
('USR008', 'Hendra Wijaya',   'hendra.wijaya@email.com',   'Makassar',  'regular'),
('USR009', 'Indah Sari',      'indah.sari@email.com',      'Tangerang', 'silver'),
('USR010', 'Joko Widodo',     'joko.widodo@email.com',     'Solo',      'platinum'),
('USR011', 'Kevin Lim',       'kevin.lim@email.com',       'Batam',     'gold'),
('USR012', 'Linda Wati',      'linda.wati@email.com',      'Balikpapan','regular'),
('USR013', 'Muhamad Ali',     'muhamad.ali@email.com',     'Bekasi',    'silver'),
('USR014', 'Novi Andriani',   'novi.andriani@email.com',   'Depok',     'regular'),
('USR015', 'Oscar Prasetyo',  'oscar.prasetyo@email.com',  'Bogor',     'gold'),
('USR016', 'Putri Handayani', 'putri.handayani@email.com', 'Cirebon',   'silver'),
('USR017', 'Rizky Maulana',   'rizky.maulana@email.com',   'Indramayu', 'regular'),
('USR018', 'Sari Utami',      'sari.utami@email.com',      'Tasikmalaya','regular'),
('USR019', 'Tono Hartono',    'tono.hartono@email.com',    'Pekanbaru', 'gold'),
('USR020', 'Umar Bakri',      'umar.bakri@email.com',      'Pontianak', 'regular')
ON CONFLICT (user_id) DO NOTHING;

-- Konfirmasi setup berhasil
DO $$
BEGIN
    RAISE NOTICE '✅ Database schema berhasil dibuat!';
    RAISE NOTICE '   - Table: users, transactions, fraud_alerts, transaction_aggregations';
    RAISE NOTICE '   - Views: v_recent_stats, v_transactions_by_category, v_transactions_per_minute, v_recent_fraud';
END $$;
