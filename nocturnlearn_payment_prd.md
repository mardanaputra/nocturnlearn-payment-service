# Product Requirements Document (PRD): Nocturnlearn Payment Microservice

Dokumen ini dirancang sebagai spesifikasi teknis dan panduan eksekusi (*agent-ready*) untuk membangun **Nocturnlearn Payment Microservice**—layanan pembayaran terpisah berbasis **Golang**, **REST API**, dan **Redpanda** (*event streaming*) yang terintegrasi dengan frontend **Next.js** dan database **Supabase** yang sudah ada.

## 1. Ringkasan Proyek & Tech Stack

**Nocturnlearn Payment Microservice** bertanggung jawab penuh atas inisiasi transaksi pembelian kursus, verifikasi pembayaran, penerimaan *webhook*, dan publikasi *event* ke Redpanda untuk membuka akses kursus pengguna secara asinkron di Supabase.

| Komponen | Teknologi / Spesifikasi | Peran |
| :--- | :--- | :--- |
| Bahasa & Runtime | Go (Golang 1.22+) | Backend API server & Redpanda worker |
| HTTP Framework | `net/http` (stdlib) / `gin` / `fiber` / `chi` | Routing REST API & middleware |
| Event Broker | Redpanda (Kafka-compatible API) | Event streaming antar layanan |
| Kafka Client (Go) | `twmb/franz-go` atau `segmentio/kafka-go` | Producer & Consumer Redpanda |
| Payment DB | PostgreSQL 16 | Penyimpanan data transaksi terisolasi |
| LMS DB & Auth | Supabase (Auth JWT + PostgreSQL REST/SQL) | Validasi user & tabel `enrollments` |
| Containerization | Docker & Docker Compose | Orkestrasi lokal (Go, Redpanda, Postgres) |

## 2. Arsitektur Sistem

Sistem memisahkan jalur **sinkron** (REST API untuk Next.js) dan **asinkron** (Redpanda untuk sinkronisasi akses kursus).

### Alur Data Utama
1. **Inisiasi:** Frontend Next.js mengirim `POST /api/v1/payments/initiate` dengan header `Authorization: Bearer <supabase_jwt>`.
2. **Simpan & Produce:** Layanan Go memvalidasi JWT, menyimpan transaksi berstatus `PENDING` ke PostgreSQL lokal, membuat URL pembayaran (atau *mock payment URL* di mode lokal), dan mempublikasikan event `payment.initiated` ke topik Redpanda `nocturnlearn.payment.events`.
3. **Pembayaran & Webhook:** Setelah pengguna membayar, *payment gateway* memanggil `POST /api/v1/payments/webhook` (atau frontend memanggil `GET /api/v1/payments/{id}/verify`).
4. **Update & Publish:** Layanan Go memvalidasi *signature*, memperbarui status transaksi menjadi `PAID`, dan mempublikasikan event `payment.succeeded` ke Redpanda.
5. **Sinkronisasi Akses (Consumer Worker):** Worker Go membaca event `payment.succeeded` dari Redpanda lalu melakukan *upsert* ke tabel `enrollments` di Supabase menggunakan `SUPABASE_SERVICE_ROLE_KEY` agar pengguna langsung mendapatkan akses kursus.

## 3. Struktur Repository

Buat repository baru terpisah dari Next.js dengan struktur berikut:

```text
nocturnlearn-payment-service/
├── cmd/
│   ├── api/
│   │   └── main.go              # Entrypoint HTTP REST API & Redpanda Producer
│   └── worker/
│       └── main.go              # Entrypoint Redpanda Consumer -> Supabase
├── internal/
│   ├── config/
│   │   └── config.go            # Load environment variables
│   ├── domain/
│   │   ├── payment.go           # Struct Transaction, EventPayload, Status enum
│   │   └── errors.go            # Custom domain errors
│   ├── handler/
│   │   ├── middleware.go        # Supabase JWT Auth & Structured Logging
│   │   ├── payment_handler.go   # Handler initiate, verify, webhook
│   │   └── health_handler.go    # Handler health check
│   ├── service/
│   │   └── payment_service.go   # Business logic & idempotency check
│   ├── repository/
│   │   ├── postgres_repo.go     # CRUD tabel transactions (Payment DB)
│   │   └── supabase_repo.go     # Upsert tabel enrollments via Supabase API/SQL
│   └── broker/
│       ├── producer.go          # Redpanda event publisher
│       └── consumer.go          # Redpanda consumer group worker
├── migrations/
│   └── 001_create_transactions.sql
├── .env.example
├── docker-compose.yml
├── Dockerfile
├── go.mod
└── README.md
```

## 4. Skema Database & Environment Variables

### 4.1 Migrasi SQL (`migrations/001_create_transactions.sql`)

```sql
CREATE TABLE IF NOT EXISTS transactions (
    id VARCHAR(64) PRIMARY KEY,
    user_id UUID NOT NULL,
    course_id UUID NOT NULL,
    amount BIGINT NOT NULL CHECK (amount > 0),
    currency VARCHAR(10) NOT NULL DEFAULT 'IDR',
    payment_method VARCHAR(32) NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING',
    payment_url TEXT,
    external_ref VARCHAR(128),
    paid_at TIMESTAMPTZ,
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_transactions_user_course ON transactions (user_id, course_id);
CREATE INDEX idx_transactions_status ON transactions (status);
```

### 4.2 Environment Variables (`.env.example`)

```env
APP_PORT=8080
APP_ENV=development

# Payment Database (PostgreSQL)
DATABASE_URL=postgres://postgres:postgres@postgres:5432/nocturnlearn_payment?sslmode=disable

# Redpanda
REDPANDA_BROKERS=redpanda:9092
REDPANDA_TOPIC_PAYMENT=nocturnlearn.payment.events
REDPANDA_CONSUMER_GROUP=nocturnlearn-enrollment-sync

# Supabase Integration
SUPABASE_URL=https://your-project.supabase.co
SUPABASE_JWT_SECRET=your-supabase-jwt-secret
SUPABASE_SERVICE_ROLE_KEY=your-supabase-service-role-key

# Payment Gateway / Webhook
PAYMENT_WEBHOOK_SECRET=your-hmac-sha256-secret
```

## 5. Spesifikasi REST API

Base path: `/api/v1`. Semua *response* menggunakan `Content-Type: application/json`.

| Method | Endpoint | Auth | Deskripsi |
| :--- | :--- | :--- | :--- |
| `POST` | `/api/v1/payments/initiate` | Supabase JWT | Membuat transaksi baru dan URL pembayaran |
| `GET` | `/api/v1/payments/{transaction_id}/verify` | Supabase JWT | Mengecek status transaksi terkini |
| `POST` | `/api/v1/payments/webhook` | HMAC Signature | Menerima callback status dari payment gateway |
| `GET` | `/api/v1/health` | Publik | Memeriksa status API, Postgres, dan Redpanda |

### 5.1 `POST /api/v1/payments/initiate`

- **Validasi:** Pastikan `user_id` sesuai dengan `sub` pada Supabase JWT, `amount > 0`, dan belum ada transaksi `PAID` untuk pasangan `(user_id, course_id)`.
- **Request Body:**
```json
{
  "course_id": "550e8400-e29b-41d4-a716-446655440000",
  "amount": 150000,
  "currency": "IDR",
  "payment_method": "qris"
}
```
- **Response `201 Created`:**
```json
{
  "transaction_id": "trx_01JECX112233",
  "status": "PENDING",
  "payment_url": "http://localhost:8080/mock-pay/trx_01JECX112233",
  "expires_at": "2026-12-05T23:00:25Z"
}
```
- **Error Responses:** `400 Bad Request`, `401 Unauthorized`, `409 Conflict`.

### 5.2 `GET /api/v1/payments/{transaction_id}/verify`

- **Validasi:** Pastikan transaksi milik `user_id` yang terautentikasi.
- **Response `200 OK`:**
```json
{
  "transaction_id": "trx_01JECX112233",
  "course_id": "550e8400-e29b-41d4-a716-446655440000",
  "status": "PAID",
  "paid_at": "2026-12-04T23:10:00Z"
}
```

### 5.3 `POST /api/v1/payments/webhook`

- **Keamanan:** Wajib memverifikasi header `X-Webhook-Signature` menggunakan `HMAC-SHA256` dengan `PAYMENT_WEBHOOK_SECRET`.
- **Idempotency:** Jika transaksi sudah berstatus `PAID`, kembalikan `200 OK` tanpa mempublikasikan event duplikat.
- **Request Body:**
```json
{
  "transaction_id": "trx_01JECX112233",
  "external_ref": "gw_abc123",
  "status": "SETTLED"
}
```
- **Response `200 OK`:**
```json
{
  "received": true
}
```

## 6. Skema Event Redpanda & Sinkronisasi Supabase

### 6.1 Konfigurasi Topik Redpanda
- **Nama Topik:** `nocturnlearn.payment.events`
- **Partition Key:** `user_id` (menjamin urutan event per pengguna)
- **Tipe Event:** `payment.initiated`, `payment.succeeded`, `payment.failed`

### 6.2 Payload Event (`payment.succeeded`)

```json
{
  "event_id": "evt_01JECX998877",
  "event_type": "payment.succeeded",
  "event_version": "1.0",
  "occurred_at": "2026-12-04T23:10:00Z",
  "data": {
    "transaction_id": "trx_01JECX112233",
    "user_id": "uuid-user-supabase",
    "course_id": "550e8400-e29b-41d4-a716-446655440000",
    "amount": 150000,
    "currency": "IDR",
    "payment_method": "qris"
  }
}
```

### 6.3 Aturan Consumer Worker ke Supabase
Saat `cmd/worker/main.go` menerima event dengan `event_type == "payment.succeeded"`:
1. Lakukan HTTP `POST` ke Supabase REST API (`{SUPABASE_URL}/rest/v1/enrollments?on_conflict=user_id,course_id`) dengan header `apikey` dan `Authorization: Bearer {SUPABASE_SERVICE_ROLE_KEY}` serta `Prefer: resolution=merge-duplicates`.
2. Payload yang dikirim ke Supabase:
```json
{
  "user_id": "uuid-user-supabase",
  "course_id": "550e8400-e29b-41d4-a716-446655440000",
  "transaction_id": "trx_01JECX112233",
  "status": "ACTIVE",
  "enrolled_at": "2026-12-04T23:10:00Z"
}
```
3. Commit offset Redpanda hanya setelah permintaan ke Supabase berhasil (`200`/`201`). Jika gagal, lakukan *retry* dengan *exponential backoff*.

## 7. Checklist Eksekusi untuk Agent (Antigravity)

Jalankan langkah berikut secara berurutan untuk membangun proyek dari nol:

1. **Inisialisasi Proyek & Docker:**
   - Buat struktur direktori `nocturnlearn-payment-service/` sesuai Bagian 3 dan jalankan `go mod init github.com/nocturnlearn/payment-service`.
   - Buat `docker-compose.yml` berisi layanan `redpanda` (image `redpandadata/redpanda:latest`), `redpanda-console` (opsional untuk debugging UI di port `8081`), `postgres` (PostgreSQL 16), serta konfigurasi `api` dan `worker`.
2. **Database & Domain Layer:**
   - Tulis `migrations/001_create_transactions.sql` dan konfigurasi auto-migrasi atau *entrypoint* SQL di Docker.
   - Implementasikan `internal/config/config.go` dan `internal/domain/payment.go`.
3. **Repository & Broker:**
   - Implementasikan `internal/repository/postgres_repo.go` menggunakan `pgx/v5` atau `database/sql`.
   - Implementasikan `internal/repository/supabase_repo.go` menggunakan HTTP client standar Go.
   - Implementasikan `internal/broker/producer.go` dan `internal/broker/consumer.go` menggunakan `twmb/franz-go` atau `segmentio/kafka-go`.
4. **Service & REST API Handler:**
   - Implementasikan middleware validasi Supabase JWT (`golang-jwt/jwt/v5` dengan `SUPABASE_JWT_SECRET`).
   - Implementasikan `InitiatePayment`, `VerifyPayment`, `HandleWebhook` (lengkap dengan verifikasi HMAC-SHA256), dan `HealthCheck`.
   - Tambahkan mode *mock payment* untuk lingkungan `APP_ENV=development` agar pengujian lokal bisa dilakukan tanpa kredensial *gateway* eksternal.
5. **Pengujian & Verifikasi:**
   - Tulis *unit test* untuk `payment_service.go` (validasi idempotency webhook dan transisi status).
   - Jalankan `docker compose up -d`, uji endpoint `/api/v1/health`, `/api/v1/payments/initiate`, dan `/api/v1/payments/webhook` menggunakan `curl`, lalu verifikasi event muncul di topik Redpanda `nocturnlearn.payment.events` dan worker memprosesnya.
