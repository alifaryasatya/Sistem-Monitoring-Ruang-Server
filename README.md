# Sistem Monitoring Ruang Server (Real-time Data Processing & Infrastructure)

![Python](https://img.shields.io/badge/Language-Python%203-blue)
![Kafka](https://img.shields.io/badge/Streaming-Apache%20Kafka-black)
![Docker](https://img.shields.io/badge/Deploy-Docker%20Compose-blue)
![Dashboard](https://img.shields.io/badge/Dashboard-Flask%20%2B%20Socket.IO-green)
![Status](https://img.shields.io/badge/Status-Completed-success)

> Sistem monitoring ruang server berbasis data streaming untuk memantau **suhu**, **kelembapan**, **asap**, dan **status error pendingin** secara **real-time**, lengkap dengan **alert otomatis** dan **dashboard lokal (localhost)**.

---

## 📌 Overview
Ruang server harus dijaga pada kondisi lingkungan yang stabil. Perubahan suhu, kelembapan berlebih, keberadaan asap, serta gangguan pada sistem pendingin dapat memicu risiko serius seperti **overheating**, **kerusakan perangkat**, hingga **potensi kebakaran**.

Proyek ini membangun sistem monitoring **real-time** dengan arsitektur *streaming*: data dikirim oleh **producer**, didistribusikan melalui **Kafka**, diproses oleh **stream processor** untuk mendeteksi kondisi abnormal, lalu ditampilkan pada **dashboard web lokal** dan memunculkan **alert** saat melewati ambang batas.

---

## 🎯 Tujuan Proyek
- Merancang sistem monitoring ruang server secara **real-time**
- Mensimulasikan pengiriman & pemrosesan **data sensor (dummy)** secara real-time
- Menampilkan data dalam **dashboard lokal berbasis web**
- Memberikan **peringatan (alert)** saat terjadi kondisi tidak normal

---

## 🧩 Parameter yang Dimonitor
- **Suhu (Temperature)**
- **Kelembapan (Humidity)**
- **Deteksi Asap (Smoke)**
- **Status Error Sistem Pendingin (Cooling Failure / Cooling Status)**

---

## 🏗️ Arsitektur Sistem
Komponen utama:
- **Producer**: menghasilkan data dummy sensor secara periodik
- **Message Broker**: Kafka (via Docker)
- **Stream Processor**: validasi data + deteksi abnormal + publish alert
- **Dashboard**: menampilkan telemetry dan alert secara real-time (Flask + Socket.IO)

### 📊 Diagram Alur Data (Streaming)
```mermaid
flowchart LR
  A[Producer: dummy sensor data] -->|Kafka topic: telemetry| B[Kafka Broker]
  B --> C[Stream Processor]
  C -->|Kafka topic: alerts| B
  B --> D[Dashboard Backend (Flask + Socket.IO)]
  D --> E[Web Dashboard (Chart.js + Bootstrap)]
```

---

## 🛠️ Tools & Software
- **Python**
- **Docker & Docker Compose**
- **Apache Kafka**
- **Flask + Flask-SocketIO**
- **HTML Dashboard (localhost)**
- Editor: **Visual Studio Code**

---

## 🧰 Spesifikasi Teknis (Stack)
- **Streaming**: Kafka (topic `telemetry` & `alerts`)
- **Backend Dashboard**: Flask + SocketIO
- **Realtime UI**: Chart.js + Bootstrap
- **Data Source**: simulasi/dummy (lokal)

---

## 📁 Struktur Program (Repo)
Struktur yang direkomendasikan:
```text
.
├─ producer/
│  ├─ producer.py
│  └─ sensors.py              # sensor reader / dummy generator
├─ processor/
│  └─ stream_processor.py
├─ dashboard/
│  ├─ app.py
│  └─ static/
│     └─ index.html
├─ docker-compose.yml
├─ config.py                  # Kafka + topic + thresholds
└─ requirements.txt
```

---

## ⚙️ Dependencies
Contoh isi `requirements.txt`:
```txt
kafka-python
flask
flask-socketio
eventlet
python-engineio
python-socketio
requests
```

---

## 🔧 Konfigurasi Kafka (Docker Compose)
Contoh `docker-compose.yml`:
```yaml
version: '3.8'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.0.1
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000

  kafka:
    image: confluentinc/cp-kafka:7.0.1
    depends_on: [zookeeper]
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: 'zookeeper:2181'
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
```

---

## 🎚️ Threshold Sistem
Contoh `config.py`:
```py
KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC_TELEMETRY = "telemetry"
TOPIC_ALERTS = "alerts"

THRESHOLDS = {
  "temperature": 35,     # derajat C
  "humidity": 60,        # persen
  "smoke": 350,          # level asap
  "cooling_status": 0    # sesuaikan dengan skema nilai error pendingin
}
```

---

## 🚀 Cara Menjalankan Program

### 0) Jalankan Kafka (Docker)
```bash
docker compose up -d
```

### 1) Jalankan Producer (pengirim dummy telemetry)
```bash
python producer/producer.py
```

### 2) Jalankan Stream Processor (deteksi abnormal + publish alert)
```bash
python processor/stream_processor.py
```

### 3) Jalankan Dashboard (Flask + SocketIO)
```bash
python dashboard/app.py
```

Buka dashboard di browser:
- `http://localhost:5000`

---

## 🧪 Pipeline Pemrosesan Data
1. **Producer** mengirim data dummy berkala (normal & abnormal).
2. **Kafka** menerima dan mendistribusikan telemetry via topic `telemetry`.
3. **Stream Processor**:
   - membaca telemetry,
   - validasi & normalisasi key,
   - cek threshold,
   - publish alert ke topic `alerts` jika ada anomali.
4. **Dashboard**:
   - consume `telemetry` untuk update kartu nilai + grafik,
   - consume `alerts` untuk menampilkan event logs secara real-time.

---

## 📈 Output yang Ditampilkan di Dashboard
- Kartu nilai:
  - **Suhu (°C)**
  - **Kelembapan (%)**
  - **Smoke Detector** (AMAN / BAHAYA)
  - **Cooling Error Status** (Normal / Error)
- Grafik realtime:
  - histori suhu, kelembapan, asap (hingga window tertentu)
- Event logs:
  - daftar alert (waktu, tipe, pesan)

---

## 🚨 Alert Rules (Contoh)
Alert akan dibuat jika:
- `temperature > THRESHOLDS["temperature"]` → `OVERHEAT`
- `humidity > THRESHOLDS["humidity"]` → `HIGH_HUMIDITY`
- `smoke > THRESHOLDS["smoke"]` → `SMOKE_DETECTED`
- `cooling_status != THRESHOLDS["cooling_status"]` → `COOLING_FAILURE`

---

## 🔍 Troubleshooting
| Masalah | Penyebab | Solusi |
|---|---|---|
| Dashboard tidak update | Kafka belum jalan / topic belum ada | Pastikan `docker compose up -d` dan cek log container |
| Producer jalan tapi data tidak muncul | `KAFKA_BOOTSTRAP` salah | Pastikan `localhost:9092` sesuai compose |
| Alert tidak keluar | Threshold terlalu tinggi / key tidak sesuai | Cek `THRESHOLDS` + normalisasi key |
| Socket.IO tidak connect | Port dashboard beda / conflict | Pastikan akses `http://localhost:5000` dan tidak ada port conflict |

---

## 📝 Catatan Penting
- Proyek menggunakan **data dummy/simulasi** dan berjalan pada **jaringan lokal**.
- Untuk pengembangan:
  - gunakan sensor fisik real,
  - tambahkan notifikasi (email/WA/Telegram),
  - simpan histori ke database untuk analisis/prediksi.

---

## 🔗 Repository
- `https://github.com/adfdhli7/Projek-PID.git`

---

## 📧 Contact
- `email_anda@student.ub.ac.id`
