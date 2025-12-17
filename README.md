# AIoT Enterprise Microservices Platform (Flagship Edition)

![Architecture](https://img.shields.io/badge/Architecture-Microservices-blue)
![Stack](https://img.shields.io/badge/Stack-Python%20%7C%20React%20%7C%20Docker-green)
![Status](https://img.shields.io/badge/Status-Production%20Ready-success)

A professional-grade, cloud-native AIoT platform designed for high-throughput data ingestion, real-time analytics, and scalable device management. Built with the "Gold Standard" open-source stack.

## 🏗 System Architecture

The platform adopts a **Cloud-Edge Collaboration** architecture, fully containerized with Docker.

![System Architecture](https://mermaid.ink/img/CmdyYXBoIFRECiAgICBEZXZpY2VbIklvVCBEZXZpY2VzIl0gLS0+fE1RVFR8IEVNUVhbIkVNUVggRW50ZXJwcmlzZSJdCiAgICBFTVFYIC0tPnxSdWxlIEVuZ2luZXwgUmVkcGFuZGFbIlJlZHBhbmRhIEthZmthIl0KICAgIAogICAgc3ViZ3JhcGggIkJhY2tlbmQgU2VydmljZXMiCiAgICAgICAgUmVkcGFuZGEgLS0+fFN0cmVhbXwgSW5nZXN0WyJJbmdlc3Rpb24gU2VydmljZSJdCiAgICAgICAgUmVkcGFuZGEgLS0+fFN0cmVhbXwgQUlbIkFJIEFuYWx5dGljcyBTZXJ2aWNlIl0KICAgICAgICBDb3JlWyJDb3JlIEFQSSBTZXJ2aWNlIl0KICAgIGVuZAogICAgCiAgICBzdWJncmFwaCAiRGF0YSBMYXllciIKICAgICAgICBJbmdlc3QgLS0+fEhvdCBEYXRhfCBSZWRpc1siUmVkaXMgQ2FjaGUiXQogICAgICAgIEluZ2VzdCAtLT58SGlzdG9yeXwgVFNEQlsiVGltZXNjYWxlREIiXQogICAgICAgIENvcmUgLS0+fE1ldGFkYXRhfCBQR1siUG9zdGdyZVNRTCJdCiAgICAgICAgQ29yZSAtLT58RmlsZXN8IE1pbklPWyJNaW5JTyBTMyJdCiAgICBlbmQKICAgIAogICAgc3ViZ3JhcGggIk9ic2VydmFiaWxpdHkiCiAgICAgICAgUHJvbXRhaWwgLS0+fExvZ3N8IExva2kKICAgICAgICBMb2tpIC0tPiBHcmFmYW5hCiAgICAgICAgVFNEQiAtLT4gR3JhZmFuYQogICAgZW5kCiAgICAKICAgIEZyb250ZW5kWyJSZWFjdCBEYXNoYm9hcmQiXSAtLT4gQ29yZQogICAgRnJvbnRlbmQgLS0+IEVNUVgK)



## 🚀 Tech Stack

- **Ingestion**: [EMQX](https://www.emqx.io/) (Enterprise MQTT Broker)
- **Streaming**: [Redpanda](https://redpanda.com/) (Kafka-compatible, C++ based)
- **Database**: 
  - [TimescaleDB](https://www.timescale.com/) (Time-Series)
  - [PostgreSQL](https://www.postgresql.org/) (Metadata)
  - [Redis](https://redis.io/) (Cache)
- **Storage**: [MinIO](https://min.io/) (S3 Compatible Object Storage)
- **Observability**: [Grafana Loki](https://grafana.com/oss/loki/) (Logging)
- **Backend**: Python FastAPI
- **Frontend**: React + TypeScript + Vite + TailwindCSS

## 🛠 Quick Start

### Prerequisites
- Docker & Docker Compose

### Installation
1. **Clone the repository**
   ```bash
   git clone <your-repo-url>
   cd aiot-platform
   ```

2. **Start the platform**
   ```bash
   docker-compose up -d
   ```
   *Wait for about 1-2 minutes for all services (especially databases) to initialize.*

3. **Simulate Devices** (Optional)
   To see data flowing immediately:
   ```bash
   # Requires python installed locally
   pip install paho-mqtt
   python scripts/simulate_device.py
   ```

## 🔌 Service Access Points

| Service | URL | Credentials | Description |
| :--- | :--- | :--- | :--- |
| **Web Dashboard** | http://localhost:3001 | - | Main User Interface |
| **EMQX Dashboard** | http://localhost:18083 | `admin` / `public` | MQTT Broker Management |
| **Grafana** | http://localhost:3000 | `admin` / `admin` | System Monitoring |
| **Redpanda Console** | http://localhost:8080 | - | Kafka Topic Inspector |
| **MinIO Console** | http://localhost:9001 | `aiot_admin` / `aiot_password` | File Storage Management |
| **API Docs** | http://localhost:8000/docs | - | Core Service Swagger UI |

## 📂 Project Structure

```
.
├── config/             # Configuration files (Loki, Promtail)
├── frontend/           # React Application
├── scripts/            # Database init & Simulation scripts
├── services/           # Microservices
│   ├── ai_analytics/   # Anomaly detection service
│   ├── bridge/         # Protocol adapters
│   ├── core/           # Device management API
│   └── ingestion/      # Data processing consumer
└── docker-compose.yml  # Main infrastructure definition
```

## 🛡 Features

- **Multi-Protocol Support**: MQTT, HTTP, Modbus (Simulated), LoRa (Simulated).
- **Real-time Analytics**: AI service detects anomalies (e.g., Temperature > 50°C) instantly.
- **Decoupled Architecture**: Uses Kafka (Redpanda) to buffer traffic, ensuring database stability.
- **Full Observability**: Centralized logging with Loki and metrics with Grafana.
