# 🌍 WarWatch — Real-Time Geopolitical Tension Intelligence Platform

<div align="center">

![Python](https://img.shields.io/badge/Python-3.11-3776AB?style=flat-square&logo=python&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache_Spark-3.5-E25A1C?style=flat-square&logo=apachespark&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-3.6-231F20?style=flat-square&logo=apachekafka&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache_Airflow-2.8-017CEE?style=flat-square&logo=apacheairflow&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square&logo=docker&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-336791?style=flat-square&logo=postgresql&logoColor=white)

> A production-grade Data Engineering pipeline that monitors geopolitical tensions in real-time.  
> Collects posts from Reddit & NewsAPI, processes with PySpark ML, and displays a live intelligence dashboard.

</div>

---

## Architecture

```
[GENERATION]     [INGESTION]      [DATA LAKE]       [TRANSFORM]      [WAREHOUSE]    [SERVING]
                                                                      
Reddit API   →                →  /raw/JSON       →  PySpark       →  PostgreSQL  →  Dashboard
NewsAPI      →   Apache Kafka →  /processed/     →  Clean+NLP    →  SQL Views   →  Flask+JS
GDELT        →                →  Parquet         →  Sentiment ML →               →  PowerBI
                                                     Tension Score
                                       ↑
                              Apache Airflow (DAG orchestration)
```

## Stack

| Layer | Technology | Role |
|---|---|---|
| Streaming | Apache Kafka 3.6 | Real-time data ingestion |
| Processing | Apache Spark 3.5 (PySpark) | Distributed data transformation |
| ML | VADER + Spark MLlib | Sentiment analysis + scoring |
| Orchestration | Apache Airflow 2.8 | Pipeline scheduling & monitoring |
| Data Lake | JSON + Parquet files | Raw + processed storage |
| Data Warehouse | PostgreSQL 15 | Analytics-ready tables + views |
| Dashboard | Flask + Chart.js | Real-time web interface |
| Containers | Docker Compose | One-command deployment |
| CI/CD | GitHub Actions | Lint + build + security scan |

## Quick Start

```bash
git clone https://github.com/YOUR_USERNAME/warwatch.git
cd warwatch
cp .env.example .env        # Add Reddit + NewsAPI keys
./scripts/setup.sh
docker-compose up -d
```

| Service | URL | Credentials |
|---|---|---|
| Dashboard | http://localhost:5000 | — |
| Airflow | http://localhost:8080 | admin / admin |
| Kafka UI | http://localhost:8090 | — |
| Spark UI | http://localhost:4040 | — |

## Data Pipeline

1. **Ingest**: Reddit streaming + NewsAPI polling push posts into Kafka topics
2. **Store raw**: Kafka consumer writes JSON to Data Lake (`/datalake/raw/`)
3. **Clean**: PySpark removes duplicates, normalizes text, detects language
4. **Sentiment**: VADER scores each post from -1.0 to +1.0
5. **Tension Score**: Custom algorithm combining keywords + sentiment + virality
6. **Load**: Aggregated results written to PostgreSQL
7. **Visualize**: Flask dashboard queries PostgreSQL every 30 seconds

## Tension Score Formula

```
tension = keyword_score (0-0.70)
        + sentiment_contribution (neg sentiment → higher tension)
        + virality_score (log scale from upvotes)
        
High-weight keywords: nuclear, ww3, missile, airstrike (+0.15 to +0.25)
Alert levels: LOW < 0.25 | MEDIUM 0.25-0.50 | HIGH 0.50-0.75 | CRITICAL > 0.75
```

## Project Structure

```
warwatch/
├── ingestion/            Reddit, NewsAPI, GDELT Kafka producers
├── processing/           PySpark: clean → sentiment → tension → load
├── storage/              PostgreSQL schema + Data Lake manager
├── ml/                   Model training scripts
├── orchestration/dags/   Airflow pipeline DAG
├── dashboard/            Flask API + real-time web UI
├── docker/               Dockerfiles (ingestion, spark, airflow, dashboard)
├── scripts/              Setup & git init helpers
├── .github/workflows/    CI/CD (lint + docker build + security)
└── docker-compose.yml    Full 8-service stack
```

---

*Built as a Data Engineering portfolio project — demonstrates full pipeline from real-time streaming to ML-powered analytics.*  
*Author: Your Name — Data Engineering Student, ISIM Monastir*
